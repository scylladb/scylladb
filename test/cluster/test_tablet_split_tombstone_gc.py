#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import json
import logging
import time

import pytest
from cassandra.query import ConsistencyLevel, SimpleStatement  # type: ignore

from test.cluster.test_hints import pause_servers, unpause_servers, settle_and_flush_hints
from test.cluster.util import new_test_keyspace
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for_cql_and_get_hosts

logger = logging.getLogger(__name__)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tombstone_gc_during_split_considers_memtable_of_split_ready_group(manager: ScyllaClusterManager):
    """
    Reproducer for https://github.com/scylladb/scylladb/issues/33567

    In split mode, writes go to the memtables of the split-ready groups, while the main
    group still holds unsplit sstables. A compaction on the main group which can purge
    tombstones (the split compaction itself) only consults the main group's memtable,
    so it misses shadowed data sitting in a split-ready group's memtable.

    With tombstone_gc=repair:
    1) data D is lost by replica s2, a hint is stored for it on s1
    2) tombstone T, shadowing D, is written to both replicas
    3) s2 enters split mode, and its main group is flushed
    4) a non-incremental repair, started after T expired its propagation delay,
       replays the hint for D, which lands in the memtable of a split-ready group on s2
    5) the repair time is set, making T purgeable
    6) the split compaction of T's sstable on the main group purges T, and D is resurrected
    """
    cmdline = [
        '--smp', '1',
        '--logger-log-level', 'compaction=debug',
        '--logger-log-level', 'table=debug',
    ]
    config = {
        'tablet_load_stats_refresh_interval_in_seconds': 1,
        # Small segments, so the segment holding T's write can be rotated out of the commitlog.
        # Otherwise, the commitlog check of tombstone gc keeps T alive regardless of the bug.
        'commitlog_segment_size_in_mb': 1,
        'error_injections_at_startup': ['decrease_hints_flush_period'],
    }
    s1, s2 = await manager.servers_add(2, config=config, cmdline=cmdline, auto_rack_dc="dc1")
    await manager.disable_tablet_balancing()

    # All writes are coordinated by s1, so the hints for s2 are stored on s1.
    cql_s1 = await manager.get_cql_exclusive(s1)
    cql = manager.get_cql()
    host_s2 = (await wait_for_cql_and_get_hosts(cql, [s2], time.time() + 60))[0]

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) "
                            "WITH tombstone_gc = {'mode': 'repair', 'propagation_delay_in_seconds': '1'}")
        # Splits once tablet balancing is enabled.
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")
        await cql.run_async(f"CREATE TABLE {ks}.junk (pk int PRIMARY KEY, v text)")
        for s in [s1, s2]:
            await manager.api.disable_autocompaction(s.ip_addr, ks)

        keys = range(50)

        async def write_all(stmt: str, cl: ConsistencyLevel, keys) -> None:
            for k in keys:
                await cql_s1.run_async(SimpleStatement(stmt.format(k=k), consistency_level=cl))

        logger.info("Write D while s2 is down, storing hints for s2 on s1")
        await pause_servers(manager, [s2], [s1])
        await write_all(f"INSERT INTO {ks}.test (pk, v) VALUES ({{k}}, 'D')", ConsistencyLevel.ONE, keys)
        await settle_and_flush_hints(manager, [s1])
        await manager.api.enable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay", one_shot=False)
        await unpause_servers(manager, [s2], [s1])

        logger.info("Write T, shadowing D, to both replicas")
        await write_all(f"DELETE FROM {ks}.test WHERE pk = {{k}}", ConsistencyLevel.ALL, keys)
        # Live rows next to T, so that T's sstable isn't fully expired, and the split compaction
        # rewrites it rather than dropping it whole.
        await write_all(f"INSERT INTO {ks}.test (pk, v) VALUES ({{k}}, '{'x' * 100}')", ConsistencyLevel.ALL, range(1000, 1200))
        for s in [s1, s2]:
            await manager.api.keyspace_flush(s.ip_addr, ks, "test")

        logger.info("Rotate the commitlog segment holding T's write on s2 out")
        junk = 'j' * (64 * 1024)
        await write_all(f"INSERT INTO {ks}.junk (pk, v) VALUES ({{k}}, '{junk}')", ConsistencyLevel.ALL, range(48))
        # Flush every table, including system ones, so no dirty table pins the old segments.
        await manager.api.flush_all_keyspaces(s2.ip_addr)
        # Only T's sstable is to be split, so the split can be paused right before rewriting it.
        await cql.run_async(f"DROP TABLE {ks}.junk")

        # Let T's deletion time fall behind the propagation delay of the repair to come
        # (gc_clock has a resolution of seconds).
        await asyncio.sleep(2)

        logger.info("Start split, pausing s2 before it rewrites T's sstable in the main group")
        for s in [s1, s2]:
            await manager.api.enable_injection(s.ip_addr, "tablet_load_stats_refresh_before_rebalancing", one_shot=False)
            await manager.api.enable_injection(s.ip_addr, "tablet_split_finalization_postpone", one_shot=False)
        await manager.api.enable_injection(s2.ip_addr, "split_sstable_rewrite", one_shot=False)
        s2_log = await manager.server_open_log(s2.server_id)
        await manager.enable_tablet_balancing()
        # s2 is in split mode now, its main group was flushed, and new writes go to the split-ready groups.
        await manager.api.wait_for_injection_enter(s2.ip_addr, "split_sstable_rewrite")

        logger.info("Run non-incremental repair, which replays the hint for D into a split-ready group on s2")
        await manager.api.disable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay")
        await manager.api.tablet_repair(s1.ip_addr, ks, "test", "all", incremental_mode="disabled")

        async def fragments_on_s2():
            return await cql.run_async(
                f"SELECT pk, mutation_source, mutation_fragment_kind, metadata FROM MUTATION_FRAGMENTS({ks}.test)",
                host=host_s2)

        d_in_memtable = {r.pk for r in await fragments_on_s2()
                         if r.pk in keys and r.mutation_fragment_kind == "clustering row" and r.mutation_source.startswith("memtable")}
        assert d_in_memtable == set(keys), f"D isn't in memtable on s2: {d_in_memtable}"

        logger.info("Let the split compaction of T's sstable run on the main group of s2")
        s2_mark = await s2_log.mark()
        await manager.api.message_injection(s2.ip_addr, "split_sstable_rewrite")
        await s2_log.wait_for("split_sstable_rewrite: released", from_mark=s2_mark)
        await manager.api.disable_injection(s2.ip_addr, "split_sstable_rewrite")
        await s2_log.wait_for(r"Split 1 sstables to", from_mark=s2_mark)
        await manager.api.keyspace_flush(s2.ip_addr, ks, "test")

        # Everything is in sstables now. The row cache is skipped: it still holds T, as it isn't
        # invalidated by compaction, so reads would only see D once the cache entry is evicted.
        has_tombstone = set()
        has_row = set()
        for r in await fragments_on_s2():
            if r.pk not in keys or not r.mutation_source.startswith("sstable"):
                continue
            if r.mutation_fragment_kind == "clustering row":
                has_row.add(r.pk)
            elif r.mutation_fragment_kind == "partition start" and json.loads(r.metadata).get("tombstone"):
                has_tombstone.add(r.pk)
        assert has_row == set(keys)
        resurrected = has_row - has_tombstone
        assert not resurrected, f"T was purged on s2 while D is still around, resurrecting keys {sorted(resurrected)}"

        for s in [s1, s2]:
            await manager.api.disable_injection(s.ip_addr, "tablet_split_finalization_postpone")
