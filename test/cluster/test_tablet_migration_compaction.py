#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Tablet file streaming sends the sstables of a tablet to the pending replica one at a time.
The pending replica must not compact them until all of them have arrived: until then it sees
only part of the tablet's sstables (and only fragments of its sstable runs), so whatever it
compacts is rewritten again when the rest arrives.
"""
import asyncio
import logging
import time

import pytest

from test.pylib.internal_types import HostID, ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_tablet_replica
from test.pylib.util import wait_for
from test.cluster.util import FeatureConfig, new_test_keyspace

logger = logging.getLogger(__name__)

# More than twice the default min_threshold of 4, so that size-tiered compaction has a job
# for the sstables long before the last of them is streamed.
SSTABLE_COUNT = 10
ROWS_PER_SSTABLE = 100

# stream_tablet() waits here on the pending replica, after all the sstables were streamed.
STREAMING_DONE_INJECTION = "pause_after_streaming_tablet_before_fetch_column_mappings"


async def get_sstable_count(manager: ScyllaClusterManager, server: ServerInfo, ks: str) -> int:
    info = await manager.api.get_sstable_info(server.ip_addr, ks, 'test')
    # A shard which has no sstables of the table reports no list at all.
    return sum(len(shard.get('sstables', [])) for shard in info)


async def get_pending_compactions(manager: ScyllaClusterManager, server: ServerInfo, ks: str) -> int:
    return await manager.api.client.get_json(f"/column_family/metrics/pending_compactions/{ks}:test", host=server.ip_addr)


async def get_data_sizes(manager: ScyllaClusterManager, server: ServerInfo, ks: str) -> list[int]:
    """Returns the sizes of the Data components of the sstables of the table `test`, sorted."""
    info = await manager.api.get_sstable_info(server.ip_addr, ks, 'test')
    return sorted(sst['data_size'] for shard in info for sst in shard.get('sstables', []))


async def wait_for_sstable_count(manager: ScyllaClusterManager, server: ServerInfo, ks: str, expected: int):
    async def reached():
        count = await get_sstable_count(manager, server, ks)
        return True if count == expected else None
    await wait_for(reached, time.time() + 60, label=f"sstable_count_{expected}")


async def create_table(manager: ScyllaClusterManager, servers: list[ServerInfo], ks: str, table_opts: str = "") \
        -> tuple[ServerInfo, ServerInfo, tuple[HostID, int], HostID]:
    """
    Creates the single-tablet table `test` and disables auto-compaction for it on its replica
    only, so that the sstables stay as they are written there, while the other node compacts
    normally.

    Returns the source server, the destination server, the source replica and the destination host id.
    """
    await manager.get_cql().run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c text) {table_opts}")
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    replica = await get_tablet_replica(manager, servers[0], ks, 'test', 0)
    src = servers[host_ids.index(replica[0])]
    dst = next(s for s in servers if s != src)
    dst_host_id = host_ids[servers.index(dst)]
    # The REST API disables it in memory, and only on this node.
    await manager.api.disable_autocompaction(src.ip_addr, ks, 'test')
    return src, dst, replica, dst_host_id


async def prepare_tablet_with_similar_sstables(manager: ScyllaClusterManager, servers: list[ServerInfo], ks: str) \
        -> tuple[ServerInfo, ServerInfo, tuple[HostID, int], HostID]:
    """Creates the table `test`, see create_table(), with SSTABLE_COUNT sstables of similar size on its replica."""
    cql = manager.get_cql()
    src, dst, replica, dst_host_id = await create_table(manager, servers, ks)
    value = 'x' * 1024
    for i in range(SSTABLE_COUNT):
        keys = range(i * ROWS_PER_SSTABLE, (i + 1) * ROWS_PER_SSTABLE)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, '{value}')") for k in keys])
        await manager.api.keyspace_flush(src.ip_addr, ks, 'test')
    assert await get_sstable_count(manager, src, ks) == SSTABLE_COUNT
    return src, dst, replica, dst_host_id


async def assert_streamed_sstables_are_untouched(manager: ScyllaClusterManager, dst: ServerInfo, ks: str, log, mark, expected: int):
    """All the streamed sstables are on the pending replica, and compaction neither ran on them nor wants to."""
    assert await get_sstable_count(manager, dst, ks) == expected
    assert await log.grep(rf'\[Compact {ks}\.test ', from_mark=mark) == []
    assert await get_pending_compactions(manager, dst, ks) == 0


async def assert_all_rows(manager: ScyllaClusterManager, ks: str, expected: int = SSTABLE_COUNT * ROWS_PER_SSTABLE):
    rows = await manager.get_cql().run_async(f"SELECT COUNT(*) FROM {ks}.test")
    assert rows[0].count == expected


async def start_cluster(manager: ScyllaClusterManager, storage_config: FeatureConfig = FeatureConfig()) -> list[ServerInfo]:
    # The compaction log level makes each compaction log when it starts, which the tests look for.
    # The short refresh interval lets the coordinator learn quickly that a split is ready.
    servers = await manager.servers_add(2, cmdline=['--smp', '1', '--logger-log-level', 'compaction=debug:compaction_manager=debug:table=debug'],
                                        config=storage_config.get_cluster_cfg({'tablet_load_stats_refresh_interval_in_seconds': 1}))
    await manager.disable_tablet_balancing()
    return servers


KEYSPACE_OPTS = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}"


@pytest.mark.xfail(reason="SCYLLADB-6143")
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_streamed_sstables_are_compacted_only_when_streaming_completes(manager: ScyllaClusterManager, storage_config: FeatureConfig):
    """
    The pending replica of a migrating tablet leaves the sstables it receives alone while the
    tablet is still being streamed, and only once all of them are there does compaction see
    them, all at once. So the sstables, which all fall into one size tier, are compacted by a
    single compaction, rather than by one per min_threshold sstables as they arrive.
    Runs also on object storage, where the sstables are cloned rather than streamed.
    Reproduces SCYLLADB-6143.
    """
    servers = await start_cluster(manager, storage_config)
    async with new_test_keyspace(manager, storage_config.get_keyspace_opts(KEYSPACE_OPTS)) as ks:
        src, dst, replica, dst_host_id = await prepare_tablet_with_similar_sstables(manager, servers, ks)

        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        await manager.api.enable_injection(dst.ip_addr, STREAMING_DONE_INJECTION, one_shot=True, parameters={'keyspace': ks, 'table': 'test'})
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, 'test', replica[0], replica[1], dst_host_id, 0, 0))
        await log.wait_for(f'{STREAMING_DONE_INJECTION}: waiting for message', from_mark=mark)

        await assert_streamed_sstables_are_untouched(manager, dst, ks, log, mark, SSTABLE_COUNT)

        await manager.api.message_injection(dst.ip_addr, STREAMING_DONE_INJECTION)
        await move

        # The sstables aren't held back for good.
        await wait_for_sstable_count(manager, dst, ks, 1)
        compactions = await log.grep(rf'\[Compact {ks}\.test .*\] Compacting ', from_mark=mark)
        assert len(compactions) == 1, f"expected a single compaction of all the streamed sstables, got: {[line for line, _ in compactions]}"
        await assert_all_rows(manager, ks)


@pytest.mark.xfail(reason="SCYLLADB-6143")
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_fragments_of_sstable_runs_are_not_compacted_while_streamed(manager: ScyllaClusterManager):
    """
    The tablet holds a large sstable run of several fragments and a small single-sstable run,
    about the size of one fragment. That's a stable layout, which ICS has no job for. But while
    the tablet is streamed, the pending replica holds, at times, the small run and only a
    fragment or two of the large one, which look like runs of similar size that ICS would
    compact together. It must not, and it must end up with the layout of the source replica.
    Reproduces SCYLLADB-6143.
    """
    servers = await start_cluster(manager)
    async with new_test_keyspace(manager, KEYSPACE_OPTS) as ks:
        # The smallest fragment size there is, and no compression so that the sizes are predictable.
        src, dst, replica, dst_host_id = await create_table(manager, servers, ks,
            "WITH compaction = {'class': 'IncrementalCompactionStrategy', 'sstable_size_in_mb': 1} AND compression = {}")
        cql = manager.get_cql()
        value = 'x' * 4096

        async def write(keys: range):
            for i in range(keys.start, keys.stop, 250):
                await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, '{value}')")
                                       for k in range(i, min(i + 250, keys.stop))])
            await manager.api.keyspace_flush(src.ip_addr, ks, 'test')

        # About 6MB, which major compaction turns into a run of 1MB fragments.
        await write(range(0, 1500))
        await manager.api.keyspace_compaction(src.ip_addr, ks, 'test')
        fragments = await get_sstable_count(manager, src, ks)
        assert fragments >= 4, f"expected a run of several fragments, got {fragments} sstables"
        # About 1MB, the size of a fragment.
        await write(range(1500, 1750))
        sizes = await get_data_sizes(manager, src, ks)
        assert len(sizes) == fragments + 1
        assert await get_pending_compactions(manager, src, ks) == 0

        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        await manager.api.enable_injection(dst.ip_addr, STREAMING_DONE_INJECTION, one_shot=True, parameters={'keyspace': ks, 'table': 'test'})
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, 'test', replica[0], replica[1], dst_host_id, 0, 0))
        await log.wait_for(f'{STREAMING_DONE_INJECTION}: waiting for message', from_mark=mark)

        await assert_streamed_sstables_are_untouched(manager, dst, ks, log, mark, len(sizes))
        assert await get_data_sizes(manager, dst, ks) == sizes

        await manager.api.message_injection(dst.ip_addr, STREAMING_DONE_INJECTION)
        await move

        # The runs were handed over to compaction whole, so ICS has no job for them, as on the source.
        # Logged before the migration completes, so a short timeout is enough.
        await log.wait_for(f'Integrated {len(sizes)} streamed sstables', from_mark=mark, timeout=60)
        assert await get_pending_compactions(manager, dst, ks) == 0
        assert await get_data_sizes(manager, dst, ks) == sizes
        assert await log.grep(rf'\[Compact {ks}\.test ', from_mark=mark) == []
        await assert_all_rows(manager, ks, 1750)
