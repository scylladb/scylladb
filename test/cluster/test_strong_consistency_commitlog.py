#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from test.cluster.test_strong_consistency import DEFAULT_CMDLINE, get_table_raft_group_id, wait_for_leader
from test.cluster.util import new_test_keyspace, reconnect_driver
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts
from test.pylib.tablets import get_tablet_replica
from cassandra.query import SimpleStatement, ConsistencyLevel

import aiohttp
import asyncio
import glob
import logging
import os
import pytest
import time
import uuid

logger = logging.getLogger(__name__)


@pytest.mark.asyncio
async def test_data_survives_crash(manager: ScyllaClusterManager):
    """Verify that SC table data survives a non-graceful crash and is recovered
    from commitlog replay. After a crash, committed raft entries in the commitlog
    must be re-applied to memtables even if they were already snapshotted, because
    the snapshot data may not have been flushed to sstables."""
    config = {
        # Prevent automatic memtable flushes so data stays in the commitlog
        # and is not persisted to sstables before the crash.
        'commitlog_total_space_in_mb': 10000,
    }
    cmdline = [
        '--logger-log-level', 'sc_groups_manager=debug',
        '--logger-log-level', 'sc_coordinator=debug',
        '--logger-log-level', 'sc_state_machine=debug',
        '--logger-log-level', 'raft_groups_storage=debug',
    ]
    server = await manager.server_add(config=config, cmdline=cmdline)
    (cql, hosts) = await manager.get_ready_cql([server])

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1} AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        for pk in range(5):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")

        # Crash the node (non-graceful stop — no flush)
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        (cql, hosts) = await manager.get_ready_cql([server])

        for pk in range(5):
            rows = await cql.run_async(f"SELECT * FROM {ks}.test WHERE pk = {pk};")
            assert len(rows) == 1, f"Expected 1 row for pk={pk}, got {len(rows)}"
            assert rows[0].c == pk * 10, f"pk={pk}: expected c={pk * 10}, got c={rows[0].c}"

        # Verify that the recovered descriptor was persisted during replay.
        # The one-pass replay writes each group's snapshot index and term into
        # its system.raft_groups row when the commit index it read from the batch
        # headers is above the row's index, which is 0 for a group that never
        # released a segment.
        table_id = await manager.get_table_id(ks.replace('"', ''), "test")
        tablet_rows = await cql.run_async(f"SELECT raft_group_id FROM system.tablets WHERE table_id = {table_id}")
        assert len(tablet_rows) == 1
        group_id = tablet_rows[0].raft_group_id
        snp_rows = await cql.run_async(
            f"SELECT snapshot_idx, snapshot_term FROM system.raft_groups WHERE shard = 0 AND group_id = {group_id}")
        assert len(snp_rows) == 1, f"Expected a row for group {group_id}"
        assert snp_rows[0].snapshot_idx > 0, f"Expected snapshot_idx > 0 after replay, got {snp_rows[0].snapshot_idx}"
        assert snp_rows[0].snapshot_term > 0, f"Expected an exact term with the index, got {snp_rows[0].snapshot_term}"

    await manager.server_stop_gracefully(server.server_id)


@pytest.mark.asyncio
async def test_schema_upgrade_during_replay(manager: ScyllaClusterManager):
    """Verify that SC table data survives a crash even when the schema was altered
    between writes. During commitlog replay, mutations written under the old schema
    must be upgraded to the current schema before being applied to memtables."""
    config = {
        # Prevent automatic memtable flushes so data stays in the commitlog
        # and is not persisted to sstables before the crash.
        'commitlog_total_space_in_mb': 10000,
    }
    cmdline = [
        '--logger-log-level', 'sc_groups_manager=debug',
        '--logger-log-level', 'sc_coordinator=debug',
        '--logger-log-level', 'sc_state_machine=debug',
        '--logger-log-level', 'raft_groups_storage=debug',
    ]
    server = await manager.server_add(config=config, cmdline=cmdline)
    (cql, hosts) = await manager.get_ready_cql([server])

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1} AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        # Write under the original schema
        for pk in range(5):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")

        # ALTER TABLE — adds a new column, changing the schema version
        await cql.run_async(f"ALTER TABLE {ks}.test ADD v text;")

        # Write under the new schema
        for pk in range(5, 10):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c, v) VALUES ({pk}, {pk * 10}, 'hello')")

        # Crash the node (non-graceful stop — no flush)
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        (cql, hosts) = await manager.get_ready_cql([server])

        # Verify rows written under the old schema
        for pk in range(5):
            rows = await cql.run_async(f"SELECT * FROM {ks}.test WHERE pk = {pk};")
            assert len(rows) == 1, f"Expected 1 row for pk={pk}, got {len(rows)}"
            assert rows[0].c == pk * 10, f"pk={pk}: expected c={pk * 10}, got c={rows[0].c}"
            assert rows[0].v is None, f"pk={pk}: expected v=None, got v={rows[0].v}"

        # Verify rows written under the new schema
        for pk in range(5, 10):
            rows = await cql.run_async(f"SELECT * FROM {ks}.test WHERE pk = {pk};")
            assert len(rows) == 1, f"Expected 1 row for pk={pk}, got {len(rows)}"
            assert rows[0].c == pk * 10, f"pk={pk}: expected c={pk * 10}, got c={rows[0].c}"
            assert rows[0].v == 'hello', f"pk={pk}: expected v='hello', got v={rows[0].v}"

    await manager.server_stop_gracefully(server.server_id)


@pytest.mark.asyncio
async def test_double_crash_recovery(manager: ScyllaClusterManager):
    """Verify that SC table data survives two consecutive crashes.
    Write data, crash, restart (commitlog replay restores data), write more data,
    crash again, restart, and verify all data (from both write phases) is present."""
    config = {
        'commitlog_total_space_in_mb': 10000,
    }
    cmdline = [
        '--logger-log-level', 'sc_groups_manager=debug',
        '--logger-log-level', 'sc_coordinator=debug',
        '--logger-log-level', 'sc_state_machine=debug',
        '--logger-log-level', 'raft_groups_storage=debug',
    ]
    server = await manager.server_add(config=config, cmdline=cmdline)
    (cql, hosts) = await manager.get_ready_cql([server])

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1} AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        # Phase 1: Write initial data
        for pk in range(10):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")

        # First crash
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        (cql, hosts) = await manager.get_ready_cql([server])

        # Verify phase 1 data survived
        for pk in range(10):
            rows = await cql.run_async(f"SELECT * FROM {ks}.test WHERE pk = {pk};")
            assert len(rows) == 1, f"After 1st crash: expected 1 row for pk={pk}, got {len(rows)}"
            assert rows[0].c == pk * 10

        # Phase 2: Write more data
        for pk in range(10, 20):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")

        # Second crash
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        (cql, hosts) = await manager.get_ready_cql([server])

        # Verify all data (both phases) survived
        for pk in range(20):
            rows = await cql.run_async(f"SELECT * FROM {ks}.test WHERE pk = {pk};")
            assert len(rows) == 1, f"After 2nd crash: expected 1 row for pk={pk}, got {len(rows)}"
            assert rows[0].c == pk * 10

    await manager.server_stop_gracefully(server.server_id)


@pytest.mark.asyncio
async def test_crash_with_multiple_commitlog_segments(manager: ScyllaClusterManager):
    """Verify crash recovery when data spans multiple commitlog segments.
    Uses a small commitlog segment size to force segment rotation, writes
    enough rows to span multiple segments, crashes, and verifies all data
    is recovered from replaying multiple segment files."""
    config = {
        # Small segment size to force multiple segments. The minimum effective
        # segment size is clamped internally, but a low value triggers rotation.
        'commitlog_segment_size_in_mb': 1,
        'commitlog_total_space_in_mb': 10000,
    }
    cmdline = [
        '--logger-log-level', 'sc_groups_manager=debug',
        '--logger-log-level', 'sc_coordinator=debug',
        '--logger-log-level', 'sc_state_machine=debug',
        '--logger-log-level', 'raft_groups_storage=debug',
    ]
    server = await manager.server_add(config=config, cmdline=cmdline)
    (cql, hosts) = await manager.get_ready_cql([server])

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1} AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int, padding text);")

        # Write enough rows with padding to span multiple segments.
        num_rows = 200
        padding = 'x' * 4096  # 4KB padding per row to fill segments faster
        for pk in range(num_rows):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c, padding) VALUES ({pk}, {pk * 10}, '{padding}')")

        # Crash
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        (cql, hosts) = await manager.get_ready_cql([server])

        # Verify all rows survived
        rows_by_pk = {}
        for pk in range(num_rows):
            rows = await cql.run_async(f"SELECT pk, c FROM {ks}.test WHERE pk = {pk};")
            assert len(rows) == 1, f"Missing row for pk={pk}"
            rows_by_pk[pk] = rows[0].c
        assert len(rows_by_pk) == num_rows, f"Expected {num_rows} rows, got {len(rows_by_pk)}"
        for pk in range(num_rows):
            assert rows_by_pk[pk] == pk * 10, f"pk={pk}: expected c={pk * 10}, got c={rows_by_pk[pk]}"

    await manager.server_stop_gracefully(server.server_id)


@pytest.mark.asyncio
async def test_crash_recovery_multi_tablet(manager: ScyllaClusterManager):
    """Verify crash recovery with multiple tablets (independent raft groups).
    Creates a table with 4 tablets, writes data distributed across all tablets,
    crashes, and verifies all data is recovered — testing that commitlog replay
    correctly routes entries to multiple independent raft groups."""
    config = {
        'commitlog_total_space_in_mb': 10000,
    }
    cmdline = [
        '--logger-log-level', 'sc_groups_manager=debug',
        '--logger-log-level', 'sc_coordinator=debug',
        '--logger-log-level', 'sc_state_machine=debug',
        '--logger-log-level', 'raft_groups_storage=debug',
    ]
    server = await manager.server_add(config=config, cmdline=cmdline)
    (cql, hosts) = await manager.get_ready_cql([server])

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 4} AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        # Write enough rows to ensure data lands on different tablets.
        num_rows = 40
        for pk in range(num_rows):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")

        # Crash
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        (cql, hosts) = await manager.get_ready_cql([server])

        # Verify all rows survived
        rows_by_pk = {}
        for pk in range(num_rows):
            rows = await cql.run_async(f"SELECT pk, c FROM {ks}.test WHERE pk = {pk};")
            assert len(rows) == 1, f"Missing row for pk={pk}"
            rows_by_pk[pk] = rows[0].c
        assert len(rows_by_pk) == num_rows, f"Expected {num_rows} rows, got {len(rows_by_pk)}"
        for pk in range(num_rows):
            assert rows_by_pk[pk] == pk * 10, f"pk={pk}: expected c={pk * 10}, got c={rows_by_pk[pk]}"

    await manager.server_stop_gracefully(server.server_id)


@pytest.mark.asyncio
async def test_crash_recovery_after_flush(manager: ScyllaClusterManager):
    """Verify crash recovery when some data was flushed to sstables before the crash.
    Write data, flush it to sstables (so it is persisted on disk), then write
    more data (which exists only in the commitlog), crash, and verify both the
    flushed and unflushed data are present after recovery."""
    config = {
        'commitlog_total_space_in_mb': 10000,
    }
    cmdline = [
        '--logger-log-level', 'sc_groups_manager=debug',
        '--logger-log-level', 'sc_coordinator=debug',
        '--logger-log-level', 'sc_state_machine=debug',
        '--logger-log-level', 'raft_groups_storage=debug',
    ]
    server = await manager.server_add(config=config, cmdline=cmdline)
    (cql, hosts) = await manager.get_ready_cql([server])

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1} AND consistency = 'global'") as ks:
        ks_name = ks.replace('"', '')  # strip quotes for API call
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        # Phase 1: Write data and flush to sstables
        for pk in range(10):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")
        await manager.api.keyspace_flush(server.ip_addr, ks_name)

        # Phase 2: Write more data (only in commitlog, not flushed)
        for pk in range(10, 20):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")

        # Crash (non-graceful — phase 2 data is only in commitlog)
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        (cql, hosts) = await manager.get_ready_cql([server])

        # Verify all data: flushed (phase 1) + replayed from commitlog (phase 2)
        for pk in range(20):
            rows = await cql.run_async(f"SELECT * FROM {ks}.test WHERE pk = {pk};")
            assert len(rows) == 1, f"Expected 1 row for pk={pk}, got {len(rows)}"
            assert rows[0].c == pk * 10, f"pk={pk}: expected c={pk * 10}, got c={rows[0].c}"

    await manager.server_stop_gracefully(server.server_id)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_unapplied_entry_survives_aborted_apply(manager: ScyllaClusterManager):
    """
    Verify that a committed raft entry whose application is aborted is recovered
    after a crash. Until state_machine::apply() puts the entry in a memtable, the
    entry is committed but not applied, so the group's record of its segment has
    to keep the segment for replay after a restart. The apply waits on an
    injection, since a failed apply would take the node down.

    Reproducer of SCYLLADB-5053.
    """
    config = {
        # Prevent automatic memtable flushes so data stays in the commitlog.
        "commitlog_total_space_in_mb": 10000,
    }
    cmdline = [
        "--logger-log-level", "sc_state_machine=debug",
        "--logger-log-level", "raft_groups_storage=debug",
    ]
    server = await manager.server_add(config=config, cmdline=cmdline)
    cql = await manager.get_cql_exclusive(server)

    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', "
                        "'replication_factor': 1} AND tablets = {'initial': 1} "
                        "AND consistency = 'global'")
    await cql.run_async("CREATE TABLE ks.tbl (pk int PRIMARY KEY, c int);")

    await cql.run_async("INSERT INTO ks.tbl (pk, c) VALUES (0, 0)")

    # Start a fresh segment so that the entry written below is not kept alive by
    # the earlier entries of the group (e.g. its configuration), which share the
    # current one.
    await manager.api.flush_all_keyspaces(server.ip_addr)

    wait_injection = "strong_consistency_state_machine_wait_before_apply"
    await manager.api.enable_injection(server.ip_addr, wait_injection, one_shot=True)

    # The single replica commits the entry right away, but its apply waits, so the
    # write is never acknowledged.
    write = cql.run_async("INSERT INTO ks.tbl (pk, c) VALUES (1, 10)")
    await manager.api.wait_for_injection_enter(server.ip_addr, wait_injection)

    # The commitlog never deletes the active segment, so a crash alone cannot
    # lose the entry. Flushing closes the active segment and flushes every
    # memtable, which makes the commitlog delete each closed segment that
    # nothing holds anymore.
    await manager.api.flush_all_keyspaces(server.ip_addr)

    await manager.server_stop(server.server_id, convict=False)
    await asyncio.gather(write, return_exceptions=True)

    await manager.server_start(server.server_id)
    cql = await manager.get_cql_exclusive(server)

    # Both the applied and the committed but unapplied entries must be there.
    for pk, c in [(0, 0), (1, 10)]:
        rows = await cql.run_async(f"SELECT c FROM ks.tbl WHERE pk = {pk}")
        assert [r.c for r in rows] == [c], f"pk={pk}"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncated_copies_are_dropped_on_replay(manager: ScyllaClusterManager):
    """A leader change makes raft truncate the uncommitted end of the old leader's
    log and store the new leader's entries at the same indexes. The commitlog is
    append-only, so the truncated copies stay on disk next to the new ones, and
    nothing on disk marks them as stale. Replay reads the batches in the order
    they were written, and a batch that starts at an index replay has already
    buffered replaces the buffered entries from that index on. So the copy
    written last wins, and the truncated copies are never applied.

    Drive the path: isolate the leader so its writes cannot commit, let a new
    leader take over and reuse those indexes, bring the old leader back so it
    replaces its conflicting entries, then crash it so replay finds two copies
    of the same indexes."""
    config = {
        # Keep the entries in the commitlog rather than letting a flush move them
        # to sstables before the crash.
        'commitlog_total_space_in_mb': 10000,
    }
    cmdline = [
        '--logger-log-level', 'raft_groups_storage=debug',
        '--logger-log-level', 'raft_commitlog=debug',
        '--logger-log-level', 'raft_commitlog_replay=debug',
        # "Dropping append request" is logged here, and the test waits for it.
        '--logger-log-level', 'raft_group_registry=debug',
    ]
    # Distinct racks, so replication_factor 3 is allowed.
    servers = await manager.servers_add(3, config=config, cmdline=cmdline, property_file=[
        {"dc": "dc1", "rack": "r1"}, {"dc": "dc1", "rack": "r2"}, {"dc": "dc1", "rack": "r3"}])
    cql, hosts = await manager.get_ready_cql(servers)
    host_by_id = {str(await manager.get_host_id(s.server_id)): (s, h) for s, h in zip(servers, hosts)}

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 3} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        # Committed baseline, below the indexes the doomed writes take.
        for pk in range(5):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")

        table_id = await manager.get_table_id(ks, "test")
        rows = await cql.run_async(f"SELECT raft_group_id FROM system.tablets WHERE table_id = {table_id}")
        group_id = str(rows[0].raft_group_id)

        async def leader_of(group: str) -> str:
            for s in servers:
                try:
                    result = await manager.api.get_raft_leader(s.ip_addr, group)
                except Exception:
                    continue
                if uuid.UUID(result).int != 0:
                    return result
            return None

        leader_id = await wait_for(lambda: leader_of(group_id), time.time() + 60)
        old_leader, old_leader_host = host_by_id[leader_id]
        followers = [s for s in servers if s.server_id != old_leader.server_id]
        logger.info(f"group {group_id}: leader is {old_leader.ip_addr}")

        # Cut the leader off from a quorum for this group: its next entries are
        # appended locally, and to its commitlog, but can never commit.
        for f in followers:
            await manager.api.enable_injection(f.ip_addr, "raft_drop_incoming_append_entries_for_specified_group",
                                               one_shot=False, parameters={"value": group_id})
        follower_logs = [await manager.server_open_log(f.server_id) for f in followers]
        marks = [await log.mark() for log in follower_logs]

        # These writes never commit. Fire them without waiting.
        doomed = [cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({100 + i}, {999})",
                                host=old_leader_host) for i in range(3)]
        for log, mark in zip(follower_logs, marks):
            await log.wait_for(rf"Dropping append request .* for group {group_id}",
                               from_mark=mark, timeout=120)

        # Take the old leader out so the followers can elect among themselves,
        # and let the doomed writes fail.
        await manager.server_stop(old_leader.server_id, convict=False)
        for task in doomed:
            try:
                await asyncio.wait_for(task, timeout=60)
            except Exception as e:
                logger.debug(f"doomed write failed as expected: {e}")
        for f in followers:
            await manager.api.disable_injection(f.ip_addr, "raft_drop_incoming_append_entries_for_specified_group")

        # The new leader reuses the indexes the old leader had used, with its own
        # entries, and commits them.
        cql, _ = await manager.get_ready_cql(followers)

        # A surviving follower keeps reporting the stopped leader until an
        # election happens, so wait for a leader on a different node.
        async def elected_new_leader():
            for s in followers:
                try:
                    result = await manager.api.get_raft_leader(s.ip_addr, group_id)
                except Exception:
                    continue
                if uuid.UUID(result).int != 0 and result != leader_id:
                    return result
            return None

        new_leader_id = await wait_for(elected_new_leader, time.time() + 120)
        logger.info(f"group {group_id}: new leader is {new_leader_id}")
        # The coordinator's leader cache can still point at the stopped node for a
        # moment, so a write may be forwarded to it and fail; retry until the
        # cache catches up.
        async def write_with_retry(stmt: str, deadline: float):
            while True:
                try:
                    await cql.run_async(stmt)
                    return
                except Exception as e:
                    if time.time() > deadline:
                        raise
                    logger.debug(f"retrying write after: {e}")
                    await asyncio.sleep(0.5)

        for pk in range(5, 10):
            await write_with_retry(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})",
                                   time.time() + 120)

        # Bring the old leader back. Its start replays the never-committed entries and
        # hands them back to raft. They conflict with the new leader's log, so raft
        # truncates them and stores the new leader's entries at the same indexes. The
        # old leader's commitlog then holds both copies.
        await manager.server_start(old_leader.server_id)
        await manager.servers_see_each_other(servers)
        await reconnect_driver(manager)
        cql, hosts = await manager.get_ready_cql(servers)
        old_leader_host = next(h for h in hosts if h.address == old_leader.ip_addr)

        # The last row the new leader wrote is at an index above the conflicting ones,
        # so once the old leader has applied it, it has stored the entries that replace
        # them. A CL=ONE read is served by the replica that receives it.
        async def old_leader_caught_up():
            stmt = SimpleStatement(f"SELECT c FROM {ks}.test WHERE pk = 9",
                                   consistency_level=ConsistencyLevel.ONE)
            return True if len(await cql.run_async(stmt, host=old_leader_host)) == 1 else None
        await wait_for(old_leader_caught_up, time.time() + 180)
        logger.info("old leader replaced its conflicting entries")

        # Crash the old leader, so that replay finds both copies of those indexes.
        old_log = await manager.server_open_log(old_leader.server_id)
        await manager.server_stop(old_leader.server_id, convict=False)
        replay_mark = await old_log.mark()
        await manager.server_start(old_leader.server_id)
        await manager.servers_see_each_other(servers)

        # Replay must have met the truncated copies and dropped them: its summary line
        # for the group counts the buffered entries that a later batch replaced.
        await old_log.wait_for(rf"raft_commitlog_replay - group {group_id}: floor=.*, replaced=[1-9]",
                               from_mark=replay_mark, timeout=180)

        # And the data must be the new leader's: the doomed rows were never
        # committed by anyone, so they must not appear on any replica.
        await reconnect_driver(manager)
        cql, hosts = await manager.get_ready_cql(servers)
        # Strongly consistent reads target one partition at a time.
        for host in hosts:
            for pk in range(10):
                rows = await cql.run_async(f"SELECT pk, c FROM {ks}.test WHERE pk = {pk}", host=host)
                assert len(rows) == 1, f"host {host}: expected pk={pk} to be present"
                assert rows[0].c == pk * 10, f"host {host}: pk={pk} has c={rows[0].c}"
            # The doomed writes were never committed by any leader, so they must
            # not have come back with the truncated copies.
            for pk in range(100, 103):
                rows = await cql.run_async(f"SELECT pk FROM {ks}.test WHERE pk = {pk}", host=host)
                assert len(rows) == 0, f"host {host}: never-committed pk={pk} was resurrected"


@pytest.mark.asyncio
@pytest.mark.parametrize("tablet_returns", [False, True])
async def test_migrated_group_is_not_resurrected_on_replay(manager: ScyllaClusterManager, tablet_returns: bool):
    """A tablet that migrates away leaves its raft batches behind in the commitlog
    of the node that lost it. On the way out the group drops its segment
    references, so the segments holding those batches can be reclaimed, and erases
    its row. The tablet cleanup then writes the tablet's commitlog cleanup record,
    at the position of the newest entry in the shard's commitlog.

    The node is killed and replays those batches. It must skip them:

    - The tablet stays away: the shard does not host the group. Replay checks that
      before it reads the row, and the test waits for its message. A crash before
      the cleanup record is written is
      test_replay_after_a_crash_between_the_teardown_and_the_cleanup.
    - tablet_returns: the tablet migrates back to the same shard before the kill.
      The shard hosts the group again, under the same group id and with a new row,
      so the hosting check passes. The batches of the first stay are at or below
      the position of the cleanup record, and that is how replay tells them from
      the batches written after the return. Replaying them would put entries of
      the first stay into the log of the second one. The rows written after the
      return are only on this node, in its commitlog, so they also show that the
      batches above the record are replayed.

    Between nodes, not between shards of one node: intra-node migration of a
    strongly consistent tablet is not implemented (SCYLLADB-2497), so a tablet
    moved to another shard of the same node never finishes migrating."""
    config = {
        # Keep the entries in the commitlog rather than in sstables.
        'commitlog_total_space_in_mb': 10000,
    }
    cmdline = [
        '--logger-log-level', 'raft_commitlog_replay=debug',
        # The replayer logs every raft batch it skips, and why.
        '--logger-log-level', 'commitlog_replayer=debug',
        '--logger-log-level', 'sc_groups_manager=debug',
    ]
    servers = await manager.servers_add(2, config=config, cmdline=cmdline)
    cql, hosts = await manager.get_ready_cql(servers)
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 1} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        for pk in range(5):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")

        table_id = await manager.get_table_id(ks.replace('"', ''), "test")
        tablet_rows = await cql.run_async(f"SELECT raft_group_id FROM system.tablets WHERE table_id = {table_id}")
        assert len(tablet_rows) == 1
        group_id = str(tablet_rows[0].raft_group_id)

        # Move the tablet to the other node. The losing node's commitlog keeps the
        # entries it already wrote for this group.
        tablet_token = 0  # only one tablet
        src_host_id, src_shard = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
        src_server = next(s for s, hid in zip(servers, host_ids) if hid == src_host_id)
        dst_host_id = next(hid for hid in host_ids if hid != src_host_id)
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test",
                                      src_host_id, src_shard, dst_host_id, 0, tablet_token)
        await manager.api.quiesce_topology(servers[0].ip_addr)
        logger.info(f"group {group_id}: moved tablet from {src_host_id}:{src_shard} to {dst_host_id}:0")

        num_rows = 5
        if tablet_returns:
            await manager.api.move_tablet(servers[0].ip_addr, ks, "test",
                                          dst_host_id, 0, src_host_id, src_shard, tablet_token)
            await manager.api.quiesce_topology(servers[0].ip_addr)
            logger.info(f"group {group_id}: moved tablet back to {src_host_id}:{src_shard}")

            # The group may still be electing its leader on the node it returned to.
            async def insert(pk: int):
                await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")
                return True
            num_rows = 10
            for pk in range(5, num_rows):
                await wait_for(lambda: insert(pk), time.time() + 60)

        # Crash the node that the tablet left, so the batches the group wrote there
        # before that have to go through its replay.
        log = await manager.server_open_log(src_server.server_id)
        mark = await log.mark()
        await manager.server_stop(src_server.server_id, convict=False)
        await manager.server_start(src_server.server_id)
        await manager.servers_see_each_other(servers)
        await reconnect_driver(manager)
        cql = manager.get_cql()

        # Replay must have skipped the batches the group wrote before the tablet left.
        skipped = (rf"group {group_id} wrote it before tablet .* was last cleaned up" if tablet_returns
                   else rf"group {group_id} is not hosted by this shard")
        await log.wait_for(rf"commitlog_replayer - raft batch at .*: {skipped}", from_mark=mark, timeout=120)

        # And the data must be intact, served from the node that now owns the tablet.
        # That node may have just restarted, so a read is retried until it succeeds.
        for pk in range(num_rows):
            rows = await wait_for(lambda: cql.run_async(f"SELECT * FROM {ks}.test WHERE pk = {pk};"), time.time() + 60)
            assert len(rows) == 1, f"Expected 1 row for pk={pk}, got {len(rows)}"
            assert rows[0].c == pk * 10, f"pk={pk}: expected c={pk * 10}, got c={rows[0].c}"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_replay_after_a_crash_between_the_teardown_and_the_cleanup(manager: ScyllaClusterManager):
    """A migration stops the leaving replica from hosting the group when the cleanup
    stage is published, and the teardown then drops its segment references and
    erases the group's row. The tablet cleanup writes the tablet's commitlog cleanup
    record only after that teardown. So a crash in between leaves no cleanup record,
    and segments that can be reclaimed.

    Replay on that node must still skip the group's batches. The only thing that
    says so is the hosting rule: a leaving replica stops hosting the group at the
    cleanup stage. The replica list alone would say that the shard hosts the group,
    because the leaving replica stays in tablet_info::replicas until end_migration,
    and replay would then recover a log whose segments the teardown has already
    given up. After the boot the coordinator repeats the cleanup step."""
    config = {
        'commitlog_total_space_in_mb': 10000,
        # The coordinator sleeps while the cleanup below is held. The load stats
        # refresh wakes it once the hold is lifted.
        'tablet_load_stats_refresh_interval_in_seconds': 1,
    }
    cmdline = [
        '--logger-log-level', 'raft_commitlog_replay=debug',
        # The replayer logs every raft batch it skips, and why.
        '--logger-log-level', 'commitlog_replayer=debug',
        '--logger-log-level', 'sc_groups_manager=debug',
    ]
    servers = await manager.servers_add(2, config=config, cmdline=cmdline)
    cql, hosts = await manager.get_ready_cql(servers)
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 1} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        for pk in range(5):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({pk}, {pk * 10})")

        table_id = await manager.get_table_id(ks.replace('"', ''), "test")
        tablet_rows = await cql.run_async(f"SELECT raft_group_id FROM system.tablets WHERE table_id = {table_id}")
        assert len(tablet_rows) == 1
        group_id = str(tablet_rows[0].raft_group_id)

        tablet_token = 0  # only one tablet
        src_host_id, src_shard = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
        src_server = next(s for s, hid in zip(servers, host_ids) if hid == src_host_id)
        dst_host_id = next(hid for hid in host_ids if hid != src_host_id)
        dst_server = next(s for s, hid in zip(servers, host_ids) if hid == dst_host_id)

        # Hold the coordinator at cleanup until the leaving replica has torn the group
        # down. The cleanup RPC follows the stage's publish with no barrier, so without
        # the hold the replica can crash before it applies the stage that ends its hosting.
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, "cleanup_tablet_wait", one_shot=False)
                               for s in servers])
        log = await manager.server_open_log(src_server.server_id)
        mark = await log.mark()
        migration = asyncio.create_task(
            manager.api.move_tablet(dst_server.ip_addr, ks, "test",
                                    src_host_id, src_shard, dst_host_id, 0, tablet_token))
        # The teardown gives up the segment references before it destroys the server.
        await log.wait_for(rf"raft server for group id {group_id} is destroyed", from_mark=mark, timeout=120)

        # Crash the leaving replica as the tablet cleanup starts, before it writes the cleanup record.
        # The hold is lifted on src first: the resumed coordinator crashes src, and dst stays up.
        # When src is the coordinator, src can exit before it answers the request that lifts its hold.
        await manager.api.enable_injection(src_server.ip_addr, "cleanup_tablet_crash", one_shot=True)
        try:
            await manager.api.disable_injection(src_server.ip_addr, "cleanup_tablet_wait")
        except aiohttp.ClientError as e:
            logger.info(f"lifting src's hold failed, src may have exited: {e}")
        await manager.api.disable_injection(dst_server.ip_addr, "cleanup_tablet_wait")
        await log.wait_for('Crashing tablet cleanup', from_mark=mark, timeout=120)

        # The process is gone already; server_stop lets the manager catch up with the
        # exit before the restart.
        await manager.server_stop(src_server.server_id, convict=False)
        await manager.server_start(src_server.server_id)
        # No cleanup record was written, so only the hosting rule keeps replay off the group.
        await log.wait_for(rf"commitlog_replayer - raft batch at .*: group {group_id} is not hosted by this shard",
                           from_mark=mark, timeout=120)

        await manager.api.quiesce_topology(dst_server.ip_addr)
        # The move was asked of dst, which stayed up, so the call returns once the
        # coordinator's retried cleanup lets the migration end.
        await migration
        await reconnect_driver(manager)
        # The new session may not be connected to dst yet, and get_tablet_replica() queries dst.
        cql, _ = await manager.get_ready_cql(servers)
        # With RF=1 the rows stay readable after a rollback too, so check where the tablet is.
        replica_host_id, _ = await get_tablet_replica(manager, dst_server, ks, 'test', tablet_token)
        assert replica_host_id == dst_host_id, "the migration did not finish after the crash"
        for pk in range(5):
            rows = await cql.run_async(f"SELECT * FROM {ks}.test WHERE pk = {pk};")
            assert len(rows) == 1, f"Expected 1 row for pk={pk}, got {len(rows)}"
            assert rows[0].c == pk * 10, f"pk={pk}: expected c={pk * 10}, got c={rows[0].c}"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_crash_after_recycling_a_segment(manager: ScyllaClusterManager):
    """A recycled segment keeps its old contents past the point the new writer
    reached, and those sectors carry valid checksums and the previous segment's id.
    Replay reports the old contents as a segment_truncation: the point where writing
    stopped, with no data lost.

    Reported as damage, the old contents refuse the boot of every node that hosts a
    strongly consistent group and has been up long enough to recycle a segment. A
    short test never recycles, so the test sets a small commitlog_total_space_in_mb
    and asserts that recycling happened. A node refuses to start with strongly
    consistent tables on a commitlog that cannot hold a group's largest raft batch,
    so the test lowers the groups' raft log bound too."""
    config = {
        # Small segments and a small budget, so the commitlog reclaims and recycles
        # rather than keeping every segment it ever wrote.
        'commitlog_segment_size_in_mb': 1,
        'commitlog_total_space_in_mb': 5,
        'error_injections_at_startup': [{'name': 'sc_raft_max_log_size', 'value': str(512 * 1024)}],
    }
    cmdline = ['--logger-log-level', 'commitlog=debug']
    server = await manager.server_add(config=config, cmdline=cmdline)
    cql, hosts = await manager.get_ready_cql([server])
    log = await manager.server_open_log(server.server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 1} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int, padding text);")

        padding = 'x' * 4096
        rows = 600
        for pk in range(rows):
            await cql.run_async(
                f"INSERT INTO {ks}.test (pk, c, padding) VALUES ({pk}, {pk * 10}, '{padding}')")

        # Without a recycled segment the crash below exercises nothing.
        await log.wait_for('Recycling segment file', timeout=120)

        mark = await log.mark()
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        # The replay must have met a truncated tail, or this test passes
        # without exercising the classification it is about.
        await log.wait_for('Truncated file:', from_mark=mark, timeout=120)
        await log.wait_for('Log replay complete for user tables', from_mark=mark, timeout=120)
        cql = manager.get_cql()
        await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)

        # One partition at a time: a strongly consistent query cannot span them.
        for pk in (0, rows // 2, rows - 1):
            got = await cql.run_async(f"SELECT c FROM {ks}.test WHERE pk = {pk}")
            assert len(got) == 1 and got[0].c == pk * 10, f"pk={pk} did not survive the crash"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_fragmented_raft_batch_survives_crash(manager: ScyllaClusterManager):
    """A raft batch can be larger than half a commitlog segment, the most one
    unfragmented entry holds. The commitlog then writes it as fragments over
    several segments, and replay has to put it back together.

    A follower is stopped while the leader commits one row larger than a segment
    (sc_raft_max_command_size lets raft take it). The follower comes back, writes
    the entry it missed as a fragmented batch, and is killed before it flushes
    it. The leader is then stopped and the remaining replica refuses to lead, so
    the restarted follower leads: it wins the election only if replay rebuilt
    its log, and the row read back comes from its own state machine."""
    segment_size = 1024 * 1024
    config = {
        'commitlog_segment_size_in_mb': segment_size // (1024 * 1024),
        # Keep the entries in the commitlog rather than in sstables.
        'commitlog_total_space_in_mb': 10000,
        'error_injections_at_startup': [
            {'name': 'sc_raft_max_command_size', 'value': str(2 * segment_size)},
        ],
    }
    cmdline = [
        # write_raft_batch() logs every batch with its size.
        '--logger-log-level', 'raft_commitlog=trace',
        # The commitlog logs an entry too large for one segment as it starts
        # writing it in fragments.
        '--logger-log-level', 'commitlog=debug',
    ]
    servers = await manager.servers_add(3, config=config, cmdline=cmdline, auto_rack_dc='dc1')
    leader, other, follower = servers
    cql, hosts = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()
    # Before the group exists, so that its first election picks the leader.
    for s in (other, follower):
        await manager.api.enable_injection(s.ip_addr, 'avoid_being_raft_leader', one_shot=False)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 3} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c text);")
        table_id = await manager.get_table_id(ks.replace('"', ''), "test")
        tablet_rows = await cql.run_async(f"SELECT raft_group_id FROM system.tablets WHERE table_id = {table_id}")
        assert len(tablet_rows) == 1
        group_id = str(tablet_rows[0].raft_group_id)

        await manager.server_stop_gracefully(follower.server_id)
        value = 'x' * segment_size
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES (0, '{value}')")

        # The restart drops the follower's injection, which it needs to lead below.
        log = await manager.server_open_log(follower.server_id)
        mark = await log.mark()
        await manager.server_start(follower.server_id)
        await log.wait_for(r"Attempting oversized alloc",
                           rf"wrote raft batch: group_id={group_id}, .* size=\d{{7,}}",
                           from_mark=mark, timeout=120)

        # Nothing flushed the row on the follower: after the kill, its commitlog is
        # the only copy it has.
        workdir = await manager.server_get_workdir(follower.server_id)
        sstables = glob.glob(os.path.join(workdir, 'data', ks.replace('"', ''), 'test-*', '*-Data.db'))
        assert not sstables, f"the follower flushed the table: {sstables}"

        await manager.server_stop(follower.server_id, convict=False)
        await manager.server_stop(leader.server_id, convict=False)
        await manager.server_start(follower.server_id)
        await wait_for_leader(manager, other, group_id,
                              expected_host_id=await manager.get_host_id(follower.server_id))

        await reconnect_driver(manager)
        cql = manager.get_cql()
        got = await cql.run_async(f"SELECT c FROM {ks}.test WHERE pk = 0")
        assert len(got) == 1 and got[0].c == value, "the row did not survive the crash"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restart_with_committed_entries_in_an_unknown_schema_version(manager: ScyllaClusterManager):
    """A replica restarts holding committed entries in a schema version that group0
    has not delivered to it yet (SCYLLADB-5027).

    A tablet's raft group and group0 are independent, so a replica persists and commits
    the group's entries whatever schema version they carry. Replay runs before group0
    starts, so nothing can fetch the version then: replay leaves the entries to the
    state machine, which applies them after startup.

    The third node runs avoid_being_raft_leader, so it follows both group0 and the
    table's group, and drops group0 append entries, so an ALTER TABLE reaches only the
    other two nodes. Writes through one of those reach the third node as committed
    entries in the new version, and its applier waits in the group0 barrier. The node
    is then restarted gracefully and must come back and serve the rows.
    """
    servers = await manager.servers_add(2, cmdline=DEFAULT_CMDLINE, auto_rack_dc='my_dc')
    follower = await manager.server_add(config={'error_injections_at_startup': ['avoid_being_raft_leader']},
                                        cmdline=DEFAULT_CMDLINE, property_file={'dc': 'my_dc', 'rack': 'rack3'})
    servers.append(follower)
    cql, hosts = await manager.get_ready_cql(servers)
    follower_host_id = await manager.get_host_id(follower.server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 3} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        group_id = await get_table_raft_group_id(manager, ks, 'test')
        assert await wait_for_leader(manager, servers[0], group_id) != follower_host_id

        group0_id = (await cql.run_async("SELECT value FROM system.scylla_local WHERE key = 'raft_group0_id'"))[0].value
        await manager.api.enable_injection(follower.ip_addr, "raft_drop_incoming_append_entries_for_specified_group",
                                           one_shot=False, parameters={'value': group0_id})
        # The follower never gets the new version: the driver's schema agreement wait
        # times out and the ALTER returns anyway.
        await cql.run_async(f"ALTER TABLE {ks}.test ADD v int", host=hosts[0])

        log = await manager.server_open_log(follower.server_id)
        mark = await log.mark()
        # The follower learns each commit index from the next append, so all but the
        # last entry are committed in its batch headers.
        rows = 5
        for pk in range(rows):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c, v) VALUES ({pk}, {pk * 10}, {pk})", host=hosts[0])
        await log.wait_for("has no local schema version .* running a group0 read barrier", from_mark=mark, timeout=60)

        mark = await log.mark()
        await manager.server_stop_gracefully(follower.server_id)
        await manager.server_start(follower.server_id)
        await log.wait_for("writes table .* in schema version .*, which this node does not have yet",
                           from_mark=mark, timeout=60)
        cql, hosts = await manager.get_ready_cql(servers)
        # A CL=ONE read is served by the replica that receives it. The follower applies
        # the entries after startup, so poll.
        async def follower_serves_the_rows():
            for pk in range(rows):
                got = await cql.run_async(SimpleStatement(f"SELECT c, v FROM {ks}.test WHERE pk = {pk}",
                                                          consistency_level=ConsistencyLevel.ONE), host=hosts[2])
                if [(r.c, r.v) for r in got] != [(pk * 10, pk)]:
                    return None
            return True
        await wait_for(follower_serves_the_rows, time.time() + 60)
