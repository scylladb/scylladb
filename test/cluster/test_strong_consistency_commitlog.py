#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from test.cluster.test_strong_consistency import wait_for_leader
from test.cluster.util import commitlog_sector_has_data, commitlog_segment_payload, commitlog_segments, \
    corrupt_commitlog_segment, get_commitlog_segment_id, new_test_keyspace, reconnect_driver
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
@pytest.mark.parametrize("o_dsync", [0, 1])
async def test_crash_after_recycling_a_segment(manager: ScyllaClusterManager, o_dsync: int):
    """A recycled segment keeps its old contents past the point the new writer
    reached, and those sectors carry valid checksums and the previous segment's id.
    Replay reports the old contents as a segment_truncation: the point where writing
    stopped, with no data lost.

    Reported as damage, the old contents refuse the boot of every node that hosts a
    strongly consistent group and has been up long enough to recycle a segment. A
    short test never recycles, so the test sets a small commitlog_total_space_in_mb
    and asserts that recycling happened. A node refuses to start with strongly
    consistent tables on a commitlog that cannot hold a group's largest raft batch,
    so the test lowers the groups' raft log bound too.

    O_DSYNC, the production default, writes and recycles segments differently, and
    test.py turns it off, so the test runs both ways."""
    config = {
        # Small segments and a small budget, so the commitlog reclaims and recycles
        # rather than keeping every segment it ever wrote.
        'commitlog_segment_size_in_mb': 1,
        'commitlog_total_space_in_mb': 5,
        'error_injections_at_startup': [{'name': 'sc_raft_max_log_size', 'value': str(512 * 1024)}],
    }
    cmdline = ['--logger-log-level', 'commitlog=debug', '--commitlog-use-o-dsync', str(o_dsync)]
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
async def test_damaged_segment_refuses_the_boot_and_the_override_starts_it(manager: ScyllaClusterManager):
    """A segment that cannot be read in full may have held acknowledged raft batches, so
    replay refuses to start a node that hosts a strongly consistent group, naming the
    segment. strongly_consistent_tables_start_on_damaged_commitlog starts it anyway.

    The boost tests call on_unreadable_segment() by hand; here the damage comes through
    commitlog_replayer. The rows past the damaged sector are gone for good on a single
    replica, so after the override the test only asserts that the table is served again."""
    # The refusal is per shard: with one, the damaged segment is the group's shard's.
    server = await manager.server_add(cmdline=['--smp', '1'])
    cql, _ = await manager.get_ready_cql([server])
    log = await manager.server_open_log(server.server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 1} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int, padding text);")
        padding = 'x' * 4096
        for pk in range(50):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c, padding) VALUES ({pk}, {pk * 10}, '{padding}')")
        await manager.server_stop(server.server_id, convict=False)

        workdir = await manager.server_get_workdir(server.server_id)
        victims = [s for s in commitlog_segments(workdir) if commitlog_sector_has_data(s, 1)]
        assert victims, "no segment holds data past its first sector"
        corrupt_commitlog_segment(victims[0], sector=1)

        mark = await log.mark()
        await manager.server_start(server.server_id, expected_error="cannot replay the raft log: segment")
        corrupted = await log.grep('Corrupted file:', from_mark=mark)
        assert corrupted, "the damaged segment was not reported by the replayer"
        assert os.path.basename(victims[0]) in corrupted[0][0], f"the replayer reported another file: {corrupted[0][0]}"

        await manager.server_update_config(server.server_id, 'strongly_consistent_tables_start_on_damaged_commitlog', True)
        mark = await log.mark()
        await manager.server_start(server.server_id)
        await log.wait_for('Starting because strongly_consistent_tables_start_on_damaged_commitlog is set',
                           from_mark=mark, timeout=120)
        cql = manager.get_cql()
        await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES (-1, -10)")
        got = await cql.run_async(f"SELECT c FROM {ks}.test WHERE pk = -1")
        assert [r.c for r in got] == [-10]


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


# Raft entries that together span several 1 MB segments: each a command just under the
# 100 KB raft command limit.  A burst of concurrent writes usually makes the leader write
# most of it as one batch, which is larger than an unfragmented commitlog entry may be
# (half a segment), so the commitlog spreads it over several segments as fragments.
# How the burst splits into batches depends on timing; whatever it is, 1.9 MB of entries
# do not fit in one segment.
SPANNING_PAYLOAD = 80 * 1024
SPANNING_WRITES = 24
# One shard, so that every segment in the commitlog directory is the group's shard's.
SPANNING_CMDLINE = ['--smp', '1']
SC_UNAPPLIED_ENTRIES = 'scylla_strong_consistency_raft_unapplied_entries'


def segments_holding_burst(workdir: str) -> set[int]:
    """The segments on disk that hold any of the burst's payload, by id.

    Read from the files: the raft_commitlog trace names only the first segment of a
    batch that the commitlog wrote as fragments.
    """
    held = set()
    for path in commitlog_segments(workdir):
        if b'x' * 1024 in commitlog_segment_payload(path):
            held.add(get_commitlog_segment_id(path))
    return held


def write_spanning_burst(cql, ks: str) -> list[asyncio.Future]:
    """Start SPANNING_WRITES concurrent writes of SPANNING_PAYLOAD bytes each; pk i gets c = i."""
    insert = cql.prepare(f"INSERT INTO {ks}.test (pk, c, padding) VALUES (?, ?, ?)")
    padding = b'x' * SPANNING_PAYLOAD
    return [cql.run_async(insert, (pk, pk, padding)) for pk in range(SPANNING_WRITES)]


async def assert_spanning_rows(cql, ks: str) -> None:
    # One partition at a time: a strongly consistent query cannot span them.
    for pk in range(SPANNING_WRITES):
        got = await cql.run_async(f"SELECT c FROM {ks}.test WHERE pk = {pk}")
        assert [r.c for r in got] == [pk], f"pk={pk}: {[r.c for r in got]}"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_unapplied_entries_spanning_segments_survive_a_graceful_stop(manager: ScyllaClusterManager):
    """
    Committed raft entries that were never applied keep every segment they span
    through a graceful stop, and come back on the restart.

    A graceful stop flushes every memtable and lets the commitlog delete each
    segment no reference holds. The group's records then let go of theirs without
    releasing them (raft_commitlog's destructor detaches the references), so the
    segments stay for the replay. A crash never takes this path: it deletes nothing.

    The entries span several segments. A batch the commitlog wrote as fragments has
    one reference, on its first segment, and the later ones stay only because the
    commitlog deletes segments oldest first. With a single replica the restarted
    node has nothing but its own commitlog to recover the entries from.

    A failed apply would take the node down, so the apply is held on an injection,
    and the stop aborts it: resumed once the group is being stopped, it finds no
    schema and waits for the group0 barrier, which the stop aborts.

    Refs SCYLLADB-3748.
    """
    config = {
        'commitlog_segment_size_in_mb': 1,
        # No flush of its own: only the test's flush below decides what is deleted.
        'commitlog_total_space_in_mb': 10000,
    }
    cmdline = SPANNING_CMDLINE + [
        '--logger-log-level', 'sc_groups_manager=debug',
        '--logger-log-level', 'sc_state_machine=debug',
    ]
    server = await manager.server_add(config=config, cmdline=cmdline)
    cql, _ = await manager.get_ready_cql([server])
    workdir = await manager.server_get_workdir(server.server_id)
    log = await manager.server_open_log(server.server_id)
    wait_injection = "strong_consistency_state_machine_wait_before_apply"

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 1} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int, padding blob)")
        table_id = await manager.get_table_id(ks.replace('"', ''), "test")
        [tablet] = await cql.run_async(f"SELECT raft_group_id FROM system.tablets WHERE table_id = {table_id}")
        group_id = str(tablet.raft_group_id)
        # Start a fresh segment, so that the earlier entries of the group (its
        # configuration) keep no segment of the burst alive.
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES (-1, -1)")
        await manager.api.flush_all_keyspaces(server.ip_addr)

        # Hold the applier while the burst is committed: every entry of the burst is
        # committed and none is applied.
        await manager.api.enable_injection(server.ip_addr, wait_injection, one_shot=True)
        await manager.api.enable_injection(server.ip_addr, "sc_state_machine_return_empty_schema", one_shot=True)
        writes = write_spanning_burst(cql, ks)

        labels = {'ks': ks, 'cf': 'test'}
        async def all_committed():
            unapplied = (await manager.metrics.query(server.ip_addr)).get(SC_UNAPPLIED_ENTRIES, labels) or 0
            return True if unapplied >= SPANNING_WRITES else None
        await wait_for(all_committed, time.time() + 60)

        burst = segments_holding_burst(workdir)
        logger.info(f"The burst went to segments {sorted(burst)}")
        assert len(burst) >= 2, f"the burst did not span segments: {sorted(burst)}"

        # Close the active segment and flush every memtable, then stop: the
        # commitlog deletes every segment no reference holds, at the flush and at
        # the stop.
        await manager.api.flush_all_keyspaces(server.ip_addr)
        mark = await log.mark()
        stop = asyncio.create_task(manager.server_stop_gracefully(server.server_id))
        # From here on the group's raft server is being aborted, so the resumed
        # apply cannot get past the barrier.
        await log.wait_for(rf"schedule_raft_group_deletion\(\): group id {group_id}: starting", from_mark=mark, timeout=120)
        await manager.api.message_injection(server.ip_addr, wait_injection)
        await log.wait_for(rf"apply\(\): execution for tablet \S+, group_id={group_id} aborted", from_mark=mark, timeout=120)
        await stop
        await asyncio.gather(*writes, return_exceptions=True)

        left = segments_holding_burst(workdir)
        assert burst <= left, f"segments {sorted(burst - left)} of unapplied entries were deleted at the stop"

        mark = await log.mark()
        await manager.server_start(server.server_id)
        await log.wait_for('Log replay complete for user tables', from_mark=mark, timeout=120)
        cql, _ = await manager.get_ready_cql([server])
        await assert_spanning_rows(cql, ks)


@pytest.mark.asyncio
async def test_segments_of_applied_entries_spanning_segments_are_reclaimed(manager: ScyllaClusterManager):
    """
    Once raft entries that span several segments are applied and their memtable
    is flushed, the commitlog reclaims every one of those segments.

    A reference kept past the apply would leak the segment. The boost test
    test_segment_of_applied_entries_is_reclaimed_strong_consistency checks the same
    for entries in a single segment.

    A group lets go of a segment in a flush round that names it, and the segment
    goes once the descriptor the release writes is flushed too. A one-second data
    lifetime and a 100 ms commitlog timer run such a round for every segment older
    than a second.

    Refs SCYLLADB-3748.
    """
    config = {
        'commitlog_segment_size_in_mb': 1,
        'commitlog_max_data_lifetime_in_seconds': 1,
        'commitlog_sync_period_in_ms': 100,
    }
    server = await manager.server_add(config=config, cmdline=SPANNING_CMDLINE + ['--logger-log-level', 'raft_commitlog=trace'])
    cql, _ = await manager.get_ready_cql([server])
    workdir = await manager.server_get_workdir(server.server_id)
    log = await manager.server_open_log(server.server_id)

    async def batch_segments(mark: int) -> list[int]:
        """The segment each raft batch written since `mark` starts in."""
        lines = await log.grep(r"wrote raft batch: .*, rp=\{\d+, (\d+), \d+\}", from_mark=mark)
        return [int(match.group(1)) for _, match in lines]

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 1} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int, padding blob)")
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES (-1, -1)")
        await manager.api.flush_all_keyspaces(server.ip_addr)

        # The burst's segments are those from its first batch to a write after it:
        # segment ids only grow, and the shard is the only one.  Taken from the log and
        # not from the directory, since the one-second lifetime runs flush rounds, and
        # reclaims segments, while the burst is still being written.
        mark = await log.mark()
        await asyncio.gather(*write_spanning_burst(cql, ks))
        first = min(await batch_segments(mark))
        mark = await log.mark()
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES (-2, -2)")
        last = max(await batch_segments(mark))
        logger.info(f"The burst went to segments {first} to {last}")
        assert first < last, f"the burst did not span segments: {first} to {last}"

        # A strongly consistent read runs a read barrier, which waits until every
        # committed entry is applied; an unapplied one would hold its segment.
        await cql.run_async(f"SELECT c FROM {ks}.test WHERE pk = 0")

        await manager.api.flush_all_keyspaces(server.ip_addr)
        async def burst_reclaimed():
            on_disk = {get_commitlog_segment_id(path) for path in commitlog_segments(workdir)}
            held = sorted(id for id in on_disk if first <= id <= last)
            if held:
                logger.info(f"Segments of the burst still on disk: {held}")
                return None
            return True
        await wait_for(burst_reclaimed, time.time() + 60, period=1)

        # Reclaiming the segments must not have lost the rows.
        await assert_spanning_rows(cql, ks)
