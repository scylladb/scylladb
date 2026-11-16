#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from test.cluster.util import commitlog_segments, get_commitlog_segment_id, new_test_keyspace, reconnect_driver
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts
from test.pylib.tablets import get_tablet_replica

import aiohttp
import asyncio
import logging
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
        # its system.raft_groups row from the floor the batch headers carried.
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
    after a crash. When state_machine::apply() is aborted before the entry
    reaches a memtable, the entry is committed but not applied, so the group's
    record of its segment has to keep the segment for replay after a restart.

    Reproducer of SCYLLADB-5053.
    """
    config = {
        # Prevent automatic memtable flushes so data stays in the commitlog.
        "commitlog_total_space_in_mb": 10000,
    }
    cmdline = [
        "--logger-log-level", "sc_state_machine=debug",
        "--logger-log-level", "raft_groups_storage=debug",
        # The injected failure reaches the raft server as a background error of the
        # applier fiber, which a strongly consistent group reports through
        # on_internal_error. The node is started with --abort-on-internal-error,
        # which would take it down, so disable this behavior.
        "--abort-on-internal-error", "0"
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

    log = await manager.server_open_log(server.server_id)
    mark = await log.mark()

    abort_injection = "strong_consistency_state_machine_abort_before_apply_in_memory"
    await manager.api.enable_injection(server.ip_addr, abort_injection, one_shot=True)

    # The single replica commits the entry right away, but its apply is aborted,
    # so the write is never acknowledged.
    write = cql.run_async("INSERT INTO ks.tbl (pk, c) VALUES (1, 10)")
    await log.wait_for(r"applier fiber stopped because of the error: "
                       r".*strong_consistency_state_machine_abort_before_apply_in_memory",
                       from_mark=mark)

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
    """A leader change discards uncommitted entries, but their bytes stay in the
    old leader's commitlog, which is append-only. Replay has to drop the
    superseded copies, either by the supersede rule or by the group's persisted
    truncation records. Which one fires is decided below, where the copies are
    counted.

    Drive the path: isolate the leader so its writes cannot commit, let a new
    leader take over and reuse those indexes, bring the old leader back so it
    truncates, then crash it so replay has to sort out two copies of the same
    indexes."""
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

        # Bring the old leader back. Its log conflicts with the new leader's, so
        # it truncates, and records what it discarded.
        old_log = await manager.server_open_log(old_leader.server_id)
        old_mark = await old_log.mark()
        await manager.server_start(old_leader.server_id)
        await manager.servers_see_each_other(servers)
        await old_log.wait_for(rf"truncate_log: group_id={group_id}", from_mark=old_mark, timeout=180)
        logger.info("old leader truncated its conflicting tail")

        # Crash the old leader, so its commitlog holds both copies of those indexes
        # and replay has to tell them apart.
        await manager.server_stop(old_leader.server_id, convict=False)
        replay_mark = await old_log.mark()
        await manager.server_start(old_leader.server_id)
        await manager.servers_see_each_other(servers)

        # Replay must have dropped the superseded copies. Two mechanisms can drop
        # them, and which mechanism fires depends on whether the truncation records
        # had been persisted: they reach the row only when a record is released, and
        # with a dataset this small no release happens between the truncation and
        # the crash. So the supersede rule drops the copies here: a later write at an
        # index replaces anything buffered at or above it. The records cover indexes
        # that were truncated and never written again.
        await old_log.wait_for(r"dropped_truncated=[1-9]|superseded=[1-9]",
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
    references, so the segments holding those batches can be reclaimed. The tablet
    cleanup then erases the group's row and writes the tablet's commitlog cleanup
    record, at the position of the newest entry in the shard's commitlog.

    The node is killed and replays those batches. It must skip them:

    - The tablet stays away: the shard does not host the group. Replay checks that
      before it reads the row, and the test waits for its message. A crash while
      the row is still there is
      test_replay_after_a_crash_before_the_cleanup_erased_the_row.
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
async def test_replay_after_a_crash_before_the_cleanup_erased_the_row(manager: ScyllaClusterManager):
    """A migration stops the leaving replica from hosting the group when the cleanup
    stage is published, and the teardown then drops its segment references. The
    tablet cleanup erases the group's row, and writes the tablet's commitlog cleanup
    record, only after that teardown. So a crash in between leaves the row behind,
    no cleanup record, and segments that can be reclaimed.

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

        # Crash the leaving replica as the tablet cleanup starts, before it erases the row.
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
        # The row is still there and no cleanup record was written, so only the hosting
        # rule keeps replay off the group.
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
async def test_crash_after_recycling_a_segment(manager: ScyllaClusterManager):
    """A recycled segment keeps its old contents past the point the new writer
    reached, and those sectors carry valid checksums and the previous segment's id.
    Replay reports the old contents as a segment_truncation: the point where writing
    stopped, with no data lost.

    Reported as damage, the old contents refuse the boot of every node that hosts a
    strongly consistent group and has been up long enough to recycle a segment. A
    short test never recycles, so the test sets a small commitlog_total_space_in_mb
    and asserts that recycling happened."""
    config = {
        # Small segments and a small budget, so the commitlog reclaims and recycles
        # rather than keeping every segment it ever wrote.
        'commitlog_segment_size_in_mb': 1,
        'commitlog_total_space_in_mb': 5,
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


# Raft entries that together span several 1 MB segments: each a command just under the
# 100 KB raft command limit, so that a segment holds about five of them.  A burst of
# concurrent writes sometimes makes the leader hand the persistence one append larger
# than a commitlog entry may be (half a segment), which store_log_entries() writes as
# several batches; whether it does depends on timing, and the raft_commitlog trace says.
# A single entry never spans segments: the boot check makes a commitlog entry large
# enough for one command, and the commitlog never fragments a raft batch.
SPANNING_PAYLOAD = 80 * 1024
SPANNING_WRITES = 24
SPANNING_CONFIG = {
    'commitlog_segment_size_in_mb': 1,
}
# One shard, so that every segment in the commitlog directory is the group's shard's.
SPANNING_CMDLINE = [
    '--smp', '1',
    '--logger-log-level', 'raft_commitlog=trace',
    '--logger-log-level', 'raft_groups_storage=debug',
]
SC_UNAPPLIED_ENTRIES = 'scylla_strong_consistency_raft_unapplied_entries'


def segment_ids(workdir: str) -> set[int]:
    return {get_commitlog_segment_id(path) for path in commitlog_segments(workdir)}


async def spanning_burst_segments(log, mark: int) -> set[int]:
    """The segments the burst's raft batches were written to, from the raft_commitlog trace.

    Read from the log rather than from the directory: a segment of the burst may be
    gone again before the test lists the directory, and a new segment may hold
    nothing of it.  Only batches of at least one burst entry count; the group's
    other entries are a few hundred bytes.
    """
    lines = await log.grep(r"wrote raft batch: .*, size=(\d+), rp=\{\d+, (\d+), \d+\}", from_mark=mark)
    return {int(match.group(2)) for _, match in lines if int(match.group(1)) >= SPANNING_PAYLOAD}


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

    The group's records hold a reference to each segment until the entries in it
    are applied. A graceful stop flushes every memtable and lets the commitlog
    delete each segment no reference holds; the group's records then let go of
    their segments without releasing them (raft_commitlog's destructor detaches
    the references), so the segments stay on disk for the replay. The crash tests
    above never take this path: a crash deletes nothing.

    The entries span several segments, so that a reference which held only the
    first or only the last of them would lose the rest. With a single replica the
    restarted node has nothing but its own commitlog to recover them from.

    What SCYLLADB-3748 asked for, without the oversized entry that the commitlog
    would write in fragments: no raft entry is ever fragmented.
    """
    config = SPANNING_CONFIG | {
        # No flush of its own: only the test's flush below decides what is deleted.
        'commitlog_total_space_in_mb': 10000,
    }
    cmdline = SPANNING_CMDLINE + [
        # The aborted apply stops the group's applier fiber, which a strongly
        # consistent group reports through on_internal_error.
        '--abort-on-internal-error', '0',
    ]
    server = await manager.server_add(config=config, cmdline=cmdline)
    cql, _ = await manager.get_ready_cql([server])
    workdir = await manager.server_get_workdir(server.server_id)
    log = await manager.server_open_log(server.server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 1} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int, padding blob)")
        # Start a fresh segment, so that the earlier entries of the group (its
        # configuration) keep no segment of the burst alive.
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES (-1, -1)")
        await manager.api.flush_all_keyspaces(server.ip_addr)

        # Hold the applier while the burst is committed, then make it fail before
        # the first entry reaches a memtable: every entry of the burst is committed
        # and none is applied.
        await manager.api.enable_injection(server.ip_addr, "strong_consistency_state_machine_wait_before_apply",
                                           one_shot=True)
        await manager.api.enable_injection(server.ip_addr,
                                           "strong_consistency_state_machine_abort_before_apply_in_memory",
                                           one_shot=True)
        mark = await log.mark()
        writes = write_spanning_burst(cql, ks)

        labels = {'ks': ks, 'cf': 'test'}
        async def all_committed():
            unapplied = (await manager.metrics.query(server.ip_addr)).get(SC_UNAPPLIED_ENTRIES, labels) or 0
            return True if unapplied >= SPANNING_WRITES else None
        await wait_for(all_committed, time.time() + 60)

        await manager.api.message_injection(server.ip_addr, "strong_consistency_state_machine_wait_before_apply")
        await log.wait_for(r"applier fiber stopped because of the error: "
                           r".*strong_consistency_state_machine_abort_before_apply_in_memory",
                           from_mark=mark, timeout=60)

        burst = await spanning_burst_segments(log, mark)
        logger.info(f"The burst went to segments {sorted(burst)}")
        assert len(burst) >= 2, f"the burst did not span segments: {sorted(burst)}"
        assert burst <= segment_ids(workdir), f"segments of the burst are already gone: {sorted(burst)}"
        split = await log.grep(r"store_log_entries: .* batches=", from_mark=mark)
        logger.info(f"{len(split)} appends were written as several batches")

        # Close the active segment and flush every memtable, then stop: the
        # commitlog deletes every segment no reference holds, at the flush and at
        # the stop.
        await manager.api.flush_all_keyspaces(server.ip_addr)
        await manager.server_stop_gracefully(server.server_id)
        await asyncio.gather(*writes, return_exceptions=True)

        left = segment_ids(workdir)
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
    is flushed, the commitlog deletes every one of those segments.

    The happy-path counterpart of the test above: references that keep a segment
    past the apply leak it, and a node under a steady stream of large writes runs
    out of commitlog space. The boost test
    test_segment_of_applied_entries_is_reclaimed checks the same for entries in a
    single segment.

    A group lets go of a segment in a flush round that names it, and the segment
    goes once the descriptor the release writes is flushed too. A one-second data
    lifetime and a 100 ms commitlog timer run such a round for every segment older
    than a second.

    Refs SCYLLADB-3748.
    """
    config = SPANNING_CONFIG | {
        'commitlog_max_data_lifetime_in_seconds': 1,
        'commitlog_sync_period_in_ms': 100,
    }
    server = await manager.server_add(config=config, cmdline=SPANNING_CMDLINE)
    cql, _ = await manager.get_ready_cql([server])
    workdir = await manager.server_get_workdir(server.server_id)
    log = await manager.server_open_log(server.server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', "
                                 "'replication_factor': 1} AND tablets = {'initial': 1} "
                                 "AND consistency = 'global'") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int, padding blob)")
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES (-1, -1)")
        await manager.api.flush_all_keyspaces(server.ip_addr)

        mark = await log.mark()
        await asyncio.gather(*write_spanning_burst(cql, ks))
        # A strongly consistent read runs a read barrier, which waits until every
        # committed entry is applied; an unapplied one would hold its segment.
        await cql.run_async(f"SELECT c FROM {ks}.test WHERE pk = 0")

        # Some of the burst's segments may be gone already: the one-second
        # lifetime runs flush rounds while the burst is still being written.
        burst = await spanning_burst_segments(log, mark)
        logger.info(f"The burst went to segments {sorted(burst)}")
        assert len(burst) >= 2, f"the burst did not span segments: {sorted(burst)}"

        await manager.api.flush_all_keyspaces(server.ip_addr)
        async def burst_reclaimed():
            held = burst & segment_ids(workdir)
            if held:
                logger.info(f"Segments of the burst still on disk: {sorted(held)}")
                return None
            return True
        await wait_for(burst_reclaimed, time.time() + 60, period=1)

        # Reclaiming the segments must not have lost the rows.
        await assert_spanning_rows(cql, ks)
