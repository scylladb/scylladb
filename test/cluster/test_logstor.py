#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import random
import time
from pathlib import Path
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.util import create_new_test_keyspace, new_test_keyspace
from cassandra import ConsistencyLevel, WriteFailure, WriteTimeout
from cassandra.query import SimpleStatement
from cassandra.protocol import ConfigurationException, ServerError
import pytest
import logging
from test.pylib.tablets import get_tablet_count, get_tablet_replica
from test.pylib.util import wait_for
from test.pylib.rest_client import ScyllaMetricsLine
from test.cluster.test_hints import await_sync_point, create_sync_point, get_hint_metrics
from test.pylib.log_browsing import ScyllaLogFile

logger = logging.getLogger(__name__)

segment_size = 128 * 1024

async def count_logstor_data_files(manager: ScyllaClusterManager, server_id: int, shard: int) -> int:
    workdir = await manager.server_get_workdir(server_id)
    return len(list((Path(workdir) / "logstor").glob(f"logstor-{shard}-Data-*.db")))

async def assert_no_dropped_records(server_log: ScyllaLogFile, from_mark: int):
    """Asserts that each recovery after `from_mark` logged its completion and dropped no record."""
    matches = await server_log.grep(r"Recovery complete: .*, (\d+) dropped records", from_mark=from_mark)
    assert matches and all(int(m.group(1)) == 0 for _, m in matches)

async def test_config_option_consistency(manager: ScyllaClusterManager):
    """
    Test that logstor storage engine requires the experimental 'logstor' feature to be enabled.
    Without the feature flag, users cannot create logstor tables.
    """
    cmdline = ['--logger-log-level', 'logstor=debug']
    # Logstor feature is NOT enabled
    cfg = {'experimental_features': []}
    await manager.servers_add(1, cmdline=cmdline, config=cfg)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "") as ks:
        # Should fail because logstor feature is not enabled
        with pytest.raises(ConfigurationException, match="The experimental feature 'logstor' must be enabled"):
            await cql.run_async(f"CREATE TABLE {ks}.t_logstor (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'")

async def test_parallel_writes(manager: ScyllaClusterManager):
    cmdline = ['--logger-log-level', 'logstor=debug']
    await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'")

        # write to different keys in parallel
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, {i+1})") for i in range(100)])

        # validate
        for i in range(100):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            assert rows[0].pk == i
            assert rows[0].v == i + 1

async def test_parallel_big_writes(manager: ScyllaClusterManager):
    """
    Perform multiple writes in parallel with large values and validate to test segment switching.
    """
    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        # Create a large value of approximately 100KB, close to segment size
        large_value = 'x' * (100 * 1024)
        num_writes = 8

        # Perform parallel writes with large values
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{i}-{large_value}')") for i in range(num_writes)])

        # Validate that all writes succeeded
        for i in range(num_writes):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            assert rows[0].pk == i
            assert rows[0].v == f"{i}-{large_value}"

@pytest.mark.requires_error_injection
async def test_write_failure_retires_active_segment(manager: ScyllaClusterManager):
    """
    A failed segment write breaks the segment's append semaphore, so the segment must be
    retired and the active segment switched. Otherwise every later write to that segment
    fails and writes are stuck until restart.

    This test:
    1. Writes and verifies a few keys, establishing an active segment
    2. Injects a failure into the segment write path and verifies the write fails
    3. Verifies the segment was retired
    4. Verifies that writes after the failure succeed, including to the failed key
    5. Restarts the server and verifies all data is recovered
    """
    inj = 'logstor_fail_segment_write'
    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    servers = await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    server_log = await manager.server_open_log(servers[0].server_id)

    async with new_test_keyspace(manager, "") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        expected_data = {}
        for pk in range(5):
            value = f"before_{pk}"
            expected_data[pk] = value
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, '{value}')")

        log_mark = await server_log.mark()

        # Fail the next segment write. The injection is not one-shot, so the write is
        # guaranteed to fail rather than racing with background segment writes, but it
        # is disabled again immediately to keep the failure window to a single write.
        await manager.api.enable_injection(servers[0].ip_addr, inj, one_shot=False)
        with pytest.raises((WriteFailure, WriteTimeout, ServerError)):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (100, 'failed')")
        await manager.api.disable_injection(servers[0].ip_addr, inj)

        await server_log.wait_for('retiring segment', from_mark=log_mark, timeout=60)

        # All writes after the failure must succeed. Without retiring the failed segment
        # they would keep failing on its broken append semaphore.
        for pk in list(range(5, 10)) + [100]:
            value = f"after_{pk}"
            expected_data[pk] = value
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, '{value}')")

        for pk, expected_v in expected_data.items():
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {pk}")
            assert len(rows) == 1, f"Key {pk} not found"
            assert rows[0].v == expected_v, f"Key {pk} has wrong value"

        # The retired segment has a hole at the failed write. Verify it doesn't break recovery.
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)

        for pk, expected_v in expected_data.items():
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {pk}")
            assert len(rows) == 1, f"Key {pk} not found after recovery"
            assert rows[0].v == expected_v, f"Key {pk} has wrong value after recovery"

@pytest.mark.requires_error_injection
@pytest.mark.parametrize("fail_separator_flush", [False, True], ids=["normal", "fail_separator_flush"])
async def test_recovery_basic(manager: ScyllaClusterManager, fail_separator_flush: bool):
    """
    Test that logstor data persists across server restarts.

    This test:
    1. Writes initial data to several keys with large values (~40KB each) to fill multiple segments
    2. Overwrites some keys with new large values
    3. Stops the server
    4. Starts the server again
    5. Verifies all data is correctly recovered
    6. Performs additional writes and reads to verify system continues functioning

    With fail_separator_flush, each attempt of a separator flush fails, so the records stay in
    their mixed segments while the flush tries again, and recovery must separate them. A graceful
    stop flushes the tables first and waits for a failing flush, as for a memtable flush, so this
    variant kills the server.
    """
    cmdline = ['--logger-log-level', 'logstor=trace']
    servers = await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    if fail_separator_flush:
        await manager.api.enable_injection(servers[0].ip_addr, "fail_flush_separator_buffer", one_shot=False)

    async with new_test_keyspace(manager, "") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        # Create large values (~40KB each) to fill multiple segments
        value_size = 40 * 1024

        initial_data = {}
        for pk in [1, 2, 3, 4, 5]:
            value = f"initial_{pk}_" + ('x' * (value_size - 20))
            initial_data[pk] = value
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, '{value}')")

        # overwrite some keys with new large values
        overwrites = {}
        for pk in [2, 4]:
            value = f"updated_{pk}_" + ('y' * (value_size - 20))
            overwrites[pk] = value
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, '{value}')")

        # Expected final state combines initial data with overwrites
        expected_data = {**initial_data, **overwrites}

        # Verify data before restart
        for pk, expected_v in expected_data.items():
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {pk}")
            assert len(rows) == 1
            assert rows[0].pk == pk
            assert rows[0].v == expected_v

        # restart the server
        if fail_separator_flush:
            await manager.server_stop(servers[0].server_id, convict=False)
        else:
            await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)

        # verify data after restart
        for pk, expected_v in expected_data.items():
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {pk}")
            assert len(rows) == 1, f"Key {pk} not found after recovery"
            assert rows[0].pk == pk, f"Key {pk} has wrong pk value"
            assert rows[0].v == expected_v, f"Key {pk} has wrong value: length expected {len(expected_v)}, got {len(rows[0].v)}"

        # perform additional writes after recovery
        new_writes = {}
        for pk in [6, 7, 8]:
            value = f"post_recovery_{pk}_" + ('z' * (value_size - 30))
            new_writes[pk] = value
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, '{value}')")

        # also overwrite one of the recovered keys
        pk = 1
        value = f"post_recovery_overwrite_{pk}_" + ('w' * (value_size - 40))
        new_writes[pk] = value
        await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, '{value}')")

        # Update expected data with new writes
        expected_data.update(new_writes)

        # Verify all data including new writes
        for pk, expected_v in expected_data.items():
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {pk}")
            assert len(rows) == 1, f"Key {pk} not found after additional writes"
            assert rows[0].pk == pk, f"Key {pk} has wrong pk value"
            assert rows[0].v == expected_v, f"Key {pk} has wrong value after additional writes"

async def test_recovery_with_segment_reuse(manager: ScyllaClusterManager):
    """
    Test recovery after segments have been compacted and reused.

    This test:
    1. Writes to 10 keys multiple times with overwrites
    2. Fills the disk approximately twice to trigger compaction and segment reuse
    3. Tracks the last written value for each key
    4. Stops and restarts the server
    5. Verifies all last values are correctly recovered
    """
    disk_size_mb = 4
    file_size_mb = 1
    value_size = 3800
    num_keys = 10

    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    cfg = {
        'logstor_disk_size_in_mb': disk_size_mb,
        'logstor_file_size_in_mb': file_size_mb,
    }
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        # Track the last value written to each key
        last_values = {}

        # Calculate how many writes needed to fill disk twice
        disk_size_bytes = disk_size_mb * 1024 * 1024
        writes_to_fill_disk = disk_size_bytes // (value_size + 100)
        total_writes = 2 * writes_to_fill_disk

        # Write with overwrites to fill disk twice
        for i in range(total_writes):
            pk = i % num_keys  # Rotate through the 10 keys
            value = f"value_{i}_" + ('x' * (value_size - 20))
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, '{value}')")
            last_values[pk] = value

        # Verify data before restart
        for pk, expected_v in last_values.items():
            rows = await cql.run_async(f"SELECT v FROM {ks}.test WHERE pk = {pk}")
            assert len(rows) == 1
            assert rows[0].v == expected_v

        # Verify compaction ran
        metrics = await manager.metrics.query(servers[0].ip_addr)
        segments_in = metrics.get("scylla_logstor_sm_compaction_segments_in") or 0
        segments_out = metrics.get("scylla_logstor_sm_compaction_segments_out") or 0
        segments_compacted = segments_in - segments_out
        logger.info(f"Segments compacted: {segments_compacted}")
        assert segments_compacted > 0, "Compaction should have run when filling disk twice"

        # restart the server
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)

        # Verify all data after restart
        for pk, expected_v in last_values.items():
            rows = await cql.run_async(f"SELECT v FROM {ks}.test WHERE pk = {pk}")
            assert len(rows) == 1, f"Key {pk} not found after recovery"
            assert rows[0].v == expected_v, f"Key {pk} value mismatch after recovery"

async def test_recovery_after_schema_change(manager: ScyllaClusterManager):
    """
    Test that records written before an ALTER TABLE stay readable after a restart.

    Writes under two schema versions, each into segments of its own, restarts, and reads
    everything back. Then alters the table once more and compacts, so that compaction rewrites
    the records of both versions, and reads everything back again.
    """
    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    servers = await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH tablets={'initial':1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'")

        num_keys = 50
        for i in range(num_keys):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, {i * 10})")
        # The flush puts the rows of each schema version into a segment of their own, so that the
        # compaction below merges segments of both versions.
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")

        await cql.run_async(f"ALTER TABLE {ks}.test ADD v2 int")

        # Rows written under the second schema version, some of them overwriting rows of the first.
        with_v2 = set(range(10)) | set(range(num_keys, num_keys + 20))
        for i in sorted(with_v2):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v, v2) VALUES ({i}, {i * 10}, {i * 100})")
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")
        all_keys = range(num_keys + 20)

        def check_row(row, with_v3, read):
            assert row.v == row.pk * 10, f"Key {row.pk} has wrong v {row.v} in {read}"
            expected_v2 = row.pk * 100 if row.pk in with_v2 else None
            assert row.v2 == expected_v2, f"Key {row.pk} has wrong v2 {row.v2} in {read}, expected {expected_v2}"
            if with_v3:
                assert row.v3 is None, f"Key {row.pk} has v3 {row.v3} in {read}, which no write set"

        async def check_rows(cql, with_v3=False):
            columns = "pk, v, v2, v3" if with_v3 else "pk, v, v2"
            for i in all_keys:
                rows = await cql.run_async(f"SELECT {columns} FROM {ks}.test WHERE pk = {i} BYPASS CACHE")
                assert len(rows) == 1, f"Key {i} not found"
                check_row(rows[0], with_v3, "point read")
            rows = await cql.run_async(f"SELECT {columns} FROM {ks}.test BYPASS CACHE")
            assert len(rows) == len(all_keys), f"Range read returned {len(rows)} rows, expected {len(all_keys)}"
            for row in rows:
                check_row(row, with_v3, "range read")

        async def get_segments_compacted() -> int:
            metrics = await manager.metrics.query(servers[0].ip_addr)
            return int(metrics.get("scylla_logstor_sm_compaction_segments_in") or 0)

        await check_rows(cql)

        server_log = await manager.server_open_log(servers[0].server_id)
        log_mark = await server_log.mark()
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)

        # Records of both versions are live, so recovery keeps the mappings of both.
        assert await server_log.grep("Recovery: kept 2 of 2 column mappings", from_mark=log_mark)
        await check_rows(cql)

        # A third version, which no record on disk was written under: the records of both
        # versions are converted to it.
        await cql.run_async(f"ALTER TABLE {ks}.test ADD v3 int")
        await check_rows(cql, with_v3=True)

        # The table has two segments, one per version, and their live records together fill only a
        # small part of a segment. Compacting the two into one segment frees a segment, so a
        # compaction rewrites the records of both versions. A compaction request returns before
        # the compaction runs, so request one until some segments are compacted.
        async def compacted() -> bool:
            if await get_segments_compacted() > 0:
                return True
            await manager.api.logstor_compaction(servers[0].ip_addr)
        await wait_for(compacted, time.time() + 60)
        await check_rows(cql, with_v3=True)

async def test_grow_logstor_disk_size(manager: ScyllaClusterManager):
    """
    Test that increasing the configured logstor disk size works correctly.

    This test starts a node with a smaller logstor disk size, verifies the
    initial file count, restarts the node with a larger configured size, and
    checks that new files are created and the number of free segments grows.
    """
    old_disk_size_mb = 4
    new_disk_size_mb = 8
    file_size_mb = 1

    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    cfg = {
        'logstor_disk_size_in_mb': old_disk_size_mb,
        'logstor_file_size_in_mb': file_size_mb,
        'logstor_format_on_startup': True,
    }
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH tablets={'initial':1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        files_before_restart = await count_logstor_data_files(manager, servers[0].server_id, 0)
        assert files_before_restart == old_disk_size_mb // file_size_mb

        metrics = await manager.metrics.query(servers[0].ip_addr)
        old_free_segments = metrics.get("scylla_logstor_sm_free_segments") or 0

        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_update_config(servers[0].server_id, 'logstor_disk_size_in_mb', new_disk_size_mb)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)

        files_after_growth = await count_logstor_data_files(manager, servers[0].server_id, 0)
        assert files_after_growth == new_disk_size_mb // file_size_mb

        metrics = await manager.metrics.query(servers[0].ip_addr)
        new_free_segments = metrics.get("scylla_logstor_sm_free_segments") or 0

        assert new_free_segments >= old_free_segments + ((new_disk_size_mb - old_disk_size_mb) * 1024 * 1024) // segment_size, \
            "Free segments should increase after growing disk size"

async def test_shrink_logstor_disk_size_no_data(manager: ScyllaClusterManager):
    """
    Test that shrinking the configured logstor disk size works correctly when
    there is no live data to preserve the extra capacity.

    This test starts a node with a larger logstor disk size, verifies the
    initial file count, restarts the node with a smaller configured size, and
    checks that the extra file is removed and the free segment count stays
    within the new capacity.
    """
    old_disk_size_mb = 8
    new_disk_size_mb = 4
    file_size_mb = 1

    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    cfg = {
        'logstor_disk_size_in_mb': old_disk_size_mb,
        'logstor_file_size_in_mb': file_size_mb,
        'logstor_format_on_startup': True,
    }
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH tablets={'initial':1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        files_before_restart = await count_logstor_data_files(manager, servers[0].server_id, 0)
        assert files_before_restart == old_disk_size_mb // file_size_mb

        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_update_config(servers[0].server_id, 'logstor_disk_size_in_mb', new_disk_size_mb)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)

        files_after_restart = await count_logstor_data_files(manager, servers[0].server_id, 0)
        assert files_after_restart == new_disk_size_mb // file_size_mb

        metrics = await manager.metrics.query(servers[0].ip_addr)
        free_segments = metrics.get("scylla_logstor_sm_free_segments") or 0
        assert free_segments <= new_disk_size_mb * 1024 * 1024 // segment_size, "Free segments should not exceed total segments after shrinking disk size"


async def test_shrink_logstor_disk_size_dead_data(manager: ScyllaClusterManager):
    """
    Test that shrinking the configured logstor disk size can remove a file when
    all data in that file is dead.

    This test starts with two files, writes enough segment-sized data to use
    both files, drops the table so all data becomes dead, restarts with a
    smaller configured disk size, and checks that the extra file disappears and
    the remaining segment accounting matches the new capacity.
    """
    old_disk_size_mb = 8
    new_disk_size_mb = 4
    file_size_mb = 4
    segments_per_file = (file_size_mb * 1024 * 1024) // segment_size

    cmdline = ['--logger-log-level', 'logstor=trace', '--smp=1']
    cfg = {
        'logstor_disk_size_in_mb': old_disk_size_mb,
        'logstor_file_size_in_mb': file_size_mb,
        'logstor_format_on_startup': True,
    }
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH tablets={'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        files_before = await count_logstor_data_files(manager, servers[0].server_id, 0)
        assert files_before == old_disk_size_mb // file_size_mb

        # Fill segments in both files by writing segments_per_file+1 segment-sized values to unique keys.
        # Since there are only two files, this ensure each file has at least one segment with data.
        value_size = 120 * 1024  # ~120 KB fills approximately one 128 KB segment
        value = 'x' * value_size
        for i in range(segments_per_file + 1):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{value}')")

        # Drop the table to mark all data as dead
        await cql.run_async(f"DROP TABLE {ks}.test")

        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_update_config(servers[0].server_id, 'logstor_disk_size_in_mb', new_disk_size_mb)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)

        files_after_shrink = await count_logstor_data_files(manager, servers[0].server_id, 0)
        assert files_after_shrink == new_disk_size_mb // file_size_mb, \
            f"Expected {new_disk_size_mb // file_size_mb} file(s) after shrink with dead data, got {files_after_shrink}"

        metrics = await manager.metrics.query(servers[0].ip_addr)
        free_segments = metrics.get("scylla_logstor_sm_free_segments") or 0
        segments_in_use = metrics.get("scylla_logstor_sm_segments_in_use") or 0
        configured_segments = new_disk_size_mb * 1024 * 1024 // segment_size
        # The segment manager allocates one empty active segment on startup, so
        # after recovery with no live data all configured segments should be
        # accounted for by free segments plus that active segment.
        assert free_segments + segments_in_use == configured_segments, \
            f"Expected all configured segments to be accounted for after shrink with dead data, got free={free_segments}, in_use={segments_in_use}"
        assert segments_in_use <= 1, \
            f"Expected at most one active segment after shrink with dead data, got {segments_in_use}"


async def test_shrink_logstor_disk_size_live_data(manager: ScyllaClusterManager):
    """
    Test that shrinking the configured logstor disk size preserves files that
    still contain live data.

    This test starts with two files, writes enough unique segment-sized values
    to place live data in the second file, restarts with a smaller configured
    disk size, and checks that the file is kept and the data remains readable.
    """
    old_disk_size_mb = 8
    new_disk_size_mb = 4
    file_size_mb = 4
    segments_per_file = (file_size_mb * 1024 * 1024) // segment_size

    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    cfg = {
        'logstor_disk_size_in_mb': old_disk_size_mb,
        'logstor_file_size_in_mb': file_size_mb,
        'logstor_format_on_startup': True,
    }
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH tablets={'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        files_before = await count_logstor_data_files(manager, servers[0].server_id, 0)
        assert files_before == old_disk_size_mb // file_size_mb

        # Fill segments in both files by writing segments_per_file+1 segment-sized values to unique keys.
        # Since there are only two files, this ensure each file has at least one segment with live data.
        num_keys = segments_per_file + 1
        value_size = 120 * 1024  # ~120 KB fills approximately one 128 KB segment
        value = 'x' * value_size
        for i in range(num_keys):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{value}')")

        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_update_config(servers[0].server_id, 'logstor_disk_size_in_mb', new_disk_size_mb)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)

        # The second file must not be removed because it contains live data
        files_after_shrink = await count_logstor_data_files(manager, servers[0].server_id, 0)
        assert files_after_shrink == old_disk_size_mb // file_size_mb, \
            f"Expected {old_disk_size_mb // file_size_mb} files (live data prevents removal of second file), got {files_after_shrink}"

        # Verify all data is still accessible
        for i in range(num_keys):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            assert len(rows) == 1, f"Key {i} not found after attempted shrink with live data"
            assert rows[0].v == value, f"Wrong value for key {i} after attempted shrink with live data"


async def test_space_accounting_metrics(manager: ScyllaClusterManager):
    """
    Verify the space accounting metrics scylla_logstor_sm_live_record_bytes and
    scylla_logstor_sm_live_record_count are correct after writes, overwrites,
    restarts, and table drops.
    """
    disk_size_mb = 4
    file_size_mb = 1
    key_count = 100
    value_size = 2000
    max_value_overhead = 500

    cmdline = ['--logger-log-level', 'logstor=trace', '--smp=1']
    cfg = {
        'logstor_disk_size_in_mb': disk_size_mb,
        'logstor_file_size_in_mb': file_size_mb,
    }
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    server = servers[0]
    cql = manager.get_cql()

    async def get_live_record_metrics() -> tuple[int, int]:
        metrics = await manager.metrics.query(server.ip_addr)
        live_record_bytes = metrics.get("scylla_logstor_sm_live_record_bytes")
        live_record_count = metrics.get("scylla_logstor_sm_live_record_count")
        assert live_record_bytes is not None
        assert live_record_count is not None
        return int(live_record_bytes), int(live_record_count)

    def make_value(tag: str) -> str:
        return tag + ('x' * (value_size - len(tag)))

    async with new_test_keyspace(manager, "WITH tablets={'initial':1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        insert = cql.prepare(f"INSERT INTO {ks}.test (pk, v) VALUES (?, ?)")

        initial_value = make_value("initial_")
        await asyncio.gather(*[cql.run_async(insert, [pk, initial_value]) for pk in range(key_count)])

        await manager.api.keyspace_flush(server.ip_addr, ks, "test")

        baseline_live_record_bytes, baseline_live_record_count = await get_live_record_metrics()
        logger.info(f"baseline live_record_bytes={baseline_live_record_bytes}, baseline_live_record_count={baseline_live_record_count}, avg overhead per record={(baseline_live_record_bytes / baseline_live_record_count) - value_size}")

        assert baseline_live_record_count == key_count, (
            f"expected live_record_count to be {key_count}, got {baseline_live_record_count}"
        )

        assert baseline_live_record_bytes >= key_count * value_size, (
            f"expected live_record_bytes to be at least {key_count * value_size}, "
            f"got {baseline_live_record_bytes}"
        )
        # live_record_bytes tracks full durable record bytes, so allow room for
        # mutation and log record metadata on top of the raw value payload.
        assert baseline_live_record_bytes <= key_count * (value_size + max_value_overhead), (
            f"expected live_record_bytes to be at most {key_count * (value_size + max_value_overhead)}, "
            f"got {baseline_live_record_bytes}"
        )

        # overwrite few keys and verify that the live_record_bytes and live_record_count remain unchanged
        for i in range(10):
            overwrite_value = make_value(f"overwrite_{i}_")
            await asyncio.gather(*[cql.run_async(insert, [pk, overwrite_value]) for pk in range(key_count)])

        live_record_bytes_after_overwrites, live_record_count_after_overwrites = await get_live_record_metrics()
        assert live_record_bytes_after_overwrites == baseline_live_record_bytes, (
            f"expected live_record_bytes to remain {baseline_live_record_bytes} after overwrites, "
            f"got {live_record_bytes_after_overwrites}"
        )
        assert live_record_count_after_overwrites == baseline_live_record_count, (
            f"expected live_record_count to remain {baseline_live_record_count} after overwrites, "
            f"got {live_record_count_after_overwrites}"
        )

        # restart the server and verify that after recovery the live_record_bytes and live_record_count are correct
        await manager.server_stop_gracefully(server.server_id)
        await manager.server_start(server.server_id)
        cql, _ = await manager.get_ready_cql(servers)

        final_live_record_bytes_after_restart, final_live_record_count_after_restart = await get_live_record_metrics()
        logger.info(f"final_live_record_bytes_after_restart={final_live_record_bytes_after_restart}, final_live_record_count_after_restart={final_live_record_count_after_restart}")

        assert final_live_record_count_after_restart == key_count, (
            f"expected live_record_count to remain {key_count} after restart, "
            f"got {final_live_record_count_after_restart}"
        )

        assert final_live_record_bytes_after_restart == baseline_live_record_bytes, (
            f"expected live_record_bytes to remain {baseline_live_record_bytes} after restart, "
            f"got {final_live_record_bytes_after_restart}"
        )

        # drop the table and verify the space accounting metrics are cleared to 0
        await cql.run_async(f"DROP TABLE {ks}.test")

        final_live_record_bytes_after_drop, final_live_record_count_after_drop = await get_live_record_metrics()
        assert final_live_record_bytes_after_drop == 0, (
            f"expected live_record_bytes to be 0 after table drop, "
            f"got {final_live_record_bytes_after_drop}"
        )
        assert final_live_record_count_after_drop == 0, (
            f"expected live_record_count to be 0 after table drop, "
            f"got {final_live_record_count_after_drop}"
        )

async def test_table_disk_space_metrics(manager: ScyllaClusterManager):
    """
    Verify the disk space statistics of a logstor table: its live and total disk space follow the
    segments it owns, its live record bytes follow the data it holds, and the load of the node covers
    the segments holding data, rather than every file logstor has allocated to hold them. Per-table
    metrics are enabled so that the statistics can be read for the table alone.
    """
    key_count = 10
    value_size = 60 * 1024

    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    cfg = {
        'enable_keyspace_column_family_metrics': True,
    }
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    server = servers[0]
    cql = manager.get_cql()

    async def get_table_space(ks: str) -> tuple[int, int, int]:
        """Returns live disk space, segments and live record bytes of ks.test.
        Note that total_disk_space cannot be read here, since the metric name is a prefix of
        total_disk_space_before_compression and the two would be summed together."""
        metrics = await manager.metrics.query(server.ip_addr)
        labels = {'ks': ks, 'cf': 'test'}
        return (int(metrics.get("scylla_column_family_live_disk_space", labels) or 0),
                int(metrics.get("scylla_column_family_logstor_segments", labels) or 0),
                int(metrics.get("scylla_column_family_logstor_live_record_bytes", labels) or 0))

    async def get_logstor_disk_usage() -> int:
        """The space of the files logstor has allocated, the free segments in them included"""
        metrics = await manager.metrics.query(server.ip_addr)
        return int(metrics.get("scylla_logstor_sm_disk_usage") or 0)

    async def get_logstor_bytes_in_use() -> int:
        """The space of the segments holding records, which is what logstor adds to the load"""
        metrics = await manager.metrics.query(server.ip_addr)
        return int(metrics.get("scylla_logstor_sm_segments_in_use") or 0) * segment_size

    async with new_test_keyspace(manager, "WITH tablets={'initial':1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        # Automatic compaction can free the segments that the overwrites kill before the test counts
        # them, so it is off. The test runs compaction through the API.
        await manager.api.disable_autocompaction(server.ip_addr, ks, "test")

        insert = cql.prepare(f"INSERT INTO {ks}.test (pk, v) VALUES (?, ?)")
        value = 'x' * value_size
        await asyncio.gather(*[cql.run_async(insert, [pk, value]) for pk in range(key_count)])

        # the space of a table is the segments its groups own, which the separator fills
        await manager.api.keyspace_flush(server.ip_addr, ks, "test")

        live_disk_space, segments, live_record_bytes = await get_table_space(ks)
        logger.info(f"after writes: live_disk_space={live_disk_space} segments={segments} live_record_bytes={live_record_bytes}")

        assert segments > 0, "expected the table to own segments after writing to it"
        assert live_disk_space == segments * segment_size, (
            f"expected live_disk_space to be {segments} segments, got {live_disk_space}"
        )
        # the same space is reported to nodetool, and logstor has no equivalent of sstables that were
        # compacted but not deleted yet, so the live and the total space of the table are the same
        live_from_api = await manager.api.get_table_disk_space_used(server.ip_addr, ks, 'test')
        total_from_api = await manager.api.get_table_disk_space_used(server.ip_addr, ks, 'test', total=True)
        assert live_from_api == live_disk_space, (
            f"expected the api to report live disk space {live_disk_space}, got {live_from_api}"
        )
        assert total_from_api == live_disk_space, (
            f"expected the api to report total disk space {live_disk_space}, got {total_from_api}"
        )
        assert live_record_bytes >= key_count * value_size, (
            f"expected live_record_bytes to be at least {key_count * value_size}, got {live_record_bytes}"
        )
        # the records are held by those segments, together with their headers and the room left over
        assert live_record_bytes < live_disk_space, (
            f"expected live_record_bytes {live_record_bytes} to be less than the space of the "
            f"segments holding them, {live_disk_space}"
        )

        # The load of the node covers the segments the data sits in, the ones of this table
        # included, and not the files logstor has allocated to hold the segments it has yet to
        # fill: space holding no data is nobody's load.
        disk_usage = await get_logstor_disk_usage()
        bytes_in_use = await get_logstor_bytes_in_use()
        load = await manager.api.get_load(server.ip_addr)
        logger.info(f"after writes: logstor disk_usage={disk_usage} bytes_in_use={bytes_in_use} load={load}")
        assert bytes_in_use >= live_disk_space, (
            f"expected the segments in use, {bytes_in_use} bytes, to cover the segments of the "
            f"table, {live_disk_space}"
        )
        assert disk_usage > bytes_in_use, (
            f"expected logstor to have allocated {disk_usage} bytes, more than the {bytes_in_use} "
            f"its segments in use hold, so that the two can be told apart below"
        )
        assert load >= bytes_in_use, (
            f"expected the load {load} to cover the segments in use, {bytes_in_use} bytes"
        )

        # overwriting every key leaves the same live data behind, in more segments
        for _ in range(3):
            await asyncio.gather(*[cql.run_async(insert, [pk, value]) for pk in range(key_count)])
        await manager.api.flush_all_keyspaces(server.ip_addr)

        _, segments_after_overwrites, live_record_bytes_after_overwrites = await get_table_space(ks)
        logger.info(f"after overwrites: segments={segments_after_overwrites} live_record_bytes={live_record_bytes_after_overwrites}")
        assert live_record_bytes_after_overwrites == live_record_bytes, (
            f"expected live_record_bytes to remain {live_record_bytes} after overwrites, "
            f"got {live_record_bytes_after_overwrites}"
        )
        assert segments_after_overwrites > segments, (
            f"expected the table to own more than {segments} segments after overwrites, "
            f"got {segments_after_overwrites}"
        )

        # compaction gives back the segments the overwrites killed, so the table ends up owning fewer
        # of them while the data it holds is unchanged
        async def compacted() -> bool:
            _, segments_now, _ = await get_table_space(ks)
            if segments_now < segments_after_overwrites:
                return True
            await manager.api.logstor_compaction(server.ip_addr)
        await wait_for(compacted, time.time() + 60)

        live_disk_space, segments, live_record_bytes_after_compaction = await get_table_space(ks)
        logger.info(f"after compaction: live_disk_space={live_disk_space} segments={segments} live_record_bytes={live_record_bytes_after_compaction}")
        assert live_record_bytes_after_compaction == live_record_bytes, (
            f"expected live_record_bytes to remain {live_record_bytes} after compaction, "
            f"got {live_record_bytes_after_compaction}"
        )
        assert live_disk_space == segments * segment_size

        # truncating gives back every segment of the table
        await cql.run_async(f"TRUNCATE {ks}.test")

        assert await get_table_space(ks) == (0, 0, 0), (
            f"expected no disk space for the table after truncating it, got {await get_table_space(ks)}"
        )

        # The segments the table gave back are free again, so the load of the node drops with them,
        # while the files logstor allocated to hold them are still there. A load that covered those
        # files instead would not have moved at all.
        assert await get_logstor_disk_usage() == disk_usage, (
            "expected logstor to keep the files it allocated after the table was truncated"
        )
        load_after_truncate = await manager.api.get_load(server.ip_addr)
        bytes_in_use_after_truncate = await get_logstor_bytes_in_use()
        logger.info(f"after truncate: bytes_in_use={bytes_in_use_after_truncate} load={load_after_truncate}")
        assert bytes_in_use_after_truncate < bytes_in_use, (
            f"expected the segments in use to fall below {bytes_in_use} bytes after the table was "
            f"truncated, got {bytes_in_use_after_truncate}"
        )
        assert load_after_truncate < load, (
            f"expected the load to fall below {load} after the table was truncated, "
            f"got {load_after_truncate}"
        )

async def test_compaction(manager: ScyllaClusterManager):
    """
    Test log compaction by creating dead data and verifying space reclamation.
    """
    cmdline = ['--logger-log-level', 'logstor=trace', '--smp=1']
    servers = await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH tablets={'initial':1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        # Automatic compaction is off, so that the compaction that the test runs takes the dead segments.
        await manager.api.disable_autocompaction(servers[0].ip_addr, ks, "test")

        # write few segments with unique keys, then few segments with overwrites.
        # write large values so each write fills a single segment.
        value_size = 120 * 1024
        value = 'x' * value_size

        # write few unique keys
        for i in range(10):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{value}')")

        # few writes to the same key to create dead data except the last one
        for _ in range(5):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (100, '{value}')")

        # flush all segments and put them into a single compaction group since
        # there is a single tablet.
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")

        # trigger compaction. should take the 4 segments with dead data and compact them
        await manager.api.logstor_compaction(servers[0].ip_addr)

        async def segments_compacted():
            metrics = await manager.metrics.query(servers[0].ip_addr)
            segments_in = metrics.get("scylla_logstor_sm_compaction_segments_in") or 0
            segments_out = metrics.get("scylla_logstor_sm_compaction_segments_out") or 0
            segments_compacted = segments_in - segments_out
            if segments_compacted == 4:
                return True
            await manager.api.logstor_compaction(servers[0].ip_addr)
        await wait_for(segments_compacted, time.time() + 60)

async def test_automatic_compaction_skips_a_table_with_autocompaction_disabled(manager: ScyllaClusterManager):
    """
    After disable_autocompaction on a logstor table, automatic compaction does not take the
    segments of the table, and a compaction through the logstor compaction API still does.

    A second table with automatic compaction on shows that automatic compaction ran. Its dead
    segments are fewer than the dead segments of the first table, so a ranking that ignores the
    setting takes the first table before the second.
    """
    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    cfg = {
        'logstor_disk_size_in_mb': 8,
        'logstor_file_size_in_mb': 1,
        'enable_keyspace_column_family_metrics': True,
    }
    server = await manager.server_add(cmdline=cmdline, config=cfg)
    cql = manager.get_cql()

    async def segments_in() -> float:
        metrics = await manager.metrics.query(server.ip_addr)
        return metrics.get("scylla_logstor_sm_compaction_segments_in") or 0

    async with new_test_keyspace(manager, "WITH tablets={'initial':1}") as ks:
        async def table_segments(table: str) -> int:
            metrics = await manager.metrics.query(server.ip_addr)
            return int(metrics.get("scylla_column_family_logstor_segments", {'ks': ks, 'cf': table}) or 0)

        async def overwrite(table: str, keys: int):
            # A segment holds 31 or 32 records, and each key is written twice, so the segments of
            # the first values hold only dead records.
            stmt = cql.prepare(f"INSERT INTO {ks}.{table} (pk, v) VALUES (?, ?)")
            for value in ['a' * 3800, 'b' * 3800]:
                for i in range(keys):
                    await cql.run_async(stmt, [i, value])

        for table in ["skipped", "control"]:
            await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        await manager.api.disable_autocompaction(server.ip_addr, ks, "skipped")

        # About 10 dead segments, more than the batch cap of this disk.
        await overwrite("skipped", 320)
        await manager.api.flush_all_keyspaces(server.ip_addr)
        skipped_segments = await table_segments("skipped")
        assert await segments_in() == 0, "automatic compaction took segments of a table with automatic compaction disabled"

        # About 3 dead segments. A batch of dead segments copies nothing, and the ranking prefers
        # the batch that reclaims more segments, so a job on this table shows that the driver
        # ranked the groups while the table with automatic compaction off had the better batch.
        await overwrite("control", 96)
        async def automatic_compaction_ran():
            if await segments_in() > 0:
                return True
        await wait_for(automatic_compaction_ran, time.time() + 60)
        assert await table_segments("skipped") == skipped_segments, "automatic compaction took segments of a table with automatic compaction disabled"

        await manager.api.logstor_compaction(server.ip_addr)
        async def compacted():
            if await table_segments("skipped") < skipped_segments:
                return True
        await wait_for(compacted, time.time() + 60)

@pytest.mark.parametrize("enable_later", [False, True])
async def test_automatic_compaction_follows_the_utilization_threshold(manager: ScyllaClusterManager, enable_later: bool):
    """
    Automatic compaction compacts a segment only when at most logstor_compaction_utilization_threshold
    of the segment is live. The test makes segments on both sides of the threshold in one table,
    while the free level of a small disk is above the anchor. Compaction takes the segments under
    the threshold without a request, and it leaves the segments over the threshold, although a
    compaction of any batch with a net gain takes them.

    With `enable_later`, automatic compaction of the table is off while the test makes the segments
    over the threshold. Turning it on again must not compact them.
    """
    threshold = 0.5
    # The fewest candidates that a group must have for a job above the anchor,
    # min_segments_per_compaction.
    min_batch = 8
    # A segment holds 31 or 32 records, so each set of keys fills about 10 segments of the 80 of the
    # disk. The writes leave the compaction reserve and the separator reserve free, and the free level
    # that the writes can use stays above the anchor.
    keys_per_set = 320
    value_size = 3800

    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    cfg = {
        'logstor_disk_size_in_mb': 10,
        'logstor_file_size_in_mb': 1,
        'logstor_compaction_utilization_threshold': threshold,
        # A minimum at the threshold keeps the threshold constant above the anchor. The default
        # curve falls to its minimum one segment above the anchor, which is not the threshold that
        # this test is about.
        'logstor_compaction_min_utilization_threshold': threshold,
    }
    server = await manager.server_add(cmdline=cmdline, config=cfg)
    cql = manager.get_cql()

    async def get(name: str) -> float:
        metrics = await manager.metrics.query(server.ip_addr)
        value = metrics.get(f"scylla_logstor_sm_{name}")
        assert value is not None, f"{name} is not exported"
        return float(value)

    async def segments_at_most(utilization: float) -> float:
        # The segment_utilization histogram is cumulative, so the bucket with the upper bound
        # `utilization` counts the segments with at most that utilization.
        metrics = await manager.metrics.query(server.ip_addr)
        for line in metrics.lines_by_prefix("scylla_logstor_sm_segment_utilization_bucket"):
            bucket = ScyllaMetricsLine.from_string(line)
            if bucket is not None and float(bucket.labels["le"]) == pytest.approx(utilization):
                return bucket.value
        assert False, f"segment_utilization has no bucket with the upper bound {utilization}"

    async with new_test_keyspace(manager, "WITH tablets={'initial':1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        if enable_later:
            await manager.api.disable_autocompaction(server.ip_addr, ks, "test")
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, v) VALUES (?, ?)")

        async def write(keys, value_char: str):
            value = value_char * value_size
            for pk in keys:
                await cql.run_async(stmt, [pk, value])

        # Set A fills its own segments, and then set B fills its own.
        set_a = range(keys_per_set)
        set_b = range(keys_per_set, 2 * keys_per_set)
        await write(set_a, 'a')
        await write(set_b, 'a')

        # Overwrite a third of the records of each segment of A, which leaves A about 2/3 live, over
        # the threshold, and two thirds of the records of each segment of B, which leaves B about
        # 1/3 live, under the threshold.
        await write([pk for pk in set_a if pk % 3 == 0], 'b')
        if enable_later:
            # Automatic compaction ranks the group when it is on again, and finds nothing under
            # the threshold.
            await manager.api.enable_autocompaction(server.ip_addr, ks, "test")
            await asyncio.sleep(1)
            assert await get("compaction_segments_in") == 0, "turning automatic compaction on compacted segments over the threshold"
        await write([pk for pk in set_b if pk % 3 != 0], 'b')

        # Compaction takes B on its own. A group keeps fewer candidates than the minimum batch.
        async def compacted_under_threshold():
            under = await segments_at_most(threshold)
            if await get("compaction_segments_in") > 0 and under < min_batch:
                return True
        await wait_for(compacted_under_threshold, time.time() + 60)
        assert await get("compaction_utilization_threshold") == pytest.approx(threshold)

        # The end of each job makes the driver rank the group again at once, so the driver has
        # ranked A after the last job. 8 segments of A hold less than 7 segments of live data, so a
        # compaction that ignores the threshold takes them.
        await asyncio.sleep(1)
        # The bucket bound 13/16 is between the segments of A, which are about 2/3 live, and a full
        # segment, which is more than 7/8 live.
        a_max_utilization = 13 / 16
        over = await segments_at_most(a_max_utilization) - await segments_at_most(threshold)
        assert over >= min_batch, "compaction took segments over the threshold"

        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
        assert len(rows) == 2 * keys_per_set
        for row in rows:
            in_a = row.pk < keys_per_set
            overwritten = (row.pk % 3 == 0) if in_a else (row.pk % 3 != 0)
            assert row.v == ('b' if overwritten else 'a') * value_size

async def test_drop_table(manager: ScyllaClusterManager):
    """
    Test that DROP TABLE works properly with logstor tables.
    """
    cmdline = ['--logger-log-level', 'logstor=trace']
    servers = await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH tablets={'initial': 4}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test1 (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        # create another table that will not be dropped to verify it's not affected
        await cql.run_async(f"CREATE TABLE {ks}.test2 (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        # write data to fill few segments
        value_size = 30 * 1024
        value = 'x' * value_size
        for i in range(20):
            await cql.run_async(f"INSERT INTO {ks}.test1 (pk, v) VALUES ({i}, '{value}')")
            await cql.run_async(f"INSERT INTO {ks}.test2 (pk, v) VALUES ({i}, '{value}')")

        await cql.run_async(f"DROP TABLE {ks}.test1")

        # verify test2 is not affected
        for i in range(20):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test2 WHERE pk = {i}")
            assert len(rows) == 1, f"Expected 1 row for key {i} in test2, but got {len(rows)}"
            assert rows[0].v == value, f"Expected value of size {value_size} for key {i} in test2, but got {len(rows[0].v)}"

        # recreate the table and verify that old data is not visible
        await cql.run_async(f"CREATE TABLE {ks}.test1 (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        for i in range(20):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test1 WHERE pk = {i}")
            assert len(rows) == 0, f"Expected no rows for key {i} after table drop, but got {len(rows)}"

        # write new data to the recreated table and verify
        await cql.run_async(f"INSERT INTO {ks}.test1 (pk, v) VALUES (1, 'new_value')")
        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test1 WHERE pk = 1")
        assert len(rows) == 1, f"Expected 1 row for key 1 after new insert, but got {len(rows)}"
        assert rows[0].v == 'new_value', f"Expected value 'new_value' for key 1 after new insert, but got {rows[0].v}"

        # verify test2 again
        for i in range(20):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test2 WHERE pk = {i}")
            assert len(rows) == 1, f"Expected 1 row for key {i} in test2 after all operations, but got {len(rows)}"
            assert rows[0].v == value, f"Expected value of size {value_size} for key {i} in test2 after all operations, but got {len(rows[0].v)}"

        # now test recovery after drop table.
        await cql.run_async(f"DROP TABLE {ks}.test1")

        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)

        # verify test2
        for i in range(20):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test2 WHERE pk = {i}")
            assert len(rows) == 1, f"Expected 1 row for key {i} in test2 after all operations, but got {len(rows)}"
            assert rows[0].v == value, f"Expected value of size {value_size} for key {i} in test2 after all operations, but got {len(rows[0].v)}"

async def test_create_table_with_the_id_of_a_dropped_table(manager: ScyllaClusterManager):
    """
    Test that a table that is created again with the id of a dropped table does not see the records
    of the dropped table, also after the restarts before and after the create. A restore of the
    schema creates a table with its old id in this way. One shard makes sure that the records of
    the dropped table are on the shard that recovers the new table.
    """
    cmdline = ['--logger-log-level', 'logstor=debug', '--smp', '1']
    servers = await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    async def restart():
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)
        return cql

    async with new_test_keyspace(manager, "WITH tablets={'initial': 4}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        for i in range(20):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, 'old_{i}')")
        rows = await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = 'test'")
        table_id = rows[0].id
        await cql.run_async(f"DROP TABLE {ks}.test")

        cql = await restart()
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH ID = {table_id} AND storage_engine = 'logstor'")
        await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (1, 'new_1')")

        cql = await restart()
        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
        assert sorted((row.pk, row.v) for row in rows) == [(1, 'new_1')]

@pytest.mark.requires_error_injection
@pytest.mark.parametrize("operation", ["drop", pytest.param("truncate", marks=pytest.mark.skip_bug(
    link="https://scylladb.atlassian.net/browse/SCYLLADB-5484",
    reason="logstor truncate is not implemented yet"))])
async def test_table_removal_during_logstor_compaction(manager: ScyllaClusterManager, operation: str):
    """
    Both DROP and TRUNCATE discard the segments of the table's compaction groups, which has to
    wait for an ongoing compaction of those groups, so that compaction cannot free a segment that
    is being discarded, nor add a segment to a group after it was drained.

    DROP runs the same truncate path and only then stops the table, so the two share this
    critical section, and DROP additionally tears down the already drained compaction groups.
    """
    cmdline = ['--logger-log-level', 'logstor=trace', '--logger-log-level', 'debug_error_injection=debug', '--smp=1']
    cfg = {
        'logstor_disk_size_in_mb': 8,
        'logstor_file_size_in_mb': 8,
    }
    server = await manager.server_add(cmdline=cmdline, config=cfg)
    cql = manager.get_cql()
    inj = 'logstor_compaction_wait_before_remove_segments'

    async with new_test_keyspace(manager, "WITH tablets={'initial':1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        # Automatic compaction is off, so that it does not take the dead segments before the
        # compaction that the test pauses.
        await manager.api.disable_autocompaction(server.ip_addr, ks, "test")

        value_size = 30 * 1024
        base_value = 'a' * value_size
        overwritten_value = 'b' * value_size

        for i in range(10):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{base_value}')")

        for _ in range(4):
            for i in range(5):
                await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{overwritten_value}')")

        await manager.api.keyspace_flush(server.ip_addr, ks, "test")

        server_log = await manager.server_open_log(server.server_id)
        await manager.api.enable_injection(server.ip_addr, inj, one_shot=True)
        log_mark = await server_log.mark()

        # pause a compaction right before it frees the last segments it compacted
        await manager.api.logstor_compaction(server.ip_addr)
        await server_log.wait_for(f'{inj}: waiting for message', from_mark=log_mark, timeout=60)

        # the operation has to wait for the paused compaction instead of racing with it.
        # both operations log "Truncating" since drop discards the data the same way.
        statement = "DROP TABLE" if operation == "drop" else "TRUNCATE TABLE"
        task = cql.run_async(f"{statement} {ks}.test")
        await server_log.wait_for(f"Truncating {ks}.test", from_mark=log_mark, timeout=60)
        # the operation has reached the point where it waits for an ongoing compaction, which is
        # the critical section under test. The paused compaction cannot get past the injection on
        # its own, so the operation stays blocked until the message below is sent.
        await asyncio.sleep(0.1)
        assert not task.done(), f"{operation} did not wait for the ongoing compaction"
        await manager.api.message_injection(server.ip_addr, inj)

        await task

        metrics = await manager.metrics.query(server.ip_addr)
        assert metrics.get("scylla_logstor_sm_live_record_bytes") == 0
        assert metrics.get("scylla_logstor_sm_live_record_count") == 0

        if operation == "truncate":
            rows = await cql.run_async(f"SELECT pk FROM {ks}.test")
            assert len(rows) == 0

async def test_trigger_separator_flush(manager: ScyllaClusterManager):
    """
    Write to 2 tablets, one slower than the other.
    The separator buffer of the slow tablet holds writes from many different segments until it becomes full.
    Separator flush should be triggered for the slow tablet before it's full in order to free the segments it holds.
    Otherwise, the faster tablet can get stuck.
    """
    disk_size_mb = 4
    file_size_mb = 1
    value_size = 50 * 1024

    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    cfg = {
        'logstor_disk_size_in_mb': disk_size_mb,
        'logstor_file_size_in_mb': file_size_mb,
    }
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH tablets={'initial':2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        # Calculate how many writes needed to fill disk twice
        disk_size_bytes = disk_size_mb * 1024 * 1024
        writes_to_fill_disk = disk_size_bytes // (value_size + 100)
        total_writes = 2 * writes_to_fill_disk

        # Write with overwrites to fill disk twice
        for i in range(total_writes):
            # write small values to multiple keys that will go to both tablets, in order to fill the slow tablet.
            for k in range(10):
                await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({k}, 'x')")

            # write large values to a single key in the fast tablet
            pk = 0
            value = f"value_{i}_" + ('x' * (value_size - 20))
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, '{value}')")

async def test_tablet_split_and_merge(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'table=debug',
        '--logger-log-level', 'load_balancer=debug',
        '--logger-log-level', 'logstor=trace',
        '--smp', '1'
    ]
    cfg = {
        'tablet_load_stats_refresh_interval_in_seconds': 1,
    }
    servers = [await manager.server_add(config=cfg, cmdline=cmdline)]

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c blob) WITH gc_grace_seconds=0 AND bloom_filter_fp_chance=1 AND storage_engine='logstor';")

        total_keys = 10
        keys = range(total_keys)
        insert = cql.prepare(f"INSERT INTO {ks}.test(pk, c) VALUES(?, ?)")
        await asyncio.gather(*[cql.run_async(insert, [pk, random.randbytes(30*1024)]) for pk in keys])

        async def check():
            logger.info("Checking table")
            cql = manager.get_cql()
            rows = await cql.run_async(f"SELECT * FROM {ks}.test;")
            assert len(rows) == len(keys)

        await check()

        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")

        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        assert tablet_count == 1

        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets={{'min_tablet_count': 4}}")
        await s0_log.wait_for('Detected tablet split for table', from_mark=s0_mark)

        async def tablet_split_finished():
            tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
            if tablet_count >= 4:
                return True
        await wait_for(tablet_split_finished, time.time() + 60)

        await check()

        s0_mark = await s0_log.mark()
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets={{'min_tablet_count': 1}}")
        await s0_log.wait_for('Detected tablet merge for table', from_mark=s0_mark)

        async def tablet_merge_finished():
            tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
            if tablet_count == 1:
                return True
        await wait_for(tablet_merge_finished, time.time() + 60)

        await check()

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_merge_waits_for_a_failing_separator_flush(manager: ScyllaClusterManager):
    """
    A tablet merge stops the compaction groups of the merged tablets and then moves their segments
    to the group of the new tablet. The stop of a group flushes its separator buffers. If the stop
    went on after a failed flush, the records of the buffers would stay in mixed segments, in no
    group, and a later migration of the tablet would lose them.

    This test:
    1. Splits the table into two tablets, and writes rows whose records stay in the separator
       buffers of the two tablets
    2. Makes each attempt of a separator flush fail, and starts a merge of the two tablets
    3. Verifies that the merge on the replica waits while the flush fails
    4. Lets the flush succeed, and verifies that the merge completes, that no segment is kept, and
       that each row is readable
    """
    flush_failure = 'fail_flush_separator_buffer'
    cmdline = ['--logger-log-level', 'logstor=debug', '--logger-log-level', 'table=debug', '--smp', '1']
    cfg = {'tablet_load_stats_refresh_interval_in_seconds': 1}
    server = await manager.server_add(config=cfg, cmdline=cmdline)
    cql = manager.get_cql()
    log = await manager.server_open_log(server.server_id)

    async def get_metric(name: str) -> int:
        metrics = await manager.metrics.query(server.ip_addr)
        value = metrics.get(name)
        assert value is not None
        return int(value)

    async def wait_for_tablet_count(ks: str, count: int):
        async def tablet_count_reached():
            return True if await get_tablet_count(manager, server, ks, 'test') == count else None
        await wait_for(tablet_count_reached, time.time() + 60)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")
        await wait_for_tablet_count(ks, 2)

        expected = {pk: f"value_{pk}" for pk in range(40)}
        insert = cql.prepare(f"INSERT INTO {ks}.test (pk, v) VALUES (?, ?)")
        await asyncio.gather(*[cql.run_async(insert, [pk, v]) for pk, v in expected.items()])

        # The injection makes the merge completion fiber log each time it has no more work.
        await manager.api.enable_injection(server.ip_addr, 'replica_merge_completion_wait', one_shot=False)
        await manager.api.enable_injection(server.ip_addr, flush_failure, one_shot=False)
        failures_before = await get_metric("scylla_logstor_sm_separator_flush_failures")

        mark = await log.mark()
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 1}}")

        # The stop of each merged group flushes its separator buffers, and the flush fails.
        async def flush_failed_again():
            failures = await get_metric("scylla_logstor_sm_separator_flush_failures")
            return True if failures >= failures_before + 2 else None
        await wait_for_tablet_count(ks, 1)
        await wait_for(flush_failed_again, time.time() + 60)
        assert not await log.grep('Merge completion fiber finished', from_mark=mark)

        await manager.api.disable_injection(server.ip_addr, flush_failure)
        await log.wait_for('Merge completion fiber finished', from_mark=mark, timeout=60)

        assert await get_metric("scylla_logstor_sm_kept_segments") == 0
        for pk, v in expected.items():
            rows = await cql.run_async(f"SELECT v FROM {ks}.test WHERE pk = {pk}")
            assert len(rows) == 1, f"Key {pk} not found after the merge"
            assert rows[0].v == v

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_shutdown_during_tablet_merge_with_logstor_compaction(manager: ScyllaClusterManager):
    """
    Test that a node shuts down cleanly when a tablet merge commits during the shutdown and a
    logstor compaction of a merged tablet runs.
    Reproduces SCYLLADB-7828.

    The merge completion fiber stops each merging group, which waits for the compaction of the
    group, and then moves the segments of the group to the main group. When the shutdown is the
    first to stop the group, the stop by the fiber must wait for the stop by the shutdown.
    Otherwise the fiber moves the segments while the compaction still runs. The compaction then
    removes its input segments from a set that no longer owns them, and the node aborts with
    "unlinking a segment from a set that is not its owner".

    Two waits usually keep the shutdown from the merging groups until the fiber is done, so the
    test needs a merge that avoids both:
    - The shutdown waits for the barrier that the topology coordinator sends after the merge, and
      the barrier waits for the fiber. The coordinator does not send the barrier if the shutdown
      aborts it first.
    - The stop of the main group waits for the compaction guard of the fiber. The guard holds
      nothing if the merge commits after the compaction manager stopped, which is at the start of
      the shutdown.

    This test:
    1. Starts a merge of two tablets, and pauses the coordinator before it commits the merge
    2. Pauses a compaction of the second tablet before it frees its input segments
    3. Starts the shutdown, and pauses it before it stops group0
    4. Lets the merge commit, and pauses the coordinator before the barrier and the fiber in the
       stop of the first merging group
    5. Lets the shutdown continue until it stops the second merging group
    6. Lets the fiber continue to the second merging group, and then lets the compaction continue
    7. Verifies that the shutdown succeeds, and that all data is there after a restart
    """
    before_commit_wait = 'tablet_resize_finalization_post_barrier'
    before_barrier_wait = 'tablet_resize_load_stats_before_install'
    group_stop_wait = 'compaction_group_stop_wait'
    compaction_wait = 'logstor_compaction_wait_before_remove_segments'
    drain_wait = 'storage_service_drain_wait'

    cmdline = [
        '--logger-log-level', 'table=debug',
        '--logger-log-level', 'logstor=trace',
        '--logger-log-level', 'debug_error_injection=debug',
        '--smp=1',
    ]
    server = await manager.server_add(cmdline=cmdline, config={'tablet_load_stats_refresh_interval_in_seconds': 1})
    cql = manager.get_cql()
    log = await manager.server_open_log(server.server_id)
    await manager.disable_tablet_balancing()

    # The keyspace is not dropped at the end, because the node is down if the test fails.
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor' AND tablets = {{'min_tablet_count': 2}}")
    assert await get_tablet_count(manager, server, ks, 'test') == 2
    # Automatic compaction is off, so that only the compaction that the test pauses runs.
    await manager.api.disable_autocompaction(server.ip_addr, ks, 'test')

    expected = {pk: 0 for pk in range(20)}
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, {v})") for pk, v in expected.items()])
    await manager.api.keyspace_flush(server.ip_addr, ks, 'test')

    # Overwrite the keys of the second tablet, so that it has a dead segment. The first tablet has
    # nothing to compact.
    rows = await cql.run_async(f"SELECT pk, token(pk) AS t FROM {ks}.test")
    second_tablet_keys = [row.pk for row in rows if row.t >= 0]
    assert 0 < len(second_tablet_keys) < len(expected)
    for pk in second_tablet_keys:
        expected[pk] = 1
        await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, 1)")
    await manager.api.keyspace_flush(server.ip_addr, ks, 'test')

    await manager.api.enable_injection(server.ip_addr, before_commit_wait, one_shot=True)
    await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 1}}")
    await manager.enable_tablet_balancing()
    await manager.api.wait_for_injection_enter(server.ip_addr, before_commit_wait)

    await manager.api.enable_injection(server.ip_addr, compaction_wait, one_shot=True)
    await manager.api.logstor_compaction(server.ip_addr)
    await manager.api.wait_for_injection_enter(server.ip_addr, compaction_wait)

    mark = await log.mark()
    await manager.api.enable_injection(server.ip_addr, drain_wait, one_shot=True)
    stop_task = asyncio.create_task(manager.server_stop_gracefully(server.server_id))
    await manager.api.wait_for_injection_enter(server.ip_addr, drain_wait)

    await manager.api.enable_injection(server.ip_addr, before_barrier_wait, one_shot=True)
    await manager.api.enable_injection(server.ip_addr, group_stop_wait, one_shot=True)
    await manager.api.message_injection(server.ip_addr, before_commit_wait)
    await manager.api.wait_for_injection_enter(server.ip_addr, before_barrier_wait)
    await manager.api.wait_for_injection_enter(server.ip_addr, group_stop_wait)

    await manager.api.message_injection(server.ip_addr, drain_wait)
    # After the shutdown aborts the group0 operations, the coordinator cannot start the barrier.
    await log.wait_for("raft_state_monitor_fiber aborted", from_mark=mark, timeout=60)
    await manager.api.message_injection(server.ip_addr, before_barrier_wait)
    # The shutdown stops the main group and then the second merging group. The first merging group
    # is in the stop of the fiber already.
    for _ in range(2):
        mark, _ = await log.wait_for(f"Stopping compaction group of table={ks}.test .* due to table removal", from_mark=mark, timeout=60)

    await manager.api.message_injection(server.ip_addr, group_stop_wait)
    # The fiber must not complete the merge while the compaction is paused, so a correct node gets
    # to the timeout.
    try:
        await log.wait_for(f"Merge compaction groups for table={ks}.test .* finished", from_mark=mark, timeout=3)
        logger.info("The merge completed while the compaction of a merging group is paused")
    except TimeoutError:
        pass
    await manager.api.message_injection(server.ip_addr, compaction_wait)
    await stop_task

    await manager.server_start(server.server_id)
    cql, _ = await manager.get_ready_cql([server])
    rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
    assert {row.pk: row.v for row in rows} == expected

async def test_tablet_migration(manager: ScyllaClusterManager):
    """
    Test tablet migration
    """
    cmdline = ['--logger-log-level', 'logstor=trace', '--logger-log-level', 'stream_blob=trace','--smp=1']
    s1 = await manager.server_add(cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
    servers = [s1]
    cql, hosts = await manager.get_ready_cql(servers)

    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        nrows = 20
        value = 'x' * (30 * 1024)
        for i in range(nrows):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{i}_{value}')")

        s2 = await manager.server_add(cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
        servers.append(s2)
        cql, hosts = await manager.get_ready_cql(servers)

        # migrate one tablet to the other node
        h1 = await manager.get_host_id(s1.server_id)
        h2 = await manager.get_host_id(s2.server_id)
        tablet_token = 0
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", h1, 0, h2, 0, tablet_token)

        for i in range(nrows):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            assert len(rows) == 1, f"Expected 1 row for key {i} after tablet migration, but got {len(rows)}"
            assert rows[0].v == f"{i}_{value}", f"Expected value '{i}_{value}' for key {i} after tablet migration, but got {rows[0].v}"

async def test_tablet_migration_after_schema_change(manager: ScyllaClusterManager):
    """
    Test that records written before an ALTER TABLE stay readable after their tablet migrates.

    The segments of a tablet are streamed as they are, so the destination shard reads records that
    were written under a schema version older than the current one. Each shard has a column mapping
    registry of its own, so the destination shard must get the column mappings of the streamed
    records, also when the source shard is on the same node.
    """
    cmdline = ['--logger-log-level', 'logstor=debug', '--logger-log-level', 'stream_blob=debug', '--smp=2']
    s1 = await manager.server_add(cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
    servers = [s1]
    cql, _ = await manager.get_ready_cql(servers)

    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'")

        num_keys = 50
        for i in range(num_keys):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, {i * 10})")

        await cql.run_async(f"ALTER TABLE {ks}.test ADD v2 int")
        with_v2 = set(range(10)) | set(range(num_keys, num_keys + 20))
        for i in sorted(with_v2):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v, v2) VALUES ({i}, {i * 10}, {i * 100})")
        all_keys = range(num_keys + 20)

        # migrate one tablet to the other shard
        tablet_token = 0
        h1, src_shard = await get_tablet_replica(manager, s1, ks, 'test', tablet_token)
        await manager.api.move_tablet(s1.ip_addr, ks, "test", h1, src_shard, h1, 1 - src_shard, tablet_token)

        for i in all_keys:
            rows = await cql.run_async(f"SELECT pk, v, v2 FROM {ks}.test WHERE pk = {i} BYPASS CACHE")
            assert len(rows) == 1, f"Key {i} not found after tablet migration"
            assert rows[0].v == i * 10, f"Key {i} has wrong v {rows[0].v} after tablet migration"
            expected_v2 = i * 100 if i in with_v2 else None
            assert rows[0].v2 == expected_v2, f"Key {i} has wrong v2 {rows[0].v2} after tablet migration, expected {expected_v2}"

async def test_tablet_intranode_migration(manager: ScyllaClusterManager):
    """
    Test tablet intranode migration
    """
    cmdline = ['--logger-log-level', 'logstor=trace', '--logger-log-level', 'stream_blob=trace','--smp=2']
    s1 = await manager.server_add(cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
    servers = [s1]
    cql, _ = await manager.get_ready_cql(servers)

    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        nrows = 20
        value = 'x' * (30 * 1024)
        for i in range(nrows):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{i}_{value}')")

        tablet_token = 0
        replica = await get_tablet_replica(manager, s1, ks, 'test', tablet_token)
        h1 = replica[0]
        src_shard = replica[1]
        dst_shard = 1 - src_shard

        # migrate one tablet to the other shard
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", h1, src_shard, h1, dst_shard, tablet_token)

        for i in range(nrows):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            assert len(rows) == 1, f"Expected 1 row for key {i} after tablet migration, but got {len(rows)}"
            assert rows[0].v == f"{i}_{value}", f"Expected value '{i}_{value}' for key {i} after tablet migration, but got {rows[0].v}"

async def test_recovery_after_tablet_migration(manager: ScyllaClusterManager):
    """
    Checks that the records of a tablet that moved between the shards of a node survive restarts,
    and that the copies which a shard keeps after the tablet left it do not come back.

    The test writes rows, moves the tablet to the other shard, and restarts the node. The test
    expects that every row has its value, that recovery drops no record, and that recovery reports
    the copies on the source shard as erased records.

    Then the test writes to half of the rows on the destination shard, moves the tablet to the source
    shard and back, and writes new values to the same rows. After a kill and a restart, and then
    after a graceful restart, the test expects that every row has its latest value and that recovery
    drops no record.
    """
    cmdline = ['--logger-log-level', 'logstor=trace', '--smp=2']
    s1 = await manager.server_add(cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
    servers = [s1]
    cql, _ = await manager.get_ready_cql(servers)

    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        nrows = 10
        value = 'x' * (30 * 1024)
        for i in range(nrows):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{i}_{value}')")

        # Moves the records into the tablet's own segments, which is what the migration streams,
        # and frees the mixed segments with the originals still in them.
        await manager.api.keyspace_flush(s1.ip_addr, ks, "test")

        tablet_token = 0
        h1, src_shard = await get_tablet_replica(manager, s1, ks, 'test', tablet_token)
        await manager.api.move_tablet(s1.ip_addr, ks, "test", h1, src_shard, h1, 1 - src_shard, tablet_token)

        server_log = await manager.server_open_log(s1.server_id)
        log_mark = await server_log.mark()
        await manager.server_stop_gracefully(s1.server_id)
        await manager.server_start(s1.server_id)
        cql, _ = await manager.get_ready_cql(servers)

        for i in range(nrows):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            assert len(rows) == 1, f"Expected 1 row for key {i} after recovery, but got {len(rows)}"
            assert rows[0].v == f"{i}_{value}", f"Wrong value for key {i} after recovery"

        await assert_no_dropped_records(server_log, log_mark)
        matches = await server_log.grep(r"Recovery complete: .*, (\d+) erased records", from_mark=log_mark)
        assert sum(int(m.group(1)) for _, m in matches) >= nrows
        metrics = await manager.metrics.query(s1.ip_addr)
        assert (metrics.get("scylla_logstor_sm_erased_ranges") or 0) >= 1

        dst_shard = 1 - src_shard
        new_rows = nrows // 2
        # These writes open an active segment on the destination shard before the tablet leaves it,
        # so the writes after the tablet comes back can land in a segment from before the cleanup.
        for i in range(new_rows):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, 'mid_{i}')")
        await manager.api.move_tablet(s1.ip_addr, ks, "test", h1, dst_shard, h1, src_shard, tablet_token)
        await manager.api.move_tablet(s1.ip_addr, ks, "test", h1, src_shard, h1, dst_shard, tablet_token)
        # Small values, so that the separator buffer does not fill and write the copies out.
        for i in range(new_rows):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, 'new_{i}')")

        async def check_rows():
            for i in range(nrows):
                rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
                assert len(rows) == 1, f"Expected 1 row for key {i} after recovery, but got {len(rows)}"
                expected = f"new_{i}" if i < new_rows else f"{i}_{value}"
                assert rows[0].v == expected, f"Wrong value for key {i} after recovery: {rows[0].v[:16]}"

        log_mark = await server_log.mark()
        await manager.server_stop(s1.server_id, convict=False)
        await manager.server_start(s1.server_id)
        cql, _ = await manager.get_ready_cql(servers)
        await check_rows()
        await assert_no_dropped_records(server_log, log_mark)

        log_mark = await server_log.mark()
        await manager.server_stop_gracefully(s1.server_id)
        await manager.server_start(s1.server_id)
        cql, _ = await manager.get_ready_cql(servers)
        await check_rows()
        await assert_no_dropped_records(server_log, log_mark)

async def test_truncate_survives_restarts(manager: ScyllaClusterManager):
    """
    Checks that a truncate and the writes after it survive restarts.

    The test writes rows, truncates the table, and writes new rows. One of the new rows has the key
    of a row from before the truncate and an older timestamp, and it must still replace that row.
    The test expects that the node reports an erased range after the truncate. After each of two
    restarts, the test expects that the table holds only the new rows and that recovery drops no
    record. The test does not check the erased range after a restart, because recovery drops the
    erased range when no chunk at or below its sequence is left on disk.
    """
    cmdline = ['--logger-log-level', 'logstor=trace', '--smp=1']
    servers = await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH tablets={'initial': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        value = 'x' * (30 * 1024)
        for i in range(10):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, 'before_{value}') USING TIMESTAMP 1000")
        # The flush moves the first rows into the tablets' own segments, and the rows after it
        # stay in the shared mixed segments.
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")
        for i in range(10, 15):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, 'before_{value}') USING TIMESTAMP 1000")

        await cql.run_async(f"TRUNCATE TABLE {ks}.test")
        assert len(await cql.run_async(f"SELECT pk FROM {ks}.test")) == 0

        expected = {}
        await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (0, 'after_{value}') USING TIMESTAMP 5")
        expected[0] = f'after_{value}'
        for i in range(20, 25):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, 'after_{value}')")
            expected[i] = f'after_{value}'

        async def check(when: str):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
            assert {row.pk: row.v for row in rows} == expected, f"Wrong table content {when}"

        await check("after the truncate")
        metrics = await manager.metrics.query(servers[0].ip_addr)
        assert (metrics.get("scylla_logstor_sm_erased_ranges") or 0) >= 1
        server_log = await manager.server_open_log(servers[0].server_id)
        for restart in range(1, 3):
            log_mark = await server_log.mark()
            await manager.server_stop_gracefully(servers[0].server_id)
            await manager.server_start(servers[0].server_id)
            cql, _ = await manager.get_ready_cql(servers)
            await check(f"after restart {restart}")
            await assert_no_dropped_records(server_log, log_mark)

async def test_truncate_after_tablet_migration(manager: ScyllaClusterManager):
    """
    Checks that the copies which a shard keeps after a tablet left it do not come back when the
    tablet returns to the shard after a truncate.

    The test writes rows, moves the tablet to the other shard, truncates the table, and moves the
    tablet back to the first shard. After a restart, the test expects that the table is empty and
    that recovery drops no record.
    """
    cmdline = ['--logger-log-level', 'logstor=trace', '--smp=2']
    s1 = await manager.server_add(cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
    servers = [s1]
    cql, _ = await manager.get_ready_cql(servers)

    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        value = 'x' * (30 * 1024)
        for i in range(10):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{value}')")
        # Moves the records into the tablet's own segments, which is what the migration streams,
        # and frees the mixed segments with the originals still in them.
        await manager.api.keyspace_flush(s1.ip_addr, ks, "test")

        tablet_token = 0
        h1, src_shard = await get_tablet_replica(manager, s1, ks, 'test', tablet_token)
        dst_shard = 1 - src_shard
        await manager.api.move_tablet(s1.ip_addr, ks, "test", h1, src_shard, h1, dst_shard, tablet_token)
        await cql.run_async(f"TRUNCATE TABLE {ks}.test")
        await manager.api.move_tablet(s1.ip_addr, ks, "test", h1, dst_shard, h1, src_shard, tablet_token)
        assert len(await cql.run_async(f"SELECT pk FROM {ks}.test")) == 0

        server_log = await manager.server_open_log(s1.server_id)
        log_mark = await server_log.mark()
        await manager.server_stop_gracefully(s1.server_id)
        await manager.server_start(s1.server_id)
        cql, _ = await manager.get_ready_cql(servers)
        rows = await cql.run_async(f"SELECT pk FROM {ks}.test")
        assert len(rows) == 0, f"Expected an empty table after the restart, but got the keys {sorted(row.pk for row in rows)}"
        await assert_no_dropped_records(server_log, log_mark)

@pytest.mark.requires_error_injection
async def test_tablet_migration_with_compaction(manager: ScyllaClusterManager):
    """
    Test that tablet migration is correct when compaction runs concurrently on the source.
    Verifies that data migrated to the destination is intact even when segments are freed
    by compaction while they are being streamed.

    Uses an injection to pause migration after the snapshot of segments is taken
    but before they are streamed, then triggers compaction to free dead
    segments, then unpauses streaming to verify data survives.

    This test:
    1. Writes several segments with overwrites to create dead data suitable for compaction
    2. Flushes to assign all segments to the tablet's compaction group
    3. Enables the injection
    4. Starts intranode tablet migration asynchronously
    5. Waits for the injection to be hit (snapshot taken, streaming paused)
    6. Triggers and waits for compaction to free dead segments
    7. Releases the injection to let streaming proceed
    8. Verifies all data is correct on the destination after migration
    """
    cmdline = ['--logger-log-level', 'logstor=trace', '--logger-log-level', 'stream_blob=trace', '--smp=2']
    s1 = await manager.server_add(cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
    servers = [s1]
    cql, _ = await manager.get_ready_cql(servers)

    inj = 'wait_before_tablet_stream_files_after_snapshot'

    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        # Automatic compaction is off, so that the dead segments are still there for the compaction that
        # runs while the streaming is paused.
        await manager.api.disable_autocompaction(s1.ip_addr, ks, "test")

        value_size = 30 * 1024
        nrows = 20
        expected = {}

        # Write nrows unique keys to fill several segments
        for i in range(nrows):
            value = f"v{i}_" + ('a' * (value_size - 4))
            expected[i] = value
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{value}')")

        # Overwrite the first half of the keys multiple times to accumulate dead segments
        dead_value = 'b' * value_size
        for _ in range(4):
            for i in range(nrows // 2):
                await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{dead_value}')")

        # Write the final expected values for the overwritten keys
        for i in range(nrows // 2):
            value = f"final{i}_" + ('c' * (value_size - 9))
            expected[i] = value
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{value}')")

        # Flush to assign all segments to the tablet's compaction group before migration
        await manager.api.keyspace_flush(s1.ip_addr, ks, "test")

        # Find which shard owns the tablet and pick the other shard as destination
        tablet_token = 0
        replica = await get_tablet_replica(manager, s1, ks, 'test', tablet_token)
        h1 = replica[0]
        src_shard = replica[1]
        dst_shard = 1 - src_shard

        # Enable the injection that pauses streaming after the snapshot is taken
        await manager.api.enable_injection(s1.ip_addr, inj, one_shot=True)

        # Start migration in the background; it will pause at the injection point
        migration_task = asyncio.ensure_future(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", h1, src_shard, h1, dst_shard, tablet_token)
        )

        # Wait until streaming has taken the snapshot and is paused at the injection
        await manager.api.wait_for_injection_enter(s1.ip_addr, inj)

        # Trigger compaction while streaming is paused; the snapshot holds segment refs so
        # compaction can compact and free dead segments without affecting the in-flight data
        await manager.api.logstor_compaction(s1.ip_addr)
        await manager.api.keyspace_flush(s1.ip_addr, ks, "test")

        # Release the injection to let streaming proceed
        await manager.api.message_injection(s1.ip_addr, inj)
        await migration_task

        # Verify all data is correct on the destination after migration with concurrent compaction
        for pk, expected_v in expected.items():
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {pk}")
            assert len(rows) == 1, f"Key {pk} not found after migration with concurrent compaction"
            assert rows[0].v == expected_v, f"Key {pk} has wrong value after migration with concurrent compaction"

async def owned_live_record_bytes(manager: ScyllaClusterManager, server) -> int:
    metrics = await manager.metrics.query(server.ip_addr)
    return int(metrics.get("scylla_logstor_sm_owned_segments_live_record_bytes") or 0)

async def table_segment_count(manager: ScyllaClusterManager, server, ks: str) -> int:
    metrics = await manager.metrics.query(server.ip_addr)
    return int(metrics.get("scylla_column_family_logstor_segments", {'ks': ks, 'cf': 'test'}) or 0)

async def write_with_churn(cql, ks: str, nkeys: int, value: str, versions: int):
    """Writes every key `versions` times, so all but the last version of each key are dead records"""
    insert = cql.prepare(f"INSERT INTO {ks}.test (pk, v) VALUES (?, ?)")
    for version in range(versions):
        await asyncio.gather(*[cql.run_async(insert, [pk, f"{version}_{value}"]) for pk in range(nkeys)])

async def check_values(cql, ks: str, nkeys: int, value: str):
    rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
    assert sorted(r.pk for r in rows) == list(range(nkeys))
    assert all(r.v == value for r in rows), "found a key with an old value"

async def test_tablet_migration_sends_live_records(manager: ScyllaClusterManager):
    """
    Test that a tablet migration sends only the live records of the tablet, and that the destination
    packs them into as few segments as their size needs.

    Every key of the tablet is written four times, so most records in the segments of the source are
    dead. The stream must carry about the live record bytes, not the occupied segments, and the
    destination must hold the same live record bytes in fewer segments.
    """
    cmdline = ['--logger-log-level', 'stream_blob=debug', '--smp=1']
    cfg = {'enable_keyspace_column_family_metrics': True}
    servers = await manager.servers_add(2, cmdline=cmdline, config=cfg, property_file={"dc": "dc1", "rack": "rack1"})
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()

    value_size = 30 * 1024
    nkeys = 20
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        # Automatic compaction is off, so that it does not free the dead segments of the source before
        # the test counts them.
        for s in servers:
            await manager.api.disable_autocompaction(s.ip_addr, ks, "test")
        value = 'x' * value_size
        await write_with_churn(cql, ks, nkeys, value, versions=4)
        for s in servers:
            await manager.api.keyspace_flush(s.ip_addr, ks, "test")

        src_host, src_shard = await get_tablet_replica(manager, servers[0], ks, 'test', 0)
        hosts = [await manager.get_host_id(s.server_id) for s in servers]
        src, dst = (servers[0], servers[1]) if hosts[0] == src_host else (servers[1], servers[0])
        dst_host = hosts[servers.index(dst)]

        live_bytes = await owned_live_record_bytes(manager, src)
        src_segments = await table_segment_count(manager, src, ks)
        # A segment holds whole records, so it holds at most this many of them.
        records_per_segment = segment_size // value_size
        max_dst_segments = -(-nkeys // (records_per_segment - 1))
        logger.info(f"source: live record bytes {live_bytes}, segments {src_segments}")
        assert src_segments > max_dst_segments, "expected the churn to leave the source with dead records"

        src_log = await manager.server_open_log(src.server_id)
        mark = await src_log.mark()
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", src_host, src_shard, dst_host, 0, 0)
        _, matches = await src_log.wait_for(r'stream_logstor_records\[.*\] Finished sending .* stream_bytes=(\d+)', from_mark=mark, timeout=60)
        stream_bytes = int(matches[0][1].group(1))

        dst_live_bytes = await owned_live_record_bytes(manager, dst)
        dst_segments = await table_segment_count(manager, dst, ks)
        logger.info(f"sent {stream_bytes} bytes; destination: live record bytes {dst_live_bytes}, segments {dst_segments}")
        assert dst_live_bytes == live_bytes
        assert dst_segments <= max_dst_segments
        # The chunk headers and the record padding are the only bytes above the live records.
        assert live_bytes <= stream_bytes <= 1.1 * live_bytes
        src_metrics = await manager.metrics.query(src.ip_addr)
        dst_metrics = await manager.metrics.query(dst.ip_addr)
        assert int(src_metrics.get("scylla_logstor_sm_stream_records_sent") or 0) == nkeys
        assert int(dst_metrics.get("scylla_logstor_sm_stream_records_received") or 0) == nkeys
        assert int(dst_metrics.get("scylla_logstor_sm_stream_records_superseded") or 0) == 0
        await check_values(cql, ks, nkeys, f"3_{value}")

@pytest.mark.requires_error_injection
async def test_tablet_migration_retries_a_failed_record_stream(manager: ScyllaClusterManager):
    """
    Test that a record stream that fails after the destination wrote a segment leaves no extra live
    records there when the coordinator retries the migration.

    The destination fails the stream after its first segment. The segments that it wrote before
    the failure stay, and the retried stream writes the same records again. The index of the
    destination must count each record once, before and after a restart.
    """
    cmdline = ['--logger-log-level', 'stream_blob=debug', '--smp=1']
    servers = await manager.servers_add(2, cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()

    value_size = 30 * 1024
    nkeys = 20
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        value = 'x' * value_size
        await write_with_churn(cql, ks, nkeys, value, versions=2)
        for s in servers:
            await manager.api.keyspace_flush(s.ip_addr, ks, "test")

        src_host, src_shard = await get_tablet_replica(manager, servers[0], ks, 'test', 0)
        hosts = [await manager.get_host_id(s.server_id) for s in servers]
        src, dst = (servers[0], servers[1]) if hosts[0] == src_host else (servers[1], servers[0])
        dst_host = hosts[servers.index(dst)]
        live_bytes = await owned_live_record_bytes(manager, src)

        dst_log = await manager.server_open_log(dst.server_id)
        mark = await dst_log.mark()
        await manager.api.enable_injection(dst.ip_addr, "logstor_stream_sink_after_flush", one_shot=True)
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", src_host, src_shard, dst_host, 0, 0)
        await dst_log.wait_for("logstor_stream_sink_after_flush injection", from_mark=mark, timeout=60)

        assert await owned_live_record_bytes(manager, dst) == live_bytes
        await check_values(cql, ks, nkeys, f"1_{value}")

        await manager.server_restart(dst.server_id)
        await manager.driver_connect()
        cql = manager.get_cql()
        assert await owned_live_record_bytes(manager, dst) == live_bytes
        await check_values(cql, ks, nkeys, f"1_{value}")

@pytest.mark.requires_error_injection
async def test_tablet_migration_roll_back_erases_the_streamed_records(manager: ScyllaClusterManager):
    """
    Test that a tablet migration that is rolled back leaves no records of the tablet on the
    destination.

    The destination fails each record stream after it wrote a segment, and the segments that it
    wrote before the failure stay in their group. The coordinator then rolls the migration back,
    and the cleanup of the destination must erase these segments, also across a restart. The tablet
    stays on the source with all its data.
    """
    cmdline = ['--logger-log-level', 'stream_blob=debug', '--smp=1']
    servers = await manager.servers_add(2, cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()

    value_size = 30 * 1024
    nkeys = 20
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        value = 'x' * value_size
        await write_with_churn(cql, ks, nkeys, value, versions=2)
        for s in servers:
            await manager.api.keyspace_flush(s.ip_addr, ks, "test")

        src_host, src_shard = await get_tablet_replica(manager, servers[0], ks, 'test', 0)
        hosts = [await manager.get_host_id(s.server_id) for s in servers]
        src, dst = (servers[0], servers[1]) if hosts[0] == src_host else (servers[1], servers[0])
        dst_host = hosts[servers.index(dst)]
        live_bytes = await owned_live_record_bytes(manager, src)
        assert await owned_live_record_bytes(manager, dst) == 0

        # Every stream fails after the destination wrote its first segment, so a retry of the
        # stream cannot complete the migration before the coordinator rolls it back.
        dst_log = await manager.server_open_log(dst.server_id)
        mark = await dst_log.mark()
        await manager.api.enable_injection(dst.ip_addr, "logstor_stream_sink_after_flush", one_shot=False)
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, "test", src_host, src_shard, dst_host, 0, 0))
        await dst_log.wait_for("logstor_stream_sink_after_flush injection", from_mark=mark, timeout=60)
        assert await owned_live_record_bytes(manager, dst) > 0

        # The coordinator rolls the migration back at the next failed stream.
        for s in servers:
            await manager.api.enable_injection(s.ip_addr, "stream_tablet_move_to_cleanup", one_shot=False)
        # The call returns when the transition ends, also when the migration was rolled back.
        await asyncio.wait_for(move, timeout=120)
        for s in servers:
            await manager.api.disable_injection(s.ip_addr, "stream_tablet_move_to_cleanup")
        await manager.api.disable_injection(dst.ip_addr, "logstor_stream_sink_after_flush")

        assert await get_tablet_replica(manager, servers[0], ks, 'test', 0) == (src_host, src_shard)
        assert await owned_live_record_bytes(manager, dst) == 0
        assert await owned_live_record_bytes(manager, src) == live_bytes
        await check_values(cql, ks, nkeys, f"1_{value}")

        mark = await dst_log.mark()
        await manager.server_restart(dst.server_id)
        await manager.driver_connect()
        cql = manager.get_cql()
        assert await owned_live_record_bytes(manager, dst) == 0
        await check_values(cql, ks, nkeys, f"1_{value}")
        # Recovery drops the records of a tablet that the shard does not own, so the live record
        # bytes are 0 also when a streamed segment is still valid on disk. The destination has no
        # other logstor data, so recovery must find no segment that holds records.
        matches = await dst_log.grep(r"Recovery complete: .* in (\d+) used segments, .*, (\d+) dropped records", from_mark=mark)
        assert matches
        assert all(int(m.group(1)) == 0 and int(m.group(2)) == 0 for _, m in matches)

# A cluster for the tests of a migration while the table prepares a split. The split cannot finalize
# until a test removes the injection, so that the test sees the tablet before the split.
split_test_config = {
    'enable_keyspace_column_family_metrics': True,
    'tablet_load_stats_refresh_interval_in_seconds': 1,
    'error_injections_at_startup': ['tablet_resize_finalization_postpone'],
}

async def start_split_with_unsplit_source(manager: ScyllaClusterManager, servers, ks: str, nkeys: int, value: str):
    """
    Writes the keys into the one tablet of the table, starts a split of the tablet, and stops the
    source before it splits its groups, so that a stream from it sends the records of both groups of
    the split mixed. Returns the source and the destination servers, the replica of the source and
    the host of the destination.
    """
    cql = manager.get_cql()
    await write_with_churn(cql, ks, nkeys, value, versions=1)
    for s in servers:
        await manager.api.keyspace_flush(s.ip_addr, ks, "test")

    src_host, src_shard = await get_tablet_replica(manager, servers[0], ks, 'test', 0)
    hosts = [await manager.get_host_id(s.server_id) for s in servers]
    src, dst = (servers[0], servers[1]) if hosts[0] == src_host else (servers[1], servers[0])
    dst_host = hosts[servers.index(dst)]

    await manager.api.enable_injection(src.ip_addr, 'split_storage_groups_wait', one_shot=False)
    src_log = await manager.server_open_log(src.server_id)
    mark = await src_log.mark()
    await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")
    await src_log.wait_for(f"Detected new split decision for table {ks}.test", from_mark=mark, timeout=60)
    await src_log.wait_for('split_storage_groups_wait: waiting for message', from_mark=mark, timeout=60)
    # The injection keeps the load balancer from moving the tablet while the split stays pending.
    # A disable of the balancing would revoke the split decision.
    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, "tablet_migration_bypass", one_shot=False) for s in servers])
    return src, dst, (src_host, src_shard), dst_host

async def finish_split(manager: ScyllaClusterManager, servers, src, dst, ks: str):
    """Lets the source split and the split finalize, and waits for the destination to split the tablet."""
    dst_log = await manager.server_open_log(dst.server_id)
    mark = await dst_log.mark()
    await manager.api.message_injection(src.ip_addr, 'split_storage_groups_wait')
    await manager.api.disable_injection(src.ip_addr, 'split_storage_groups_wait')
    for s in servers:
        await manager.api.disable_injection(s.ip_addr, 'tablet_resize_finalization_postpone')
        await manager.api.disable_injection(s.ip_addr, 'tablet_migration_bypass')
    await dst_log.wait_for(f"Detected tablet split for table {ks}.test", from_mark=mark, timeout=60)
    assert await get_tablet_count(manager, dst, ks, 'test') == 2

@pytest.mark.requires_error_injection
async def test_tablet_migration_into_a_tablet_in_split_mode(manager: ScyllaClusterManager):
    """
    Test that a tablet migration packs the records into few segments when the tablet on the
    destination is in split mode.

    The load balancer moves a tablet while its table prepares a split, so the destination makes the
    tablet in split mode and gives each record to the left or the right group of the split. The source
    does not split before the move, so its segment holds the records of both groups mixed. The
    destination must still pack the records of each group into segments of their own, and not write
    a segment each time the group of a record changes.

    Reproduces SCYLLADB-6330.
    """
    cmdline = ['--logger-log-level', 'stream_blob=debug', '--smp=1']
    servers = await manager.servers_add(2, cmdline=cmdline, config=split_test_config, property_file={"dc": "dc1", "rack": "rack1"})
    cql = manager.get_cql()

    # Few enough records that the stream ends even when the destination writes a segment for each
    # change of group, so that such a destination fails the segment count check and does not hang.
    nkeys = 80
    value = 'x' * 1024
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        src, dst, (src_host, src_shard), dst_host = await start_split_with_unsplit_source(manager, servers, ks, nkeys, value)
        live_bytes = await owned_live_record_bytes(manager, src)

        await asyncio.wait_for(manager.api.move_tablet(servers[0].ip_addr, ks, "test", src_host, src_shard, dst_host, 0, 0), timeout=120)

        dst_live_bytes = await owned_live_record_bytes(manager, dst)
        dst_segments = await table_segment_count(manager, dst, ks)
        logger.info(f"live record bytes: source {live_bytes}, destination {dst_live_bytes}; destination segments {dst_segments}")
        assert dst_live_bytes == live_bytes
        # All the records fit in one segment, so a destination in split mode takes one segment for
        # each of the two groups of the split. A destination that is not in split mode takes one
        # segment, and a destination that writes a segment for each change of group takes many.
        assert live_bytes < segment_size
        assert dst_segments == 2
        dst_metrics = await manager.metrics.query(dst.ip_addr)
        assert int(dst_metrics.get("scylla_logstor_sm_stream_records_received") or 0) == nkeys

        await finish_split(manager, servers, src, dst, ks)
        await check_values(cql, ks, nkeys, f"0_{value}")

@pytest.mark.requires_error_injection
async def test_split_runs_on_the_source_during_a_record_stream(manager: ScyllaClusterManager):
    """
    Test that the source of a migration can split a tablet while the record stream of the tablet is
    in progress, and that the stream still sends every record.

    The record stream source owns a reference to each segment in its list, so split compaction of
    the group runs during the stream. Split compaction moves the records to new segments, which
    the source does not read, and the listed segment is not freed before the source has read it.
    The source must send the records from the listed segment.
    """
    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    servers = await manager.servers_add(2, cmdline=cmdline, config=split_test_config, property_file={"dc": "dc1", "rack": "rack1"})
    cql = manager.get_cql()

    nkeys = 80
    value = 'x' * 1024
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        src, dst, (src_host, src_shard), dst_host = await start_split_with_unsplit_source(manager, servers, ks, nkeys, value)
        assert await table_segment_count(manager, src, ks) == 1

        src_log = await manager.server_open_log(src.server_id)
        mark = await src_log.mark()
        await manager.api.enable_injection(src.ip_addr, 'logstor_record_source_wait', one_shot=True)
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, "test", src_host, src_shard, dst_host, 0, 0))
        await src_log.wait_for('logstor_record_source_wait: waiting for message', from_mark=mark, timeout=60)

        # The source splits its groups while the record stream source holds the listed segment.
        # Split compaction writes the records of each group of the split to a segment of its own.
        # The listed segment stays in the group until both output segments are written, so a count
        # of two segments can come from the listed segment and one output segment. The test waits
        # for the end of both writes, and then for the listed segment to leave the group.
        await manager.api.message_injection(src.ip_addr, 'split_storage_groups_wait')
        await src_log.wait_for('Split compaction: flushed', from_mark=mark, timeout=60)
        async def source_split():
            if await table_segment_count(manager, src, ks) == 2:
                return True
        await wait_for(source_split, time.time() + 60)

        await manager.api.message_injection(src.ip_addr, 'logstor_record_source_wait')
        await asyncio.wait_for(move, timeout=120)
        dst_metrics = await manager.metrics.query(dst.ip_addr)
        assert int(dst_metrics.get("scylla_logstor_sm_stream_records_received") or 0) == nkeys

        await finish_split(manager, servers, src, dst, ks)
        await check_values(cql, ks, nkeys, f"0_{value}")
        assert not await src_log.grep('Failed to complete splitting', from_mark=mark)

@pytest.mark.asyncio
async def test_cache(manager: ScyllaClusterManager):
    """
    Verify the logstor mutation cache works correctly.
    """
    cmdline = ['--logger-log-level', 'logstor=debug', '--smp=1']
    servers = await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    async def cache_metrics():
        """Return (hits, misses, insertions, evictions) summed over all shards."""
        m = await manager.metrics.query(servers[0].ip_addr)
        hits       = m.get("scylla_cache_partition_hits")       or 0
        misses     = m.get("scylla_cache_partition_misses")     or 0
        insertions = m.get("scylla_cache_partition_insertions") or 0
        evictions  = m.get("scylla_cache_partition_evictions")  or 0
        return hits, misses, insertions, evictions

    async with new_test_keyspace(manager, "WITH tablets={'initial': 1}") as ks:
        await cql.run_async(
            f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int)"
            " WITH storage_engine = 'logstor'"
        )

        # ------------------------------------------------------------------ #
        # Phase 1: cold reads — every point read is a miss + insertion.       #
        # ------------------------------------------------------------------ #
        num_keys = 10
        for i in range(num_keys):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, {i * 10})")

        hits0, misses0, insertions0, _ = await cache_metrics()

        for i in range(num_keys):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            assert rows[0].v == i * 10, f"unexpected value for pk={i}"

        hits1, misses1, insertions1, _ = await cache_metrics()

        # The cache metrics are shared with row_cache, so unrelated background
        # activity can add extra hits/misses/insertions. We therefore only
        # assert the deltas caused by the logstor reads as lower bounds.
        assert misses1 - misses0 >= num_keys, (
            f"expected at least {num_keys} misses for cold reads, "
            f"got {misses1 - misses0}"
        )
        assert insertions1 - insertions0 >= num_keys, (
            f"expected at least {num_keys} insertions, got {insertions1 - insertions0}"
        )

        # ------------------------------------------------------------------ #
        # Phase 2: warm reads — same keys should all be cache hits.           #
        # ------------------------------------------------------------------ #
        for i in range(num_keys):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            assert rows[0].v == i * 10, f"unexpected value for pk={i} (warm read)"

        hits2, misses2, insertions2, _ = await cache_metrics()

        assert hits2 - hits1 >= num_keys, (
            f"expected at least {num_keys} cache hits for warm reads, "
            f"got {hits2 - hits1}"
        )

        # ------------------------------------------------------------------ #
        # Phase 3: overwrite invalidates cache.  The overwritten keys should  #
        # be misses on the next read; the untouched keys should still be hits. #
        # ------------------------------------------------------------------ #
        overwrite_pks = [0, 3, 7]
        for pk in overwrite_pks:
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, {pk * 100})")

        hits3_before, misses3_before, insertions3_before, _ = await cache_metrics()

        for i in range(num_keys):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            if i in overwrite_pks:
                assert rows[0].v == i * 100, f"pk={i}: expected overwritten value"
            else:
                assert rows[0].v == i * 10, f"pk={i}: unexpected value after overwrite"

        hits3, misses3, insertions3, _ = await cache_metrics()

        # Overwritten keys were invalidated → misses; others → hits.
        assert misses3 - misses3_before >= len(overwrite_pks), (
            f"expected at least {len(overwrite_pks)} misses after overwrite, "
            f"got {misses3 - misses3_before}"
        )
        assert hits3 - hits3_before >= num_keys - len(overwrite_pks), (
            f"expected at least {num_keys - len(overwrite_pks)} hits for untouched keys, "
            f"got {hits3 - hits3_before}"
        )
        assert insertions3 - insertions3_before >= len(overwrite_pks), (
            f"expected at least {len(overwrite_pks)} new insertions after overwrite, "
            f"got {insertions3 - insertions3_before}"
        )

        # ------------------------------------------------------------------ #
        # Phase 4: range read — scans all keys through the cache.             #
        # After Phase 3 every key is cached, so a full-table scan should      #
        # produce all hits and no new misses/insertions.                      #
        # ------------------------------------------------------------------ #
        hits4_before, misses4_before, insertions4_before, _ = await cache_metrics()

        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
        assert len(rows) == num_keys, f"expected {num_keys} rows in range scan"

        hits4, misses4, insertions4, _ = await cache_metrics()

        assert hits4 - hits4_before >= num_keys, (
            f"expected at least {num_keys} cache hits for range scan, "
            f"got {hits4 - hits4_before}"
        )

        # ------------------------------------------------------------------ #
        # Phase 5: BYPASS CACHE — reads go directly to disk, skipping the    #
        # cache entirely. Shared cache metrics may still move due to         #
        # unrelated background activity, so we only verify that data is      #
        # correct and that the cache remains warm afterward.                 #
        # ------------------------------------------------------------------ #
        for i in range(num_keys):
            expected_v = (i * 100) if i in overwrite_pks else (i * 10)
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i} BYPASS CACHE")
            assert rows[0].v == expected_v, f"BYPASS CACHE point read: unexpected value for pk={i}"

        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test BYPASS CACHE")
        assert len(rows) == num_keys, f"BYPASS CACHE range scan: expected {num_keys} rows"

        # Verify the cache is intact after BYPASS CACHE reads: normal reads
        # should still produce cache hits.
        hits5c_before, misses5c_before, insertions5c_before, _ = await cache_metrics()

        for i in range(num_keys):
            expected_v = (i * 100) if i in overwrite_pks else (i * 10)
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            assert rows[0].v == expected_v, f"warm read after BYPASS CACHE: unexpected value for pk={i}"

        hits5c, misses5c, insertions5c, _ = await cache_metrics()

        assert hits5c - hits5c_before >= num_keys, (
            f"expected at least {num_keys} cache hits for warm reads after BYPASS CACHE, "
            f"got {hits5c - hits5c_before}"
        )

        # ------------------------------------------------------------------ #
        # Phase 6: schema change on cached row. The first read after ALTER    #
        # should upgrade the cached mutation in place, and the second read    #
        # should hit the already-upgraded cache entry.                        #
        # ------------------------------------------------------------------ #
        await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (100, 1000)")
        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = 100")
        assert rows[0].pk == 100
        assert rows[0].v == 1000

        hits6_before, misses6_before, insertions6_before, _ = await cache_metrics()

        await cql.run_async(f"ALTER TABLE {ks}.test ADD v2 int")

        rows = await cql.run_async(f"SELECT pk, v, v2 FROM {ks}.test WHERE pk = 100")
        assert rows[0].pk == 100
        assert rows[0].v == 1000
        assert rows[0].v2 is None

        hits6_mid, misses6_mid, insertions6_mid, _ = await cache_metrics()
        assert hits6_mid - hits6_before >= 1, (
            f"expected at least 1 cache hit for schema-upgrade read, got {hits6_mid - hits6_before}"
        )

        rows = await cql.run_async(f"SELECT pk, v, v2 FROM {ks}.test WHERE pk = 100")
        assert rows[0].pk == 100
        assert rows[0].v == 1000
        assert rows[0].v2 is None

        hits6, misses6, insertions6, _ = await cache_metrics()
        assert hits6 - hits6_mid >= 1, (
            f"expected at least 1 cache hit for read after cache upgrade, got {hits6 - hits6_mid}"
        )
        hits_final, misses_final, insertions_final, evictions_final = await cache_metrics()
        logger.info(
            "logstor cache test complete: hits=%d misses=%d insertions=%d evictions=%d",
            hits_final, misses_final, insertions_final, evictions_final,
        )

        # ------------------------------------------------------------------ #
        # Phase 7: test table with caching disabled. Shared cache metrics are #
        # global, so we validate correctness only.                           #
        # ------------------------------------------------------------------ #
        await cql.run_async(
            f"CREATE TABLE {ks}.test_no_cache (pk int PRIMARY KEY, v int)"
            " WITH storage_engine = 'logstor' AND caching = {'enabled': false}"
        )

        num_keys = 10
        for i in range(num_keys):
            await cql.run_async(f"INSERT INTO {ks}.test_no_cache (pk, v) VALUES ({i}, {i * 10})")

        for _ in range(2):
            for i in range(num_keys):
                rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test_no_cache WHERE pk = {i}")
                assert rows[0].v == i * 10, f"unexpected value for pk={i}"


async def test_full_shard_rejects_writes(manager: ScyllaClusterManager):
    """
    Check what the cluster does with a node whose logstor shard is over its space level:
    a write that adds live records and needs the node fails with the critical disk utilization
    reason, a delete or an overwrite that adds no live records succeeds, a write that reaches
    its consistency level on the other nodes succeeds and leaves a hint for the node, and the
    hint replays when the level is raised again.
    """
    cfg = {
        'logstor_disk_size_in_mb': 8,
        'logstor_file_size_in_mb': 1,
    }
    servers = await manager.servers_add(3, cmdline=['--smp=1'], config=cfg, auto_rack_dc="dc1")
    full, coordinator = servers[0], servers[1]
    cql = manager.get_cql()
    full_host_id = await manager.get_host_id(full.server_id)
    rejection = f"{full_host_id} \\(CRITICAL_DISK_UTILIZATION\\)"

    full_log = await manager.server_open_log(full.server_id)

    async def set_level(level: float) -> None:
        mark = await full_log.mark()
        await cql.run_async(f"ALTER NODE {full_host_id} WITH logstor_critical_disk_utilization_level = {level}")
        await full_log.wait_for(f"Updating the critical disk utilization level to {level}", from_mark=mark, timeout=60)

    async def full_node_metric(name: str) -> float:
        metrics = await manager.metrics.query(full.ip_addr)
        return metrics.get(f"scylla_{name}") or 0

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        insert = cql.prepare(f"INSERT INTO {ks}.test (pk, v) VALUES (?, ?)")
        insert.consistency_level = ConsistencyLevel.ALL
        value = 'x' * 2000
        await asyncio.gather(*[cql.run_async(insert, [pk, value]) for pk in range(100)])

        # The usable store is the 64 segments of the disk less the compaction and separator reserves, about
        # 6 MiB, so 1% of it is less than the 200 KB of the live records.
        await set_level(0.01)
        assert await full_node_metric("logstor_sm_space_utilization") > 0.01
        live_records_before = await full_node_metric("logstor_sm_live_record_count")
        rejecting_mark = await full_log.mark()

        with pytest.raises(WriteFailure, match=rejection) as failure:
            await cql.run_async(insert, [1000, value])
        assert "logstor store at" in str(failure.value), str(failure.value)
        # A delete of an existing key and an overwrite with a smaller value add no live records,
        # so they pass. A delete of a key that the node does not have adds a tombstone, and fails.
        await cql.run_async(SimpleStatement(f"DELETE FROM {ks}.test WHERE pk = 0", consistency_level=ConsistencyLevel.ALL))
        await cql.run_async(insert, [1, 'smaller'])
        assert await full_node_metric("logstor_writes_admitted_over_space_level") == 2
        with pytest.raises(WriteFailure, match=rejection):
            await cql.run_async(SimpleStatement(f"DELETE FROM {ks}.test WHERE pk = 3000", consistency_level=ConsistencyLevel.ALL))

        # The write reaches CL=ONE on the other nodes, and the coordinator keeps a hint for the
        # full node, which rejects its copy.
        coordinator_cql = await manager.get_cql_exclusive(coordinator)
        hints_written = await get_hint_metrics(manager.metrics, coordinator.ip_addr, "written") or 0
        await coordinator_cql.run_async(SimpleStatement(f"INSERT INTO {ks}.test (pk, v) VALUES (2000, 'hinted')", consistency_level=ConsistencyLevel.ONE))

        async def hint_written() -> bool | None:
            return (await get_hint_metrics(manager.metrics, coordinator.ip_addr, "written") or 0) > hints_written or None
        await wait_for(hint_written, time.time() + 60)
        sync_point = await create_sync_point(manager.api.client, coordinator.ip_addr)

        assert await full_node_metric("logstor_writes_rejected_space") >= 3
        for server in servers[1:]:
            metrics = await manager.metrics.query(server.ip_addr)
            assert (metrics.get("scylla_logstor_writes_rejected_space") or 0) == 0
        # The shard logs one warning for all its rejections, and no warning for each rejected write.
        assert len(await full_log.grep("Rejecting writes, because", from_mark=rejecting_mark)) == 1
        assert not await full_log.grep("Failed to apply mutation", from_mark=rejecting_mark)

        # The hint replays when the full node is under its level again, and the first write that
        # the shard accepts logs that it accepts writes again.
        await set_level(0.9)
        assert await await_sync_point(manager.api.client, coordinator.ip_addr, sync_point, timeout=60)
        assert await full_node_metric("logstor_sm_live_record_count") == live_records_before + 1
        await full_log.wait_for("Accepting writes again", from_mark=rejecting_mark, timeout=60)

        await cql.run_async(insert, [1000, value])


async def test_shard_over_memory_level_rejects_new_keys(manager: ScyllaClusterManager):
    """
    Check a node whose logstor memory is above logstor_critical_memory_utilization_level: a write
    of a new key fails with the critical disk utilization reason, a delete and an overwrite of an
    existing key succeed, and new keys pass again when the level is raised.
    Check also that the node follows its index memory: with the level between the logstor memory
    before and after the writes of many new keys, the node rejects new keys, and it accepts them
    again as soon as a truncate ends.
    """
    server = await manager.server_add(cmdline=['--smp=1'])
    cql = manager.get_cql()
    host_id = await manager.get_host_id(server.server_id)
    rejection = f"{host_id} \\(CRITICAL_DISK_UTILIZATION\\)"
    log = await manager.server_open_log(server.server_id)

    async def set_level(level: float) -> None:
        mark = await log.mark()
        await cql.run_async(f"ALTER NODE {host_id} WITH logstor_critical_memory_utilization_level = {level}")
        await log.wait_for("Updating the critical memory utilization level to", from_mark=mark, timeout=60)

    async def metric(name: str) -> float:
        metrics = await manager.metrics.query(server.ip_addr)
        return metrics.get(f"scylla_{name}") or 0

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'")
        insert = cql.prepare(f"INSERT INTO {ks}.test (pk, v) VALUES (?, ?)")
        await asyncio.gather(*[cql.run_async(insert, [pk, 0]) for pk in range(100)])
        total_memory = await metric("memory_total_memory")

        # Most of the logstor memory of this node does not depend on the data, so the memory
        # cannot fall to half, and the node stays above this level.
        rejecting_mark = await log.mark()
        await set_level(0.5 * await metric("memory_logstor_bytes") / total_memory)
        await log.wait_for("Rejecting writes of new keys", from_mark=rejecting_mark, timeout=60)
        # The node compares its memory with the new level at once, and it is still above the level,
        # so it must not log a second warning.
        await set_level(0.4 * await metric("memory_logstor_bytes") / total_memory)

        with pytest.raises(WriteFailure, match=rejection) as failure:
            await cql.run_async(insert, [1000, 0])
        assert "logstor memory at" in str(failure.value), str(failure.value)
        # An overwrite and a delete of an existing key add no key to the index, so they pass. A
        # delete of a key that the node does not have adds a tombstone, and fails.
        await cql.run_async(insert, [0, 1])
        await cql.run_async(f"DELETE FROM {ks}.test WHERE pk = 1")
        with pytest.raises(WriteFailure, match=rejection):
            await cql.run_async(f"DELETE FROM {ks}.test WHERE pk = 3000")
        assert await metric("logstor_writes_rejected_memory") == 2
        assert await metric("logstor_writes_rejected_space") == 0
        # The shard logs one warning when it goes above the level, and none for each rejected write.
        assert len(await log.grep("Rejecting writes of new keys", from_mark=rejecting_mark)) == 1
        assert not await log.grep("Failed to apply mutation", from_mark=rejecting_mark)

        # A level of 1 turns the check off, and the node accepts new keys again at once.
        await set_level(1.0)
        await cql.run_async(insert, [1000, 0])
        await log.wait_for("Accepting writes of new keys again", from_mark=rejecting_mark, timeout=60)

        # The node measures its logstor memory at a fixed interval. Write new keys until their
        # index entries alone take 192 KiB. The index takes at least twice the entries with its
        # tree, so a limit of 192 KiB under the logstor memory is above the memory that the node
        # had before these keys, and above the memory that it has after a truncate. Both hold
        # also when the buffer pools of the node add or free one buffer of 128 KiB.
        next_pk = 10000
        keys_in_batch = 500
        while await metric("memory_logstor_index_entries_bytes") < 192 * 1024:
            await asyncio.gather(*[cql.run_async(insert, [pk, 0]) for pk in range(next_pk, next_pk + keys_in_batch)])
            next_pk += keys_in_batch
        await set_level((await metric("memory_logstor_bytes") - 192 * 1024) / total_memory)

        async def write_new_key() -> bool:
            nonlocal next_pk
            next_pk += 1
            try:
                await cql.run_async(insert, [next_pk, 0])
            except WriteFailure as failure:
                assert "logstor memory at" in str(failure), str(failure)
                return False
            return True

        async def new_key_rejected() -> bool | None:
            return None if await write_new_key() else True
        await wait_for(new_key_rejected, time.time() + 60)

        # The truncate measures the logstor memory, so the first write after it passes.
        await cql.run_async(f"TRUNCATE {ks}.test")
        assert await write_new_key()


# A level this low is under the live records and under the logstor memory of a node that has a
# logstor table with keys.
lowest_level = "0.000000001"


async def test_restarted_node_has_its_stored_space_level_at_recovery(manager: ScyllaClusterManager):
    """
    Check a node that restarts with a space level in cluster config that is under the live records
    on its disk: the node has the stored level when logstor recovery ends. So the node logs the
    warning of recovery, and it rejects a new key at its first write with no second warning.
    With the default level, the records of this test are far under the limit.
    """
    server = await manager.server_add(cmdline=['--smp=1'])
    cql = manager.get_cql()
    host_id = await manager.get_host_id(server.server_id)
    log = await manager.server_open_log(server.server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, 0)") for pk in range(100)])
        await cql.run_async(f"ALTER NODE {host_id} WITH logstor_critical_disk_utilization_level = {lowest_level}")

        await manager.server_stop_gracefully(server.server_id)
        # The node already logged its warnings for the level before it stopped, so the test reads
        # only the log of the new start.
        mark = await log.mark()
        await manager.server_start(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        await log.wait_for("Live records take .* after recovery", from_mark=mark, timeout=60)

        with pytest.raises(WriteFailure, match=f"{host_id} \\(CRITICAL_DISK_UTILIZATION\\)") as failure:
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (1000, 0)")
        assert "logstor store at" in str(failure.value), str(failure.value)
        # An overwrite with a record of the same size adds no live records, so it passes.
        await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (0, 1)")
        # The warning of recovery is the one warning of the shard for its rejections.
        assert not await log.grep("Rejecting writes, because", from_mark=mark)


async def test_restarted_node_has_its_memory_usage_before_logstor_starts(manager: ScyllaClusterManager):
    """
    Check a node that restarts with a memory level in cluster config that is under its logstor
    memory: the node has the stored level before logstor recovery, and it gives the write admission
    its logstor memory when recovery ends, not only at the first periodic measurement. So the node
    logs the warning before logstor starts, which is before the node can receive a write.
    """
    server = await manager.server_add(cmdline=['--smp=1'])
    cql = manager.get_cql()
    host_id = await manager.get_host_id(server.server_id)
    log = await manager.server_open_log(server.server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, 0)") for pk in range(100)])
        await cql.run_async(f"ALTER NODE {host_id} WITH logstor_critical_memory_utilization_level = {lowest_level}")

        await manager.server_stop_gracefully(server.server_id)
        # The node already logged its warnings for the level before it stopped, so the test reads
        # only the log of the new start.
        mark = await log.mark()
        await manager.server_start(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        warned, _ = await log.wait_for("Rejecting writes of new keys", from_mark=mark, timeout=60)
        started, _ = await log.wait_for("Starting logstor", from_mark=mark, timeout=60)
        assert warned < started, "the node logged the warning of the memory level only after logstor started"

        with pytest.raises(WriteFailure, match=f"{host_id} \\(CRITICAL_DISK_UTILIZATION\\)") as failure:
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (1000, 0)")
        assert "logstor memory at" in str(failure.value), str(failure.value)
        # An overwrite adds no key to the index, so it passes.
        await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (0, 1)")
