#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for CgroupMonitor's per-test cgroup memory rows."""

import sqlite3

import pytest

from test import HOST_ID
from test.pylib.db.model import HostInfo, Test as RecordedTest
from test.pylib.db.writer import CGROUP_MEMORY_METRICS_TABLE, DEFAULT_DB_NAME, HOST_INFO_TABLE, TESTS_TABLE, SQLiteWriter
from test.pylib.resource_gather import CgroupMonitor


@pytest.fixture
def monitor_env(tmp_path):
    """A fake cgroup directory and a metrics database holding two recorded tests."""
    cgroup = tmp_path / "cgroup"
    cgroup.mkdir()
    (cgroup / "memory.current").write_text("12345\n")
    db_path = tmp_path / DEFAULT_DB_NAME
    writer = SQLiteWriter(db_path)
    writer.write_row(HostInfo(host_id=HOST_ID, cpu_model='test', cpu_cores=1, ram_bytes=1), HOST_INFO_TABLE)
    test_ids = [
        writer.write_row(
            RecordedTest(host_id=HOST_ID, architecture='x86_64', path='p', file='f', mode='dev', run_id=1, test_name=f't{i}'),
            TESTS_TABLE)
        for i in range(2)
    ]
    writer.close()
    return cgroup, db_path, test_ids


@pytest.fixture
def make_monitor(monitor_env):
    """Factory for monitors; all are shut down on teardown even if the test fails.

    The tick interval is huge so only start()/stop() samples exist and row counts are exact.
    """
    cgroup, db_path, _ = monitor_env
    monitors = []

    def make() -> CgroupMonitor:
        monitor = CgroupMonitor(cgroup, db_path, sample_interval=3600.0)
        monitors.append(monitor)
        return monitor

    yield make
    for monitor in monitors:
        monitor.shutdown()


def rows_per_test(db_path) -> dict[int, int]:
    connection = sqlite3.connect(db_path)
    try:
        return dict(connection.execute(f'SELECT test_id, COUNT(*) FROM {CGROUP_MEMORY_METRICS_TABLE} GROUP BY test_id'))
    finally:
        connection.close()


def test_a_test_shorter_than_the_interval_still_gets_rows(monitor_env, make_monitor):
    """start() and stop() each sample, so a test far shorter than SAMPLE_INTERVAL is recorded."""
    _, db_path, (test_id, _) = monitor_env
    monitor = make_monitor()
    monitor.start(test_id)
    monitor.stop()
    monitor.shutdown()
    assert rows_per_test(db_path) == {test_id: 2}


def test_rows_are_written_by_the_time_stop_returns(monitor_env, make_monitor):
    """stop() flushes synchronously, so the last test keeps its rows even if shutdown() never runs."""
    _, db_path, (first, second) = monitor_env
    monitor = make_monitor()
    monitor.start(first)
    monitor.stop()
    monitor.start(second)
    monitor.stop()
    assert rows_per_test(db_path) == {first: 2, second: 2}


def test_stop_after_shutdown_drops_rows_instead_of_queueing(monitor_env, make_monitor):
    """With the sampler thread gone nothing can write, so stop() clears the queue rather than letting it grow."""
    _, db_path, (test_id, _) = monitor_env
    monitor = make_monitor()
    monitor.shutdown()
    monitor.start(test_id)
    monitor.stop()
    assert monitor._pending == []  # no public view of the queue
    assert rows_per_test(db_path) == {}


def test_no_rows_without_an_active_test(monitor_env, make_monitor):
    """A stop() with no test running records nothing."""
    _, db_path, _ = monitor_env
    monitor = make_monitor()
    monitor.stop()
    monitor.shutdown()
    assert rows_per_test(db_path) == {}
