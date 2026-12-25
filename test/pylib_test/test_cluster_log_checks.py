#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for ScyllaCluster.check_all_errors(): it looks only at what a server logged after its log savepoint.

A test on a cluster which served other tests before is thus not blamed for their errors.
"""

import pathlib
from collections.abc import AsyncIterator

import pytest

from test.pylib.scylla_cluster import ScyllaCluster
from test.pylib_test._cluster import make_cluster
from test.pylib_test._stub_cluster import StandInServer


@pytest.fixture
async def cluster(tmp_path: pathlib.Path) -> AsyncIterator[tuple[ScyllaCluster, StandInServer]]:
    """A running cluster with one running stand-in server."""

    cluster = make_cluster(tmp_path)
    server = StandInServer(1, tmp_path / "scylla-1.log")
    cluster.running[server.server_id] = server
    try:
        async with cluster.run_in_thread():
            yield cluster, server
    finally:
        await cluster.recycle()


def failure(name: str) -> list[str]:
    """The log lines of an error, a failed assertion and its backtrace."""

    return [
        f"ERROR 2026-01-01 00:00:00,000 [shard 0:main] test - {name} error",
        f"scylla: test.cc:1: Assertion `{name}' failed.",
        "Backtrace:",
        f"  0x{name}",
        "INFO  2026-01-01 00:00:00,000 [shard 0:main] test - going on",
    ]


@pytest.mark.parametrize("savepoint", [True, False])
async def test_errors_logged_before_the_savepoint_are_not_reported(cluster, savepoint: bool) -> None:
    """With a savepoint taken between two failures only the later one is reported; without one, both are."""

    cluster, server = cluster
    server.log(*failure("earlier"))
    if savepoint:
        cluster.take_log_savepoint()
    server.log(*failure("later"))

    [found] = (await cluster.check_all_errors(all_errors=True)).values()

    reported = ["later"] if savepoint else ["earlier", "later"]
    assert found["critical"] == [f"scylla: test.cc:1: Assertion `{name}' failed.\n" for name in reported]
    assert found["backtraces"] == [f"Backtrace:\n  0x{name}\n" for name in reported]
    assert found["error"] == [f"ERROR 2026-01-01 00:00:00,000 [shard 0:main] test - {name} error\n" for name in reported]


@pytest.mark.parametrize("savepoint", [True, False])
async def test_core_ignoring_message_before_the_savepoint_does_not_count(cluster, savepoint: bool) -> None:
    """A message that excuses an abort excuses it only when logged after the savepoint."""

    cluster, server = cluster
    cluster.ignore_cores_log_patterns.append("expected to crash")
    server.log("INFO  2026-01-01 00:00:00,000 [shard 0:main] test - expected to crash")
    if savepoint:
        cluster.take_log_savepoint()
    server.log("Aborting on shard 0, in scheduling group main.")

    errors = await cluster.check_all_errors()

    assert [found.get("critical") for found in errors.values()] == \
        ([["Aborting on shard 0, in scheduling group main.\n"]] if savepoint else [])
