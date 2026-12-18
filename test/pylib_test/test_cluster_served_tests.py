#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for what EmptyCluster does with a ScyllaCluster that serves several tests one after another.

mark_test_start() and mark_test_end() mark each test in the server logs and keep the cluster's history, and a later
test answers for its own part of the logs and of the IO only.
"""

import pathlib
from collections.abc import AsyncIterator

import pytest

from test.cluster.cluster_specs import EmptyCluster
from test.pylib.internal_types import SeastarIOMetricName
from test.pylib.scylla_cluster import ScyllaCluster
from test.pylib.testpy_logs import gather_related_logs
from test.pylib_test._cluster import make_cluster
from test.pylib_test._stub_cluster import StandInServer


@pytest.fixture
async def cluster(tmp_path: pathlib.Path) -> AsyncIterator[tuple[ScyllaCluster, StandInServer, StandInServer]]:
    """A running cluster with two running stand-in servers, whose IO totals are the sum of the servers' `io`."""

    cluster = make_cluster(tmp_path)
    servers = [StandInServer(server_id, tmp_path / f"scylla-{server_id}.log") for server_id in (1, 2)]
    cluster.running.update({server.server_id: server for server in servers})

    async def scrape_seastar_io() -> dict[str, int]:
        return dict.fromkeys(SeastarIOMetricName, sum(server.io for server in cluster.running.values()))

    cluster.seastar_io = scrape_seastar_io
    try:
        async with cluster.run_in_thread():
            yield cluster, *servers
    finally:
        await cluster.recycle()


@pytest.fixture
def spec() -> EmptyCluster:
    return EmptyCluster()


async def end_test(spec: EmptyCluster, cluster: ScyllaCluster, success: bool, gather_io: bool = False) -> dict[str, int] | None:
    """The end of a test, as finish_test() does it; returns the test's IO totals."""

    seastar_io = spec.io_of_test(await cluster.seastar_io()) if gather_io else None
    await spec.mark_test_end(cluster, success)
    return seastar_io


async def test_tests_are_marked_in_the_server_logs(cluster, spec) -> None:
    """Each test between mark_test_start() and mark_test_end() is marked in the server logs.

    A test with no mark_test_start(), as on a cluster of its own, is not.
    """
    cluster, first, second = cluster

    await end_test(spec, cluster, success=True)
    assert first.log_filename.read_text() == ""

    await spec.mark_test_start(cluster, "test_a", gather_io=True)
    first.log("a line of test_a")
    await end_test(spec, cluster, success=True)
    await spec.mark_test_start(cluster, "test_b", gather_io=True)
    await end_test(spec, cluster, success=False)

    assert first.log_filename.read_text().splitlines() == [
        "------ Starting test test_a ------",
        "a line of test_a",
        "------ Ending test test_a ------",
        "------ Starting test test_b ------",
        "------ Ending test test_b ------",
    ]
    assert second.log_filename.read_text().splitlines() == [
        "------ Starting test test_a ------",
        "------ Ending test test_a ------",
        "------ Starting test test_b ------",
        "------ Ending test test_b ------",
    ]


async def test_a_later_test_answers_for_its_own_part_of_the_logs(cluster, spec) -> None:
    """The first test's log check covers what was logged while the cluster was set up; a later test's only what was logged since it started.

    What was logged between the two tests can be checked on its own, on a server stopped meanwhile too.
    """
    cluster, first, second = cluster
    error = "ERROR 2026-01-01 00:00:00,000 [shard 0:main] test - failure during {}\n"

    async def errors() -> dict[int, list[str]]:
        found = await cluster.check_all_errors(all_errors=True)
        return {server.server_id: server_errors["error"] for server, server_errors in found.items()}

    first.log(error.format("setup").rstrip())
    await spec.mark_test_start(cluster, "test_a", gather_io=True)
    first.log(error.format("test_a").rstrip())
    assert await errors() == {first.server_id: [error.format("setup"), error.format("test_a")]}
    await end_test(spec, cluster, success=False)

    cluster.stopped[second.server_id] = cluster.running.pop(second.server_id)
    first.log(error.format("the time between").rstrip())
    second.log(error.format("the time between").rstrip())
    assert await errors() == {first.server_id: [error.format("the time between")],
                              second.server_id: [error.format("the time between")]}

    await spec.mark_test_start(cluster, "test_b", gather_io=True)
    first.log(error.format("test_b").rstrip())
    assert await errors() == {first.server_id: [error.format("test_b")]}


async def test_a_later_test_answers_for_its_own_io(cluster, spec) -> None:
    """The first test's IO totals are the cluster's since it started; a later test's are what was added since that test started, and never negative."""

    cluster, first, second = cluster

    async def io_of_test(name: str, first_io: int) -> set[int]:
        await spec.mark_test_start(cluster, name, gather_io=True)
        first.io = first_io
        return set((await end_test(spec, cluster, success=True, gather_io=True)).values())

    first.io, second.io = 5, 7
    assert await io_of_test("test_a", first_io=6) == {13}
    assert await io_of_test("test_b", first_io=10) == {4}

    # A restarted server's counters start again from zero.
    assert await io_of_test("test_c", first_io=0) == {0}


async def test_history_of_the_tests_served(cluster, spec, tmp_path: pathlib.Path) -> None:
    """The history has every test with its outcome and where the server logs stood when it started.

    It goes into a failed test's directory with the server logs once the cluster has served more than one test.
    """
    cluster, first, _ = cluster
    failed_test_dir = tmp_path / "failed_test"
    failed_test_dir.mkdir()

    await spec.mark_test_start(cluster, "test_a", gather_io=True)
    await gather_related_logs(cluster, failed_test_dir)
    assert sorted(path.name for path in failed_test_dir.iterdir()) == ["scylla-1.log", "scylla-2.log"]

    first.log("a line of test_a")
    await end_test(spec, cluster, success=True)
    await spec.mark_test_start(cluster, "test_b", gather_io=True)
    await end_test(spec, cluster, success=False)
    await spec.mark_test_start(cluster, "test_c", gather_io=True)
    await gather_related_logs(cluster, failed_test_dir)

    # The size of the two markers of a test with a name as long as these.
    markers = len("------ Starting test test_a ------\n------ Ending test test_a ------\n")
    line = len("a line of test_a\n")
    assert (failed_test_dir / "cluster_history.txt").read_text().splitlines() == [
        f"Cluster {cluster.name} served these tests, oldest first.",
        "With each: where its part of every server's log starts.",
        "test_a: succeeded (server 1: 0, server 2: 0)",
        f"test_b: failed (server 1: {markers + line}, server 2: {markers})",
        f"test_c: running (server 1: {2 * markers + line}, server 2: {2 * markers})",
    ]


async def test_log_patterns_a_test_ignores_are_its_own(cluster, spec) -> None:
    """The log patterns a test adds to those to ignore are dropped after it: the check between two tests, and the next test, ignore only the cluster's own."""

    cluster, _, _ = cluster
    cluster.ignore_log_patterns.append("since the setup")
    cluster.ignore_cores_log_patterns.append("cores since the setup")

    await spec.mark_test_start(cluster, "test_a", gather_io=True)
    cluster.ignore_log_patterns.append("in test_a")
    cluster.ignore_cores_log_patterns.append("cores in test_a")
    await end_test(spec, cluster, success=True)

    assert cluster.ignore_log_patterns == ["since the setup"]
    assert cluster.ignore_cores_log_patterns == ["cores since the setup"]
