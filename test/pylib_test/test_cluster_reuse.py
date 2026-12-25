#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for the tests that use manager and share a cluster: when it goes on to the next test, and when it stops.

The test modules below run in one session against test/cluster's real fixtures and the cluster plugin, with stub
clusters.  The clusters of a session are named cluster1, cluster2 and so on, in the order they are created.
"""

import pathlib
import textwrap

import pytest

from test.pylib_test._cluster_harness import HarnessRun, run_with_cluster_fixtures

# What every test module starts with: TwoNodes, a module's cluster.  Its recycle() records the test it follows, with
# the test's outcome, and runs the steps that the test left in `cluster.after_test`.
PREAMBLE = textwrap.dedent("""\
    import pytest

    from test.cluster.cluster_specs import EmptyCluster, use_cluster
    from test.pylib_test._stub_cluster import record_event


    class TwoNodes(EmptyCluster):
        scope = "module"

        async def setup(self, cluster):
            await cluster.servers_add(2)
            cluster.ignore_log_patterns.append("ignored since the setup")
            cluster.after_test = []

        async def recycle(self, cluster):
            last = cluster.history[-1]
            record_event(f"{cluster.name} restored after {last.name.split('::')[-1]} {last.outcome}")
            steps, cluster.after_test = cluster.after_test, []
            for step in steps:
                step(cluster)


    pytestmark = use_cluster(TwoNodes)
    """)

SHARE = """
    async def test_first(manager):
        manager.ignore_log_patterns.append("ignored by test_first")


    async def test_second(manager):
        record_event(f"ignore_log_patterns: {manager.ignore_log_patterns}")


    def test_sync(manager):
        record_event(f"servers: {len(manager.servers)}")


    async def test_last(manager):
        record_event("history: " + ", ".join(f"{test.name} {test.outcome}" for test in manager.history))
    """

# Each test that leaves its cluster not reusable is followed by one that shows which cluster comes next.
KEEP = """
    async def test_fails(manager):
        assert False, "deliberate failure"


    async def test_after_a_failure(manager):
        pass


    @pytest.mark.xfail
    async def test_xfails(manager):
        assert False, "expected failure"


    async def test_after_an_xfail(manager):
        pass


    @pytest.fixture
    def broken():
        raise RuntimeError("deliberate setup failure")


    async def test_setup_error(manager, broken):
        pass


    async def test_after_a_setup_error(manager):
        pass


    async def test_logs_an_error(manager):
        [server, _] = await manager.running_servers()
        manager.found_errors = {server: {"error": ["ERROR something\\n"], "log": "1.log"}}


    async def test_after_a_logged_error(manager):
        pass


    async def test_recycle_raises(manager):
        def fail(cluster):
            raise RuntimeError("deliberate recycle failure")

        manager.after_test.append(fail)


    async def test_after_the_recycle_raised(manager):
        pass


    async def test_server_dies_after_it(manager):
        manager.after_test.append(lambda cluster: cluster.dead.add(1))


    async def test_after_the_death(manager):
        pass


    async def test_after_the_failed_setup(manager):
        manager.after_test.append(lambda cluster: cluster.dead.add(1))


    @pytest.mark.xfail
    async def test_xfails_in_its_setup(manager):
        pass


    async def test_after_the_xfailed_setup(manager):
        pass


    @pytest.mark.xfail
    async def test_xfails_in_a_fixture(manager, broken):
        pass


    async def test_after_the_xfailed_fixture(manager):
        [server, _] = await manager.running_servers()
        manager.after_test.append(lambda cluster: cluster.found_errors.update({server: {"critical": ["Assertion `late' failed\\n"], "log": "1.log"}}))


    async def test_after_a_late_critical_error(manager):
        pass
    """

# On clusters whose recycle() is EmptyCluster's own.  Each test that leaves something is followed by one that leaves nothing.
LEFTOVERS = """
    import pytest

    from test.cluster.cluster_specs import EmptyCluster, use_cluster


    class TwoNodes(EmptyCluster):
        scope = "module"

        async def setup(self, cluster):
            await cluster.servers_add(2)
            cluster.api.injections["127.0.0.1"] = ["enabled_at_startup"]


    pytestmark = use_cluster(TwoNodes)


    async def test_clean(manager):
        pass


    async def test_leaves_keyspace(manager):
        manager.servers[1].control_connection.keyspaces.append("ks")


    async def test_after_keyspace(manager):
        pass


    async def test_leaves_injection(manager):
        manager.api.injections["127.0.0.2"] = ["stop_here"]


    async def test_after_injection(manager):
        pass


    async def test_leaves_config(manager):
        manager.servers[2].control_connection.config["cache"] = "false"


    async def test_after_config(manager):
        pass


    async def test_leaves_balancing(manager):
        manager.servers[1].control_connection.tablet_balancing_enabled = False


    async def test_after_balancing(manager):
        pass


    async def test_leaves_dead_server(manager):
        manager.dead.add(2)


    async def test_after_dead_server(manager):
        pass


    async def test_leaves_new_server(manager):
        await manager.servers_add(1)


    async def test_after_new_server(manager):
        pass


    @use_cluster(EmptyCluster)
    async def test_on_its_own_cluster(manager):
        await manager.servers_add(1)
        manager.servers[1].control_connection.keyspaces.append("ks")
        manager.dead.add(1)
    """

IO = """
    async def test_first_io(manager):
        pass


    async def test_second_io(manager):
        await manager.servers_add(1)
    """


@pytest.fixture(scope="module")
def run(tmp_path_factory: pytest.TempPathFactory) -> HarnessRun:
    return run_with_cluster_fixtures(tmp_path_factory.mktemp("reuse"), "test_share.py", "test_keep.py",
                                     test_share=PREAMBLE + textwrap.dedent(SHARE), test_keep=PREAMBLE + textwrap.dedent(KEEP))


def life(run: HarnessRun, test: str) -> list[str]:
    """What became of clusters while the test ran, and what the test recorded: the events but the stub's calls on a living cluster."""

    calls = ("thread", "servers_add(", "driver_", "check_all_errors(", "drain_operations", "server_open_log(")
    return [event for event in run.events(test) if not event.startswith("seastar_io") and not event.split(" ", 1)[-1].startswith(calls)]


def test_tests_of_a_module_share_its_cluster(run: HarnessRun) -> None:
    """The tests that ask for a module's cluster share one, a sync test included, and recycle() follows each of them.

    Each test starts with the log patterns of the setup, and the cluster's history has the tests in order.
    """
    assert [run.outcomes(test) for test in ("test_first", "test_second", "test_sync", "test_last")] == [["PASSED"]] * 4
    assert life(run, "test_first") == ["cluster1 created for test_share", "cluster1 restored after test_first succeeded"]
    assert life(run, "test_second") == ["ignore_log_patterns: ['ignored since the setup']", "cluster1 restored after test_second succeeded"]
    assert life(run, "test_sync") == ["servers: 2", "cluster1 restored after test_sync succeeded"]
    assert life(run, "test_last") == [
        "history: test_share::test_first succeeded, test_share::test_second succeeded, test_share::test_sync succeeded, test_share::test_last running",
        "cluster1 restored after test_last succeeded",
        "cluster1 recycled",
    ]


@pytest.mark.parametrize(
    "test, outcomes, after, cluster",
    [
        ("test_fails", ["FAILED"], "test_after_a_failure", 2),
        ("test_xfails", ["XFAIL"], "test_after_an_xfail", 3),
        ("test_setup_error", ["ERROR"], "test_after_a_setup_error", 4),
        ("test_logs_an_error", ["PASSED", "ERROR"], "test_after_a_logged_error", 5),
        ("test_xfails_in_a_fixture", ["XFAIL"], "test_after_the_xfailed_fixture", 9),
    ],
)
def test_test_that_did_not_end_clean_stops_its_cluster(run: HarnessRun, test: str, outcomes: list[str], after: str, cluster: int) -> None:
    """A test that failed, in its setup or its checks too, or failed as expected, in its setup too, stops its cluster without recycle().

    The next test gets a new cluster and is not skipped.
    """
    assert run.outcomes(test) == outcomes
    assert life(run, test)[-1] == f"cluster{cluster} recycled"
    assert run.outcomes(after) == ["PASSED"]
    assert life(run, after) == [f"cluster{cluster + 1} created for test_keep", f"cluster{cluster + 1} restored after {after} succeeded"]


def test_recycle_that_raises_fails_its_test_and_stops_the_cluster(run: HarnessRun) -> None:
    """A recycle() that raises fails the teardown of the test that it follows, and the next test gets a new cluster."""

    assert run.outcomes("test_recycle_raises") == ["PASSED", "ERROR"]
    assert "RuntimeError: deliberate recycle failure" in run.output
    assert life(run, "test_recycle_raises") == ["cluster6 restored after test_recycle_raises succeeded", "cluster6 recycled"]
    assert run.outcomes("test_after_the_recycle_raised") == ["PASSED"]
    assert life(run, "test_after_the_recycle_raised")[0] == "cluster7 created for test_keep"


def test_server_that_died_between_two_tests_fails_the_next_one(run: HarnessRun) -> None:
    """A server that died after a test ended fails the next test in its setup; the test after that gets a new cluster."""

    assert run.outcomes("test_server_dies_after_it") == ["PASSED"]
    assert run.outcomes("test_after_the_death") == ["ERROR"]
    assert "cluster cluster7 crashed or logged errors after test_server_dies_after_it ended: server 1 died" in run.output
    assert life(run, "test_after_the_death") == ["cluster7 recycled"]
    assert run.outcomes("test_after_the_failed_setup") == ["PASSED"]
    assert life(run, "test_after_the_failed_setup")[0] == "cluster8 created for test_keep"


def test_setup_that_failed_as_expected_stops_the_cluster(run: HarnessRun) -> None:
    """A test that is expected to fail, and fails in its setup on a cluster that crashed, stops the cluster too."""

    assert run.outcomes("test_xfails_in_its_setup") == ["XFAIL"]
    assert life(run, "test_xfails_in_its_setup") == ["cluster8 recycled"]
    assert run.outcomes("test_after_the_xfailed_setup") == ["PASSED"]
    assert life(run, "test_after_the_xfailed_setup")[0] == "cluster9 created for test_keep"


def test_critical_error_logged_between_two_tests_fails_the_next_one(run: HarnessRun) -> None:
    """A critical error that a server logged after a test ended fails the next test in its setup."""

    assert run.outcomes("test_after_a_late_critical_error") == ["ERROR"]
    assert ("cluster cluster10 crashed or logged errors after test_after_the_xfailed_fixture ended:"
            " server 1 logged Assertion `late' failed (log: 1.log)") in run.output
    assert life(run, "test_after_a_late_critical_error") == ["cluster10 recycled"]


@pytest.fixture(scope="module")
def leftovers(tmp_path_factory: pytest.TempPathFactory) -> HarnessRun:
    return run_with_cluster_fixtures(tmp_path_factory.mktemp("leftovers"), test_leftovers=LEFTOVERS)


@pytest.mark.parametrize(
    "what, cluster, message",
    [
        ("keyspace", 1, "keyspaces left: ['ks']"),
        ("injection", 2, "error injections left: ['stop_here on server 2']"),
        ("config", 3, "config values left: ['cache=false on server 2']; config values gone: ['cache=true on server 2']"),
        ("balancing", 4, "disabled features left: ['tablet balancing']"),
        ("dead_server", 5, "servers left: ['server 2 (down)']; servers gone: ['server 2']"),
        ("new_server", 6, "servers left: ['server 3']"),
    ],
)
def test_test_that_leaves_something_on_a_shared_cluster_fails(leftovers: HarnessRun, what: str, cluster: int, message: str) -> None:
    """The test that left it fails in its teardown with what it left, and the next test gets a new cluster."""

    assert leftovers.outcomes(f"test_leaves_{what}") == ["PASSED", "ERROR"]
    assert (f"RuntimeError: test_leftovers::test_leaves_{what} must leave the cluster that it shares as it found it: {message}\n") in leftovers.output
    assert life(leftovers, f"test_leaves_{what}") == [f"cluster{cluster} recycled"]
    assert leftovers.outcomes(f"test_after_{what}") == ["PASSED"]
    assert life(leftovers, f"test_after_{what}")[0] == f"cluster{cluster + 1} created for test_leftovers"


def test_test_that_leaves_nothing_on_a_shared_cluster_passes(leftovers: HarnessRun) -> None:
    """What the cluster had after its setup is not the test's.  A test with a cluster of its own can leave anything."""

    assert leftovers.outcomes("test_clean") == ["PASSED"]
    assert life(leftovers, "test_clean") == ["cluster1 created for test_leftovers"]
    assert leftovers.outcomes("test_on_its_own_cluster") == ["PASSED"]


def test_each_test_on_a_shared_cluster_reports_its_own_io(tmp_path: pathlib.Path) -> None:
    """Under --gather-metrics the first test reports the cluster's IO since it started, and a later test only what it added."""

    run = run_with_cluster_fixtures(tmp_path, "--gather-metrics", test_io=PREAMBLE + textwrap.dedent(IO))

    assert [event for event in run.events("test_first_io") if event.startswith("seastar_io")] == ["seastar_io: {'io_queue_total_operations': 2}"]
    assert [event for event in run.events("test_second_io") if event.startswith("seastar_io")] == ["seastar_io: {'io_queue_total_operations': 1}"]
