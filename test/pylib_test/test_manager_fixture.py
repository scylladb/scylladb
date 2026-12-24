#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for what test/cluster's manager fixture does around a test: its calls on the cluster in order, its verdict and a failed test's files."""

import pytest

from test.pylib_test._cluster_harness import HarnessRun, run_with_cluster_fixtures


@pytest.fixture(scope="module")
def run(tmp_path_factory: pytest.TempPathFactory) -> HarnessRun:
    """One session with a test per scenario; each gets a cluster of its own, numbered in the order below."""

    return run_with_cluster_fixtures(tmp_path_factory.mktemp("manager"),
                                     test_mod="""\
        async def test_ok(manager):
            await manager.servers_add(2)

        async def test_fails(manager):
            await manager.servers_add(1)
            assert False, "deliberate failure"

        async def test_found_errors(manager):
            first, second = await manager.servers_add(2)
            manager.found_errors = {
                first: {"critical": ["Assertion `x' failed\\n"], "backtraces": ["Backtrace:\\n  0x1\\n"], "log": "1.log"},
                second: {"error": ["ERROR something\\n"], "cores": ["a.core"], "log": "2.log"},
            }

        async def test_leak(manager):
            await manager.servers_add(1)
            manager.leak = "tasks leakage found"

        async def test_fails_with_errors(manager):
            [server] = await manager.servers_add(1)
            manager.found_errors = {server: {"error": ["ERROR something\\n"], "log": "1.log"}}
            assert False, "deliberate failure"

        async def test_driver_close_fails(manager):
            manager.driver_close_error = RuntimeError("deliberate close failure")

        async def test_cleanups(manager, scylla_cluster_teardowns):
            from test.pylib_test._stub_cluster import record_event

            scylla_cluster_teardowns.append(lambda: record_event("first cleanup"))
            scylla_cluster_teardowns.append(lambda: record_event("second cleanup"))

        async def test_server_exits(manager):
            await manager.servers_add(1)
            manager.servers[1].cmd.returncode = 1
        """)


def files(run: HarnessRun, test: str) -> list[str]:
    return sorted(path.name for path in (run.failed_test_dir / test).iterdir())


def test_passing_test(run: HarnessRun) -> None:
    """A passing test's cluster is checked for errors, drained and recycled, in that order, and leaves no files."""

    assert run.outcomes("test_ok") == ["PASSED"]
    assert run.events("test_ok") == [
        "cluster1 created for test_mod::test_ok",
        "cluster1 thread started",
        "cluster1 servers_add(2)",
        "cluster1 check_all_errors(all_errors=False)",
        "cluster1 driver_close",
        "cluster1 drain_operations",
        "cluster1 thread stopped",
        "cluster1 recycled",
        "seastar_io: None",
    ]
    assert not (run.failed_test_dir / "test_ok").exists()


def test_failed_test(run: HarnessRun) -> None:
    """A failed test's server logs are gathered while the cluster still runs, and what it left running is not drained."""

    assert run.outcomes("test_fails") == ["FAILED"]
    assert run.events("test_fails") == [
        "cluster2 created for test_mod::test_fails",
        "cluster2 thread started",
        "cluster2 servers_add(1)",
        "cluster2 check_all_errors(all_errors=False)",
        "cluster2 server_open_log(1)",
        "cluster2 driver_close",
        "cluster2 thread stopped",
        "cluster2 recycled",
        "seastar_io: None",
    ]
    assert files(run, "test_fails") == ["cluster2-server1.log", "stacktrace.txt"]
    assert "deliberate failure" in (run.failed_test_dir / "test_fails" / "stacktrace.txt").read_text()


def test_errors_found_in_the_logs_fail_a_passing_test(run: HarnessRun) -> None:
    """Errors in the server logs fail a passing test's teardown, with a line per server and finding, and are saved with the backtraces next to the logs."""

    assert run.outcomes("test_found_errors") == ["PASSED", "ERROR"]
    assert run.events("test_found_errors") == [
        "cluster3 created for test_mod::test_found_errors",
        "cluster3 thread started",
        "cluster3 servers_add(2)",
        "cluster3 check_all_errors(all_errors=False)",
        "cluster3 server_open_log(1)",
        "cluster3 server_open_log(2)",
        "cluster3 driver_close",
        "cluster3 drain_operations",
        "cluster3 thread stopped",
        "cluster3 recycled",
        "seastar_io: None",
    ]
    report = [
        "Server 1: found 1 critical error(s), 1 backtrace(s) (log: 1.log)",
        "  Assertion `x' failed",
        "  1 backtrace(s) saved in scylla-1-backtraces.txt",
        "Server 2: found 1 error(s), 1 core(s): a.core (log: 2.log)",
        "  ERROR something",
    ]
    failed_test_dir = run.failed_test_dir / "test_found_errors"
    assert files(run, "test_found_errors") == ["cluster3-server1.log", "cluster3-server2.log", "found_errors.txt",
                                               "scylla-1-backtraces.txt", "stacktrace.txt"]
    assert (failed_test_dir / "found_errors.txt").read_text().splitlines() == report
    assert (failed_test_dir / "scylla-1-backtraces.txt").read_text() == \
        "Backtrace:\n  0x1\n\n\ndecoded Backtrace:\n  0x1\n\n\n"
    stacktrace = (failed_test_dir / "stacktrace.txt").read_text()
    assert stacktrace.startswith("----- teardown -----\n")
    assert all(line in stacktrace for line in report)


def test_leaked_operations_fail_a_passing_test(run: HarnessRun) -> None:
    """Operations a passing test left running fail its teardown, and the logs are gathered then."""

    assert run.outcomes("test_leak") == ["PASSED", "ERROR"]
    assert run.events("test_leak") == [
        "cluster4 created for test_mod::test_leak",
        "cluster4 thread started",
        "cluster4 servers_add(1)",
        "cluster4 check_all_errors(all_errors=False)",
        "cluster4 driver_close",
        "cluster4 drain_operations",
        "cluster4 server_open_log(1)",
        "cluster4 thread stopped",
        "cluster4 recycled",
        "seastar_io: None",
    ]
    assert files(run, "test_leak") == ["cluster4-server1.log", "stacktrace.txt"]
    assert "test case test_leak left unfinished tasks on the cluster manager: tasks leakage found" in \
        (run.failed_test_dir / "test_leak" / "stacktrace.txt").read_text()


def test_errors_found_in_the_logs_of_a_failed_test(run: HarnessRun) -> None:
    """A failed test is not failed again for the errors in its logs; they are saved all the same."""

    assert run.outcomes("test_fails_with_errors") == ["FAILED"]
    assert run.events("test_fails_with_errors") == [
        "cluster5 created for test_mod::test_fails_with_errors",
        "cluster5 thread started",
        "cluster5 servers_add(1)",
        "cluster5 check_all_errors(all_errors=False)",
        "cluster5 server_open_log(1)",
        "cluster5 driver_close",
        "cluster5 thread stopped",
        "cluster5 recycled",
        "seastar_io: None",
    ]
    assert files(run, "test_fails_with_errors") == ["cluster5-server1.log", "found_errors.txt", "stacktrace.txt"]
    assert (run.failed_test_dir / "test_fails_with_errors" / "found_errors.txt").read_text().splitlines() == [
        "Server 1: found 1 error(s) (log: 1.log)",
        "  ERROR something",
    ]


def test_failing_driver_close_does_not_skip_the_drain(run: HarnessRun) -> None:
    """The cluster is drained even when closing the driver fails, which then fails the teardown."""

    assert run.outcomes("test_driver_close_fails") == ["PASSED", "ERROR"]
    assert run.events("test_driver_close_fails") == [
        "cluster6 created for test_mod::test_driver_close_fails",
        "cluster6 thread started",
        "cluster6 check_all_errors(all_errors=False)",
        "cluster6 driver_close",
        "cluster6 drain_operations",
        "cluster6 thread stopped",
        "cluster6 recycled",
        "seastar_io: None",
    ]
    assert "RuntimeError: deliberate close failure" in run.output


def test_driver_connects_as_the_default_superuser(tmp_path_factory: pytest.TempPathFactory) -> None:
    """The driver logs in as cassandra unless the command line names another user, whatever the test's directory."""

    run = run_with_cluster_fixtures(tmp_path_factory.mktemp("manager_auth"),
                                    test_mod="""\
        from test.cluster.cluster_specs import ThreeNodes, use_cluster

        @use_cluster(ThreeNodes)
        async def test_nodes(manager):
            pass
        """)

    assert "cluster1 driver_connect(port=9042, ssl=False, auth=cassandra)" in run.events("test_nodes")


def test_markers_and_command_line_options(tmp_path_factory: pytest.TempPathFactory) -> None:
    """ThreeRacks and ThreeNodes add servers before the driver connects, with the connection options from the command line.

    check_nodes_for_errors widens the log check and --gather-metrics asks for the IO totals.
    """
    run = run_with_cluster_fixtures(
        tmp_path_factory.mktemp("manager_options"),
        "--port=9999",
        "--ssl",
        "--auth_username=tester",
        "--auth_password=secret",
        "--gather-metrics",
        test_mod="""\
            import pytest

            from test.cluster.cluster_specs import ThreeNodes, ThreeRacks, use_cluster

            @use_cluster(ThreeRacks)
            @pytest.mark.check_nodes_for_errors
            async def test_racks(manager):
                pass

            @use_cluster(ThreeNodes)
            async def test_nodes(manager):
                pass
            """)

    assert run.outcomes("test_racks") == run.outcomes("test_nodes") == ["PASSED"]
    assert run.events("test_racks") == [
        "cluster1 created for test_mod::test_racks",
        "cluster1 thread started",
        "cluster1 servers_add(3, auto_rack_dc='dc1')",
        "cluster1 driver_connect(port=9999, ssl=True, auth=tester)",
        "cluster1 check_all_errors(all_errors=True)",
        "cluster1 driver_close",
        "cluster1 drain_operations",
        "cluster1 thread stopped",
        "cluster1 recycled",
        "seastar_io: {'io_queue_total_operations': 3}",
    ]
    assert run.events("test_nodes")[2:5] == [
        "cluster2 servers_add(3)",
        "cluster2 driver_connect(port=9999, ssl=True, auth=tester)",
        "cluster2 check_all_errors(all_errors=False)",
    ]


def test_cluster_without_the_steps_around_a_test_is_refused(tmp_path_factory: pytest.TempPathFactory) -> None:
    """A test file outside test/cluster that doesn't ask for its cluster gets OneNode, which doesn't connect the driver or check the logs."""

    run = run_with_cluster_fixtures(tmp_path_factory.mktemp("manager_wrong_spec"),
                                    test_mod="""\
        from test.cluster_specs import OneNode, use_cluster

        @use_cluster(OneNode)
        async def test_nodes(manager):
            pass
        """)

    assert run.outcomes("test_nodes") == ["ERROR"]
    assert "set e.g. pytestmark = use_cluster(EmptyCluster) in the test file" in run.output
    assert not [event for event in run.all_events if "created" in event]


def test_cleanups_run_after_the_cluster_is_recycled(run: HarnessRun) -> None:
    """The cleanups a test leaves in scylla_cluster_teardowns run once its cluster is recycled, the last one first."""

    assert run.outcomes("test_cleanups") == ["PASSED"]
    assert run.events("test_cleanups")[-4:] == ["cluster7 recycled", "second cleanup", "first cleanup",
                                                "seastar_io: None"]


def test_server_that_exited_on_its_own_does_not_fail_its_test(run: HarnessRun) -> None:
    """The tests of test/cluster stop and crash servers on purpose, so a server's exit status is not an error for them."""

    assert run.outcomes("test_server_exits") == ["PASSED"]


def test_module_fixture_outlives_the_clusters_of_its_tests(tmp_path_factory: pytest.TempPathFactory) -> None:
    """A fixture of the module is set up once, though each test of the module gets a cluster of its own.

    The last cluster stops after the module's fixtures are torn down.
    """

    run = run_with_cluster_fixtures(
        tmp_path_factory.mktemp("module_fixture"),
        test_mod="""\
            import pytest

            from test.pylib_test._stub_cluster import record_event

            @pytest.fixture(scope="module", autouse=True)
            def module_fixture():
                record_event("module fixture set up")
                yield
                record_event("module fixture torn down")

            async def test_1(manager):
                pass

            async def test_2(manager):
                pass
            """)

    assert run.outcomes("test_1") == run.outcomes("test_2") == ["PASSED"]
    assert [event for event in run.all_events if "module fixture" in event or "created" in event or "recycled" in event] == [
        "module fixture set up",
        "cluster1 created for test_mod::test_1",
        "cluster1 recycled",
        "cluster2 created for test_mod::test_2",
        "module fixture torn down",
        "cluster2 recycled",
    ]


def test_harness_ignores_the_pytest_settings_of_its_environment(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> None:
    """A developer's PYTEST_ADDOPTS and colour settings neither end the inner session early nor hide its outcomes."""

    monkeypatch.setenv("PYTEST_ADDOPTS", "-x")
    monkeypatch.setenv("PY_COLORS", "1")
    run = run_with_cluster_fixtures(tmp_path_factory.mktemp("harness_environment"),
                                    test_mod="""\
        def test_fails():
            assert False, "deliberate failure"

        def test_ok():
            pass
        """)

    assert run.outcomes("test_fails") == ["FAILED"]
    assert run.outcomes("test_ok") == ["PASSED"]
