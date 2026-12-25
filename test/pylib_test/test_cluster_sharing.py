#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for which tests share a cluster: those that ask for the same ClusterSpec with the use_cluster marker, in the ClusterSpec's scope.

A cluster serves the next test only if its ClusterSpec finds it reusable after the last one: by default, while no server has exited.
"""

import pathlib
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from test.pylib_test.test_cluster_lifecycle import run_with_stub_clusters

pytest_plugins = ["pytester"]


class NumberedCluster:
    """Stands in for ScyllaCluster: cluster1, cluster2 and so on, in the order they are built.

    Records in events when it is built and stopped.  The inner session's ClusterSpecs, fixtures and tests add theirs.
    """
    def __init__(self, events: list[str], exit_status: int | None, test_name: str, vardir: pathlib.Path, **kwargs) -> None:
        self.events = events
        self.name = f"cluster{sum(event.startswith("build ") for event in events) + 1}"
        self.vardir = vardir
        self.servers = self.running = {}
        self.server_starts = 0
        self.options = [kwargs[name] for name in ("cmdline_options", "config_options", "cmdline_options_override")]
        events.append(f"build {self.name} for {test_name}")

    async def add_server(self) -> None:
        workdir = self.vardir / self.name
        workdir.mkdir(parents=True)
        log = workdir.with_suffix(".log")
        log.write_text(f"log of {self.name}\n")
        self.servers[1] = SimpleNamespace(workdir=workdir, log_filename=log, cmd=SimpleNamespace(returncode=None))

    def take_log_savepoint(self) -> None:
        pass

    @asynccontextmanager
    async def run_in_thread(self) -> AsyncIterator[NumberedCluster]:
        yield self

    async def recycle(self) -> None:
        self.events.append(f"stop {self.name}")
        for server in self.running.values():
            if server.cmd.returncode is None:
                server.cmd.returncode = -signal.SIGKILL


# What the modules of an inner session import: ClusterSpecs that record what they build, and fixtures that record
# which cluster serves each test and when a module's fixture that uses the cluster is set up and torn down.
SPECS = """\
    import pytest

    from test.pylib import cluster_plugin
    from test.pylib.cluster_spec import ClusterSpec, use_cluster


    def record(event):
        # For a test that takes no cluster.
        cluster_plugin.ScyllaCluster.args[0].append(event)


    class Recorded(ClusterSpec):
        async def setup(self, cluster):
            await cluster.add_server()
            cluster.events.append(f"{cluster.name} is {type(self).__name__}")


    class Shared(Recorded):
        scope = "session"


    class PerModule(Recorded):
        scope = "module"


    class PerClass(Recorded):
        scope = "class"


    class Own(Recorded):
        pass


    class Restored(Shared):
        async def recycle(self, cluster):
            cluster.events.append(f"recycle {cluster.name}")


    class Unrestorable(Shared):
        async def recycle(self, cluster):
            raise RuntimeError(f"cannot restore {cluster.name}")


    class RestoredEachTest(Restored):
        recycle_after = "function"


    class RestoredOnce(Restored):
        recycle_after = "session"


    class UnrestorableEachTest(Unrestorable):
        recycle_after = "function"


    class NewAfterFailure(RestoredEachTest):
        async def reusable_after_test(self, cluster, *, failed):
            return not failed


    @pytest.fixture
    def broken_setup():
        raise RuntimeError("deliberate setup failure")


    @pytest.fixture
    def broken_teardown():
        yield
        raise RuntimeError("deliberate teardown failure")


    @pytest.fixture(scope="module")
    def table(request, scylla_cluster):
        scylla_cluster.events.append(f"create table of {request.module.__name__} on {scylla_cluster.name}")
        yield
        scylla_cluster.events.append(f"drop table of {request.module.__name__} on {scylla_cluster.name}")


    @pytest.fixture(autouse=True)
    def served(request, scylla_cluster):
        scylla_cluster.events.append(f"{request.node.name} on {scylla_cluster.name}")
    """


def run(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, *options: str, **modules: str) -> tuple[pytest.RunResult, list[str]]:
    result, events, _ = run_with_stub_clusters(pytester, monkeypatch, *options, stub=NumberedCluster, specs=SPECS, **modules)
    return result, events


def test_modules_that_ask_for_a_session_cluster_share_it(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """The tests of two modules that ask for the same session-scoped ClusterSpec run on one cluster, which stops after the last of them.

    A fixture of each module that uses the cluster is torn down while the cluster runs.
    """
    module = """\
        from specs import *

        pytestmark = use_cluster(Shared)

        def test_{0}1(table): pass
        def test_{0}2(table): pass
        """
    result, events = run(pytester, monkeypatch, test_a=module.format("a"), test_b=module.format("b"))

    result.assert_outcomes(passed=4)
    assert events == [
        "build cluster1 for test_a", "cluster1 is Shared",
        "create table of test_a on cluster1", "test_a1 on cluster1", "test_a2 on cluster1", "drop table of test_a on cluster1",
        "create table of test_b on cluster1", "test_b1 on cluster1", "test_b2 on cluster1", "drop table of test_b on cluster1",
        "stop cluster1",
    ]


def test_directories_that_ask_for_the_same_cluster_share_it(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """The tests of two directories whose conftest.py files ask for the same session-scoped ClusterSpec run on one cluster.

    A directory that asks for another ClusterSpec gets another cluster.
    """
    conftest = "from specs import {0}, use_cluster\npytestmark = use_cluster({0})\n"
    module = "from specs import *\ndef test_{0}(table): pass\n"
    result, events = run(pytester, monkeypatch, "-p", "test.pylib.conftest_marks", **{
        "dir_a/conftest": conftest.format("Shared"), "dir_a/test_a": module.format("a"),
        "dir_b/conftest": conftest.format("Shared"), "dir_b/test_b": module.format("b"),
        "dir_c/conftest": conftest.format("Restored"), "dir_c/test_c": module.format("c"),
    })

    result.assert_outcomes(passed=3)
    assert [event for event in events if " table " not in event] == [
        "build cluster1 for test_a", "cluster1 is Shared", "test_a on cluster1", "test_b on cluster1", "stop cluster1",
        "build cluster2 for test_c", "cluster2 is Restored", "test_c on cluster2", "recycle cluster2", "stop cluster2",
    ]


@pytest.mark.parametrize("other", [
    "BUILD_MODE = 'debug'\npytestmark = use_cluster(Shared)",
    "class Shared(Shared): pass\npytestmark = use_cluster(Shared)",
    "",
], ids=["another build mode", "another ClusterSpec", "no marker"])
def test_cluster_stops_unless_the_next_test_asks_for_it(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, other: str) -> None:
    """A session's cluster stops at the end of a module unless the next module asks for it, and does not wait for the next test that takes a cluster.

    The next module asks for another cluster if it is of another build mode, or asks for another ClusterSpec or for none.
    """
    result, events = run(
        pytester, monkeypatch,
        test_a="from specs import *\npytestmark = use_cluster(Shared)\ndef test_a(table): pass\n",
        test_b=f"from specs import Shared, record, use_cluster\n{other}\ndef test_b(): record('test_b on no cluster')\n",
        test_c="from specs import *\npytestmark = use_cluster(Shared)\ndef test_c(): pass\n",
    )

    result.assert_outcomes(passed=3)
    assert events == [
        "build cluster1 for test_a", "cluster1 is Shared",
        "create table of test_a on cluster1", "test_a on cluster1", "drop table of test_a on cluster1", "stop cluster1",
        "test_b on no cluster",
        "build cluster2 for test_c", "cluster2 is Shared", "test_c on cluster2", "stop cluster2",
    ]


def test_cluster_gets_the_options_of_its_spec(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A cluster is built with its ClusterSpec's options, by default none, and with those of --extra-scylla-cmdline-options, which win."""

    result, _ = run(pytester, monkeypatch, "--extra-scylla-cmdline-options=--smp 3", test_m="""\
        from specs import *

        class Configured(Own):
            cmdline_options = ["--smp=1"]
            config_options = {"alternator_port": 8000}

        @use_cluster(Configured)
        def test_1(scylla_cluster):
            assert scylla_cluster.options == [["--smp=1"], {"alternator_port": 8000}, ["--smp", "3"]]

        @use_cluster(Own)
        def test_2(scylla_cluster):
            assert scylla_cluster.options == [[], {}, ["--smp", "3"]]
        """)

    result.assert_outcomes(passed=2)


def test_test_that_asks_for_its_own_cluster_gets_it_in_a_module_that_shares_one(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A test that asks for a function-scoped ClusterSpec runs alone on a cluster of that ClusterSpec, among tests that share one.

    The module's fixtures that use a cluster are torn down before it stops, as at the module's end, and set up again on the next test's cluster.
    """
    result, events = run(pytester, monkeypatch, test_m="""\
        from specs import *

        pytestmark = use_cluster(Shared)

        def test_1(table): pass

        @use_cluster(Own)
        def test_2(table): pass

        @use_cluster(Own)
        def test_3(table): pass

        def test_4(table): pass
        def test_5(table): pass
        """)

    result.assert_outcomes(passed=5)
    assert events == [
        "build cluster1 for test_m", "cluster1 is Shared", "create table of test_m on cluster1", "test_1 on cluster1",
        "drop table of test_m on cluster1", "stop cluster1",
        "build cluster2 for test_m::test_2", "cluster2 is Own", "create table of test_m on cluster2", "test_2 on cluster2",
        "drop table of test_m on cluster2", "stop cluster2",
        "build cluster3 for test_m::test_3", "cluster3 is Own", "create table of test_m on cluster3", "test_3 on cluster3",
        "drop table of test_m on cluster3", "stop cluster3",
        "build cluster4 for test_m", "cluster4 is Shared", "create table of test_m on cluster4", "test_4 on cluster4", "test_5 on cluster4",
        "drop table of test_m on cluster4", "stop cluster4",
    ]


def test_fixture_that_looks_the_cluster_up_follows_it(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A module's fixture that gets the cluster through getfixturevalue(), as test/alternator's dynamodb does, is set up again on the next cluster."""

    result, events = run(pytester, monkeypatch, test_m="""\
        from specs import *

        pytestmark = use_cluster(Shared)

        @pytest.fixture(scope="module")
        def client(request):
            return request.getfixturevalue("scylla_cluster").name

        def test_1(client, scylla_cluster):
            assert client == scylla_cluster.name

        @use_cluster(Own)
        def test_2(client, scylla_cluster):
            assert client == scylla_cluster.name
        """)

    result.assert_outcomes(passed=2)
    assert [event for event in events if " on " in event] == ["test_1 on cluster1", "test_2 on cluster2"]


def test_class_and_module_clusters_live_for_their_scopes(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """The tests of a class share the cluster of a class-scoped ClusterSpec, and a test outside a class gets its own; a module-scoped one is the module's."""

    result, events = run(
        pytester, monkeypatch,
        test_a="""\
            from specs import *

            pytestmark = use_cluster(PerClass)

            class TestA:
                def test_a1(self): pass
                def test_a2(self): pass

            class TestB:
                def test_b1(self): pass

            def test_c1(): pass
            """,
        test_d="from specs import *\npytestmark = use_cluster(PerModule)\ndef test_d1(): pass\ndef test_d2(): pass\n",
        test_e="from specs import *\npytestmark = use_cluster(PerModule)\ndef test_e1(): pass\n",
    )

    result.assert_outcomes(passed=7)
    assert [event for event in events if " on " in event] == [
        "test_a1 on cluster1", "test_a2 on cluster1", "test_b1 on cluster2", "test_c1 on cluster3",
        "test_d1 on cluster4", "test_d2 on cluster4", "test_e1 on cluster5",
    ]
    assert [event for event in events if " is " in event] == [
        "cluster1 is PerClass", "cluster2 is PerClass", "cluster3 is PerClass", "cluster4 is PerModule", "cluster5 is PerModule",
    ]


def test_marker_without_a_cluster_spec_fails_the_test(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A use_cluster marker made without the helper, with something else than a ClusterSpec subclass, fails the test's setup and builds no cluster."""

    result, events = run(pytester, monkeypatch, test_m="""\
        from specs import *

        @pytest.mark.use_cluster("Shared")
        def test_1(): pass
        """)

    result.assert_outcomes(errors=1)
    result.stdout.fnmatch_lines(["E *UsageError: test_m.py::test_1: the use_cluster marker takes one ClusterSpec subclass, e.g. use_cluster(TwoNodes), not *"])
    assert events == []


def test_marker_without_a_cluster_spec_does_not_fail_the_test_before_it(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """The test before one with such a marker passes and its cluster stops: the test with the marker does not get it."""

    result, events = run(pytester, monkeypatch, test_m="""\
        from specs import *

        pytestmark = use_cluster(Shared)

        def test_1(): pass

        @pytest.mark.use_cluster("Shared")
        def test_2(): pass
        """)

    result.assert_outcomes(passed=1, errors=1)
    result.stdout.fnmatch_lines(["E *UsageError: test_m.py::test_2: the use_cluster marker takes one ClusterSpec subclass*", "ERROR test_m.py::test_2 - *"])
    assert events == ["build cluster1 for test_m", "cluster1 is Shared", "test_1 on cluster1", "stop cluster1"]


@pytest.mark.parametrize(("test_2", "outcomes"), [
    ("def test_2(table): assert False", {"passed": 3, "failed": 2}),
    ("def test_2(table, broken_setup): pass", {"passed": 3, "failed": 1, "errors": 1}),
    ("def test_2(table, broken_teardown): pass", {"passed": 4, "failed": 1, "errors": 1}),
], ids=["call", "setup", "teardown"])
def test_failed_test_keeps_its_cluster(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, test_2: str, outcomes: dict[str, int]) -> None:
    """The test after one that failed, in any of its phases, runs on the same cluster, which is recycled as after any module."""

    result, events = run(
        pytester, monkeypatch,
        test_m=f"from specs import *\npytestmark = use_cluster(Restored)\ndef test_1(table): pass\n{test_2}\ndef test_3(table): pass\n",
        test_n="from specs import *\npytestmark = use_cluster(Restored)\ndef test_4(): assert False\n",
        test_o="from specs import *\npytestmark = use_cluster(Restored)\ndef test_5(): pass\n",
    )

    result.assert_outcomes(**outcomes)
    assert events == [
        "build cluster1 for test_m", "cluster1 is Restored", "create table of test_m on cluster1", "test_1 on cluster1", "test_2 on cluster1",
        "test_3 on cluster1", "drop table of test_m on cluster1", "recycle cluster1",
        "test_4 on cluster1", "recycle cluster1",
        "test_5 on cluster1", "recycle cluster1", "stop cluster1",
    ]


def test_spec_can_give_the_next_test_a_new_cluster_after_a_failed_one(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A ClusterSpec that recycles its cluster after each test, and finds it not reusable after a failed one, ends the cluster there.

    The module's fixtures that use the cluster stay up while it is recycled.  They are torn down before it stops, and set up
    again on the new one.  A cluster that is not reusable is not recycled.
    """
    result, events = run(pytester, monkeypatch, test_m="""\
        from specs import *

        pytestmark = use_cluster(NewAfterFailure)

        def test_1(table): pass
        def test_2(table): assert False
        def test_3(table): pass
        """)

    result.assert_outcomes(passed=2, failed=1)
    assert events == [
        "build cluster1 for test_m", "cluster1 is NewAfterFailure", "create table of test_m on cluster1", "test_1 on cluster1", "recycle cluster1",
        "test_2 on cluster1", "drop table of test_m on cluster1", "stop cluster1",
        "build cluster2 for test_m", "cluster2 is NewAfterFailure", "create table of test_m on cluster2", "test_3 on cluster2",
        "drop table of test_m on cluster2", "recycle cluster2", "stop cluster2",
    ]


def test_expected_failure_keeps_the_cluster(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A test that fails as its xfail marker expects leaves the cluster to the next test, unlike the failed test above."""

    result, events = run(pytester, monkeypatch, test_m="""\
        from specs import *

        pytestmark = use_cluster(Shared)

        @pytest.mark.xfail
        def test_1(): assert False

        def test_2(): pass
        """)

    result.assert_outcomes(passed=1, xfailed=1)
    assert events == ["build cluster1 for test_m", "cluster1 is Shared", "test_1 on cluster1", "test_2 on cluster1", "stop cluster1"]


def test_failed_test_that_left_a_dead_server_skips_the_rest_of_the_module(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """After a test that failed and left a server that exited, the rest of the module's tests that share the cluster are skipped.

    No cluster is built for them.  A test of the module with a cluster of its own runs, and so does the next module, on a new cluster.
    """
    result, events = run(
        pytester, monkeypatch, "-rs",
        test_m=f"""\
        from specs import *

        pytestmark = use_cluster(Restored)

        def test_1(table, scylla_cluster):
            scylla_cluster.servers[1].cmd.returncode = {-signal.SIGABRT}
            assert False

        def test_2(table): pass
        def test_3(table): pass

        @use_cluster(Own)
        def test_4(): pass
        """,
        test_n="from specs import *\npytestmark = use_cluster(Restored)\ndef test_5(): pass\n",
    )

    result.assert_outcomes(passed=2, failed=1, skipped=2, errors=1)
    result.stdout.fnmatch_lines([
        "*_ ERROR at teardown of test_1 _*",
        f"E *RuntimeError: namespace(*) exited with status code {-signal.SIGABRT}",
        "SKIPPED [[]2[]] *: [[]env[]] test_m.py::test_1 failed and left its cluster unusable",
    ])
    assert events == [
        "build cluster1 for test_m", "cluster1 is Restored", "create table of test_m on cluster1", "test_1 on cluster1",
        "drop table of test_m on cluster1", "stop cluster1",
        "build cluster2 for test_m::test_4", "cluster2 is Own", "test_4 on cluster2", "stop cluster2",
        "build cluster3 for test_n", "cluster3 is Restored", "test_5 on cluster3", "recycle cluster3", "stop cluster3",
    ]


@pytest.mark.parametrize(("status", "errors"), [(-signal.SIGABRT, 1), (-signal.SIGKILL, 0)], ids=["SIGABRT", "SIGKILL"])
def test_cluster_whose_server_exited_serves_no_other_test(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, status: int, errors: int) -> None:
    """The test after one that passed but left a server that exited runs on a new cluster and passes.

    The exit fails the test that left it, in its teardown, unless the server was killed, which a test may do.
    """
    result, events = run(pytester, monkeypatch, test_m=f"""\
        from specs import *

        pytestmark = use_cluster(Restored)

        def test_1(table, scylla_cluster):
            scylla_cluster.servers[1].cmd.returncode = {status}

        def test_2(table): pass
        """)

    result.assert_outcomes(passed=2, errors=errors)
    if errors:
        result.stdout.fnmatch_lines(["*_ ERROR at teardown of test_1 _*", f"E *RuntimeError: namespace(*) exited with status code {status}"])
    assert events == [
        "build cluster1 for test_m", "cluster1 is Restored", "create table of test_m on cluster1", "test_1 on cluster1",
        "drop table of test_m on cluster1", "stop cluster1",
        "build cluster2 for test_m", "cluster2 is Restored", "create table of test_m on cluster2", "test_2 on cluster2",
        "drop table of test_m on cluster2", "recycle cluster2", "stop cluster2",
    ]


def test_cluster_that_is_not_reusable_after_the_last_test_is_not_recycled(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """The session's last test is released as any other: a cluster whose server exited stops without recycle()."""

    result, events = run(pytester, monkeypatch, test_m=f"""\
        from specs import *

        pytestmark = use_cluster(Restored)

        def test_1(scylla_cluster):
            scylla_cluster.servers[1].cmd.returncode = {-signal.SIGKILL}
        """)

    result.assert_outcomes(passed=1)
    assert events == ["build cluster1 for test_m", "cluster1 is Restored", "test_1 on cluster1", "stop cluster1"]


def test_teardown_error_is_reported_rather_than_the_exit_it_caused(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A test whose teardown failed is reported with that error, not with the one of stopping its cluster after it.

    The failed teardown is enough for the rest of the module to be skipped.
    """

    result, events = run(pytester, monkeypatch, test_m=f"""\
        from specs import *

        pytestmark = use_cluster(Shared)

        def test_1(scylla_cluster, broken_teardown):
            scylla_cluster.servers[1].cmd.returncode = {-signal.SIGABRT}

        def test_2(): pass
        """)

    result.assert_outcomes(passed=1, skipped=1, errors=1)
    result.stdout.fnmatch_lines(["ERROR test_m.py::test_1 - RuntimeError: deliberate teardown failure"])
    assert [event for event in events if " is " not in event] == ["build cluster1 for test_m", "test_1 on cluster1", "stop cluster1"]


def test_cluster_is_recycled_at_the_end_of_each_module(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A cluster's ClusterSpec recycles it after the fixtures of each module, also before the cluster stops: every module is checked alike."""

    result, events = run(
        pytester, monkeypatch,
        test_a="from specs import *\npytestmark = use_cluster(Restored)\ndef test_a1(table): pass\ndef test_a2(table): pass\n",
        test_b="from specs import *\npytestmark = use_cluster(Restored)\ndef test_b1(table): pass\n",
        test_c="from specs import *\nBUILD_MODE = 'debug'\npytestmark = use_cluster(Restored)\ndef test_c1(table): pass\n",
    )

    result.assert_outcomes(passed=4)
    assert [event for event in events if " table " not in event or event.startswith("drop")] == [
        "build cluster1 for test_a", "cluster1 is Restored", "test_a1 on cluster1", "test_a2 on cluster1", "drop table of test_a on cluster1",
        "recycle cluster1",
        "test_b1 on cluster1", "drop table of test_b on cluster1", "recycle cluster1", "stop cluster1",
        "build cluster2 for test_c", "cluster2 is Restored", "test_c1 on cluster2", "drop table of test_c on cluster2", "recycle cluster2", "stop cluster2",
    ]


@pytest.mark.parametrize(("spec", "expected"), [
    # After each test, while the module's fixtures that use the cluster are up.
    ("RestoredEachTest", [
        "test_a1 on cluster1", "recycle cluster1", "test_a2 on cluster1", "drop table of test_a on cluster1", "recycle cluster1",
        "test_b1 on cluster1", "drop table of test_b on cluster1", "recycle cluster1", "stop cluster1",
        "test_c1 on cluster2", "recycle cluster2", "stop cluster2",
    ]),
    ("RestoredOnce", [
        "test_a1 on cluster1", "test_a2 on cluster1", "drop table of test_a on cluster1",
        "test_b1 on cluster1", "drop table of test_b on cluster1", "recycle cluster1", "stop cluster1",
        "test_c1 on cluster2", "recycle cluster2", "stop cluster2",
    ]),
])
def test_cluster_is_recycled_where_its_spec_says(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, spec: str, expected: list[str]) -> None:
    """A cluster is recycled after the last test of its ClusterSpec's recycle_after scope, and before it stops for another test."""

    result, events = run(
        pytester, monkeypatch,
        test_a=f"from specs import *\npytestmark = use_cluster({spec})\ndef test_a1(table): pass\ndef test_a2(table): pass\n",
        test_b=f"from specs import *\npytestmark = use_cluster({spec})\ndef test_b1(table): pass\n",
        test_c=f"from specs import *\nBUILD_MODE = 'debug'\npytestmark = use_cluster({spec})\ndef test_c1(): pass\n",
    )

    result.assert_outcomes(passed=4)
    assert [event for event in events if not event.startswith(("build ", "create ")) and " is " not in event] == expected


def test_cluster_that_cannot_be_recycled_inside_a_module_stops_after_the_modules_fixtures(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A recycle() that raises between two tests of a module fails the first, and the second gets a new cluster and the module's fixtures on it."""

    result, events = run(pytester, monkeypatch, test_m="""\
        from specs import *

        pytestmark = use_cluster(UnrestorableEachTest)

        def test_1(table): pass
        def test_2(table): pass
        """)

    result.assert_outcomes(passed=2, errors=2)
    assert events == [
        "build cluster1 for test_m", "cluster1 is UnrestorableEachTest", "create table of test_m on cluster1", "test_1 on cluster1",
        "drop table of test_m on cluster1", "stop cluster1",
        "build cluster2 for test_m", "cluster2 is UnrestorableEachTest", "create table of test_m on cluster2", "test_2 on cluster2",
        "drop table of test_m on cluster2", "stop cluster2",
    ]


def test_cluster_that_cannot_be_recycled_fails_its_module_and_stops(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A recycle() that raises fails the last test of the module, in its teardown, and the next module gets a new cluster."""

    module = "from specs import *\npytestmark = use_cluster(Unrestorable)\ndef test_{0}1(): pass\ndef test_{0}2(): pass\n"
    result, events = run(pytester, monkeypatch, test_a=module.format("a"), test_b=module.format("b"))

    result.assert_outcomes(passed=4, errors=2)
    result.stdout.fnmatch_lines([
        "ERROR test_a.py::test_a2 - RuntimeError: cannot restore cluster1",
        "ERROR test_b.py::test_b2 - RuntimeError: cannot restore cluster2",
    ])
    assert events == [
        "build cluster1 for test_a", "cluster1 is Unrestorable", "test_a1 on cluster1", "test_a2 on cluster1", "stop cluster1",
        "build cluster2 for test_b", "cluster2 is Unrestorable", "test_b1 on cluster2", "test_b2 on cluster2", "stop cluster2",
    ]


def test_expected_failure_does_not_cover_the_release_of_the_cluster(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """An xfail mark is about the test: a cluster that cannot be recycled after it still fails the test's teardown, in a module and at the session's end."""

    module = "from specs import *\npytestmark = use_cluster(Unrestorable)\n@pytest.mark.xfail\ndef test_{0}(): assert False\n"
    result, _ = run(pytester, monkeypatch, test_a=module.format("a"), test_b=module.format("b"))

    result.assert_outcomes(xfailed=2, errors=2)
    result.stdout.fnmatch_lines([
        "ERROR test_a.py::test_a - RuntimeError: cannot restore cluster1",
        "ERROR test_b.py::test_b - RuntimeError: cannot restore cluster2",
    ])
