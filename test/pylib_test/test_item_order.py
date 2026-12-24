#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for the order test.py runs the collected tests in."""

import pathlib
from types import SimpleNamespace

import pytest

from test.pylib import cluster_plugin, runner
from test.pylib.cluster_spec import ClusterSpec, use_cluster
from test.pylib.runner import BUILD_MODE, TEST_SUITE

pytest_plugins = ["pytester"]


class StubSuite:
    cfg = {"run_first": ["test_b"]}


class PlainSuite:
    cfg = {}


class Shared(ClusterSpec):
    scope = "session"


def test_tests_that_share_a_cluster_run_one_build_mode_after_another(monkeypatch: pytest.MonkeyPatch) -> None:
    """The tests that share a session's cluster run in a row in each build mode, those of another suite too.  A suite's run_first files are its first.

    test.py collects each file once for each build mode, one after another.  The tests that have their
    file's cluster stay in that order: those of a C++ file too, which is not a Module.

    The first suite's config lists its run_first file, and the second suite's file has the run_first marker.
    """
    monkeypatch.setattr(runner, "modify_pytest_item", lambda item, run_ids: None)
    shared = use_cluster(Shared).mark
    items = []
    for suite_name, suite in (("first", StubSuite()), ("second", PlainSuite())):
        for file in ("test_a", "test_b"):
            for mode in ("release", "dev"):
                file_node = object()
                for kind, marker in (("shared", shared), ("plain", None)):
                    markers = {"use_cluster": marker}
                    if (suite_name, file) == ("second", "test_b"):
                        markers["run_first"] = pytest.mark.run_first.mark
                    items.append(SimpleNamespace(
                        name=f"{suite_name}/{file}[{mode}]::{kind}",
                        path=pathlib.Path(f"{file}.py"),
                        stash={TEST_SUITE: suite, BUILD_MODE: mode},
                        session=None,
                        get_closest_marker=markers.get,
                        getparent=lambda cls, file=file_node: file if cls is pytest.File else None,
                    ))

    runner.pytest_collection_modifyitems(items, SimpleNamespace(getoption=lambda name: None))
    cluster_plugin.pytest_collection_modifyitems(items)

    assert [item.name for item in items] == [
        "first/test_b[release]::shared", "first/test_a[release]::shared", "second/test_b[release]::shared", "second/test_a[release]::shared",
        "first/test_b[release]::plain",
        "first/test_b[dev]::shared", "first/test_a[dev]::shared", "second/test_b[dev]::shared", "second/test_a[dev]::shared",
        "first/test_b[dev]::plain", "first/test_a[release]::plain", "first/test_a[dev]::plain",
        "second/test_b[release]::plain", "second/test_b[dev]::plain", "second/test_a[release]::plain", "second/test_a[dev]::plain",
    ]


def test_tests_that_share_a_cluster_run_in_a_row(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """A test runs next to the first test that it can share a cluster with.

    A test that shares with none keeps its place among the others.  Tests of different suites can
    share a cluster too.  A test with a wrong marker shares with none.
    """
    monkeypatch.setattr(runner, "modify_pytest_item", lambda item, run_ids: None)
    pytester.makeini("[pytest]\nmarkers = use_cluster\nasyncio_default_fixture_loop_scope = session\n")
    pytester.makepyfile(specs="""
        from test.pylib.cluster_spec import ClusterSpec, use_cluster

        class Session(ClusterSpec): scope = "session"
        class OtherSession(ClusterSpec): scope = "session"
        class Module(ClusterSpec): scope = "module"
        class Class(ClusterSpec): scope = "class"
        class Own(ClusterSpec): scope = "function"
        """)
    pytester.makepyfile(
        test_a="""
            import pytest
            from specs import *

            pytestmark = use_cluster(Session)

            @use_cluster(Own)
            def test_own_1(): pass

            def test_session_1(): pass

            @use_cluster(OtherSession)
            def test_other_session(): pass

            @use_cluster(Class)
            class TestA:
                @use_cluster(Own)
                def test_own_2(self): pass

                def test_class_1(self): pass

                @use_cluster(Module)
                def test_module_1(self): pass

                def test_class_2(self): pass

            @pytest.mark.use_cluster("Session")
            def test_wrong_marker(): pass

            @use_cluster(Module)
            def test_module_2(): pass

            def test_session_2(): pass
            """,
        test_b="""
            from specs import *

            @use_cluster(Own)
            def test_own_3(): pass

            def test_no_marker(): pass

            @use_cluster(Session)
            def test_session_3(): pass
            """,
        test_c="""
            from specs import *

            SUITE = "second"

            @use_cluster(Own)
            def test_own_4(): pass

            @use_cluster(Session)
            def test_session_4(): pass
            """,
    )
    items, _ = pytester.inline_genitems()
    suites = {"first": PlainSuite(), "second": PlainSuite()}
    for item in items:
        item.stash[TEST_SUITE] = suites[getattr(item.module, "SUITE", "first")]
        item.stash[BUILD_MODE] = "dev"

    runner.pytest_collection_modifyitems(items, SimpleNamespace(getoption=lambda name: None))
    cluster_plugin.pytest_collection_modifyitems(items)

    assert [item.name for item in items] == [
        "test_own_1", "test_session_1", "test_session_2", "test_session_3", "test_session_4", "test_other_session",
        "test_own_2", "test_class_1", "test_class_2", "test_module_1", "test_module_2", "test_wrong_marker",
        "test_own_3", "test_no_marker",
        "test_own_4",
    ]
