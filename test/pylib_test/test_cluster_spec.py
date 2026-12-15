#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for how a test names the cluster it needs: the use_cluster() helper, ClusterSpec subclasses and spec_of()."""

from types import SimpleNamespace

import pytest

from test.cluster_specs import OneNode
from test.pylib.cluster_plugin import spec_of
from test.pylib.cluster_spec import ClusterSpec, use_cluster


class TwoNodes(ClusterSpec):
    scope = "module"


def test_use_cluster_marks_the_test_not_the_spec() -> None:
    """use_cluster() marks what it decorates, where pytest.mark.use_cluster(TwoNodes) would mark TwoNodes instead."""

    @use_cluster(TwoNodes)
    def test_x() -> None:
        pass

    assert [(mark.name, mark.args, mark.kwargs) for mark in test_x.pytestmark] == [("use_cluster", (TwoNodes,), {})]
    assert not hasattr(TwoNodes, "pytestmark")


@pytest.mark.parametrize("spec", [TwoNodes(), object, ClusterSpec], ids=["instance", "another class", "the base class"])
def test_use_cluster_takes_only_a_spec_class(spec: object) -> None:
    with pytest.raises(TypeError, match=r"^use_cluster\(\) takes a ClusterSpec subclass, e\.g\. use_cluster\(TwoNodes\), not "):
        use_cluster(spec)


def test_spec_with_an_unknown_scope_is_an_error() -> None:
    """A scope that pytest doesn't know fails when the class is defined, not when its tests run."""

    with pytest.raises(TypeError, match=r"^Modular\.scope is 'modul', not one of \('session', 'package', 'module', 'class', 'function'\)$"):
        class Modular(ClusterSpec):
            scope = "modul"


def test_spec_with_the_package_scope_is_not_implemented() -> None:
    """The package scope, which clusters don't have yet, fails when the class is defined too."""

    with pytest.raises(NotImplementedError, match=r"^PerPackage\.scope: package-scoped clusters are not implemented$"):
        class PerPackage(ClusterSpec):
            scope = "package"


def test_spec_with_an_unknown_recycle_after_is_an_error() -> None:
    """recycle_after is checked as scope is, when the class is defined."""

    with pytest.raises(TypeError, match=r"^Modular\.recycle_after is 'modul', not one of \('session', 'package', 'module', 'class', 'function'\)$"):
        class Modular(ClusterSpec):
            recycle_after = "modul"

    with pytest.raises(NotImplementedError, match=r"^PerPackage\.recycle_after: package-scoped clusters are not implemented$"):
        class PerPackage(ClusterSpec):
            recycle_after = "package"


@pytest.mark.parametrize("args", [(TwoNodes(),), (TwoNodes, TwoNodes), (ClusterSpec,)], ids=["instance", "two specs", "the base class"])
def test_marker_without_one_spec_class_is_an_error(args: tuple[object, ...]) -> None:
    """spec_of() rejects a use_cluster marker made without the helper that doesn't give one ClusterSpec subclass."""

    mark = pytest.mark.use_cluster.with_args(*args).mark
    node = SimpleNamespace(nodeid="test_x.py::test_x", get_closest_marker={"use_cluster": mark}.get)
    with pytest.raises(pytest.UsageError,
                       match=r"^test_x\.py::test_x: the use_cluster marker takes one ClusterSpec"
                             r" subclass, e\.g\. use_cluster\(TwoNodes\), not "):
        spec_of(node)


def test_node_without_a_marker_gets_one_node() -> None:
    """A test or module that no use_cluster marker applies to gets OneNode: one server, shared by its module."""

    assert spec_of(SimpleNamespace(nodeid="test_x.py::test_x", get_closest_marker={}.get)) is OneNode
