#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#


"""ClusterSpec: a cluster that tests can ask for.

A ClusterSpec says how to build the cluster, how long it lives, and what to do with it
around each test that uses it.

A test asks for a cluster with the use_cluster marker, for example
@use_cluster(TwoNodes).  The marker can also be on the test's class or
module, or in the pytestmark of a conftest.py above it.  test.py keeps
the cluster for the ClusterSpec's scope, as pytest keeps a fixture's
value.  Tests in that scope that ask for the same ClusterSpec share one
cluster.
"""

from typing import TYPE_CHECKING, Any, get_args

import pytest
from _pytest.scope import _ScopeName

if TYPE_CHECKING:
    from test.pylib.scylla_cluster import ScyllaCluster


class ClusterSpec:
    """A cluster that tests can ask for, how to build it, and how long it lives.

    Tests ask for the class.  test.py makes an instance of it for each cluster it builds, which can keep what it needs between its calls.
    """
    # How long the cluster lives, as for a fixture's scope.
    scope: _ScopeName = "function"

    # recycle() is called after the last test of each scope of this kind.
    recycle_after: _ScopeName = "module"

    # Whether a server that exited on its own fails the test after which the cluster stops.
    fail_on_server_exit: bool = True

    # Options of every server of the cluster, those that a test adds too: on the command line and in scylla.yaml.
    # A subclass that sets one of them replaces its parent's.
    cmdline_options: list[str] = []
    config_options: dict[str, Any] = {}

    def __init_subclass__(cls, **kwargs: object) -> None:
        super().__init_subclass__(**kwargs)
        scopes = get_args(_ScopeName)
        for name in "scope", "recycle_after":
            scope = getattr(cls, name)
            if scope not in scopes:
                raise TypeError(f"{cls.__name__}.{name} is {scope!r}, not one of {scopes}")
            if scope == "package":
                raise NotImplementedError(f"{cls.__name__}.{name}: package-scoped clusters are not implemented")

    async def setup(self, cluster: ScyllaCluster) -> None:
        """Build the cluster out of a new, empty one."""

        raise NotImplementedError

    async def start_test(self, request: pytest.FixtureRequest, cluster: ScyllaCluster) -> None:
        """Before each test that uses the cluster."""

    async def finish_test(self, request: pytest.FixtureRequest, cluster: ScyllaCluster) -> None:
        """After each test that uses the cluster."""

    async def reusable_after_test(self, cluster: ScyllaCluster, *, failed: bool) -> bool:
        """Return True if the next test can use the cluster.

        Only for the cluster of the scylla_cluster fixture.  Called after each test's teardown.
        `failed` says that the test's setup, call or teardown failed.  A cluster that is not reusable
        stops.  If the test failed too, the rest of the tests of the recycle_after scope that share
        the cluster are skipped.

        By default the cluster is reusable while none of its servers has exited.
        """
        return all(server.cmd is None or server.cmd.returncode is None for server in cluster.running.values())

    async def recycle(self, cluster: ScyllaCluster) -> None:
        """Undo what the tests changed in the cluster, or raise.

        Only for the cluster of the scylla_cluster fixture.  Called after the last test of the
        recycle_after scope, and before the cluster stops for another test.  Fixtures of a wider
        scope are still set up then.  Not called on a cluster that is not reusable.
        """


def is_spec(obj: object) -> bool:
    return isinstance(obj, type) and issubclass(obj, ClusterSpec) and obj is not ClusterSpec


def use_cluster(spec: type[ClusterSpec]) -> pytest.MarkDecorator:
    """Return the marker that asks for a cluster of the given ClusterSpec.

    Use it as @use_cluster(TwoNodes) on a test or a class, or as pytestmark = use_cluster(TwoNodes).
    Raises TypeError if `spec` is not a ClusterSpec subclass.
    """
    if not is_spec(spec):
        raise TypeError(f"use_cluster() takes a ClusterSpec subclass, e.g. use_cluster(TwoNodes), not {spec!r}")

    # Not pytest.mark.use_cluster(spec): given a lone class, pytest marks the class.
    return pytest.mark.use_cluster.with_args(spec)
