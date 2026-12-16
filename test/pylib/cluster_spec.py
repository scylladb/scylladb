#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#


"""ClusterSpec: a cluster that tests can ask for, how to build it, and what to do with it around each test that uses it."""

from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from test.pylib.scylla_cluster import ScyllaCluster


class ClusterSpec:
    """A cluster that tests can ask for, and how to build it.

    test.py makes an instance of it for each cluster it builds, which can keep what it needs between its calls.
    """
    async def setup(self, cluster: ScyllaCluster) -> None:
        """Build the cluster out of a new, empty one."""

        raise NotImplementedError

    async def start_test(self, request: pytest.FixtureRequest, cluster: ScyllaCluster) -> None:
        """Before each test that uses the cluster."""

    async def finish_test(self, request: pytest.FixtureRequest, cluster: ScyllaCluster) -> None:
        """After each test that uses the cluster."""
