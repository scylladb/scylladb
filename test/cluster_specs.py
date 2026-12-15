#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""ClusterSpecs that tests of any suite can ask for with use_cluster()."""

from typing import TYPE_CHECKING

from test.pylib.cluster_spec import ClusterSpec, use_cluster

if TYPE_CHECKING:
    from test.pylib.scylla_cluster import ScyllaCluster

# use_cluster is here for a test to import it along with its ClusterSpec.
__all__ = ["OneNode", "use_cluster"]


class OneNode(ClusterSpec):
    """One server shared by the tests of a module.

    This is the default: a test gets it unless it asks for another cluster.
    """
    scope = "module"

    async def setup(self, cluster: ScyllaCluster) -> None:
        await cluster.add_server()
        cluster.take_log_savepoint()
