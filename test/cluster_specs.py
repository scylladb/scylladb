#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""ClusterSpecs that tests of any suite can ask for with use_cluster()."""

import warnings
from typing import TYPE_CHECKING, Any

from test.pylib.cluster_spec import ClusterSpec, use_cluster

if TYPE_CHECKING:
    from cassandra.cluster import Session

    from test.pylib.scylla_cluster import ScyllaCluster

# use_cluster is here for a test to import it along with its ClusterSpec.
__all__ = ["ClockNode", "OneNode", "OwnNode", "SharedNode", "use_cluster"]


class OneNode(ClusterSpec):
    """One server shared by the tests of a module.

    This is the default: a test gets it unless it asks for another cluster.
    """
    scope = "module"

    # Options for the server, on top of the suite's.
    config_options: dict[str, Any] | None = None

    async def setup(self, cluster: ScyllaCluster) -> None:
        await cluster.add_server(config=self.config_options)
        cluster.take_log_savepoint()


class SharedNode(OneNode):
    """One server shared by the tests of a suite that ask for it.

    test/conftest.py asks for it.  After each test file, recycle() drops the keyspaces that
    the tests left behind, or raises.  The server serves the tests after a failed one too,
    while it runs and answers.
    """
    scope = "session"

    cql: Session

    # What the server has after its setup.
    keyspaces: set[str]

    async def setup(self, cluster: ScyllaCluster) -> None:
        await super().setup(cluster)

        # The session that the server keeps for as long as it runs.
        self.cql = next(iter(cluster.running.values())).control_connection
        self.keyspaces = self.read_keyspaces()

    def read_keyspaces(self) -> set[str]:
        return {row.keyspace_name for row in self.cql.execute("SELECT keyspace_name FROM system_schema.keyspaces")}

    async def reusable_after_test(self, cluster: ScyllaCluster, *, failed: bool) -> bool:
        if not await super().reusable_after_test(cluster, failed=failed):
            return False
        if failed:
            # A server that hangs has not exited.
            try:
                self.read_keyspaces()
            except Exception:
                return False
        return True

    async def recycle(self, cluster: ScyllaCluster) -> None:
        keyspaces = self.read_keyspaces()
        if dropped := sorted(self.keyspaces - keyspaces):
            raise RuntimeError(f"The tests dropped the keyspaces {dropped} of the server they share")

        left = sorted(keyspaces - self.keyspaces)

        # A system keyspace is the server's: recycle() drops none.
        if system := [keyspace for keyspace in left if keyspace.startswith("system")]:
            raise RuntimeError(f"The server that the tests share has new system keyspaces {system}")
        if left:
            for keyspace in left:
                self.cql.execute(f'DROP KEYSPACE "{keyspace}"')
            warnings.warn(f"The test must drop the keyspaces it creates: left behind {left}")


class OwnNode(OneNode):
    """One server for a single test.

    For a test that changes its server in a way that cannot be undone for the tests after it.
    """
    scope = "function"


class ClockNode(SharedNode):
    """One server shared by the tests of a suite that move its clocks."""
