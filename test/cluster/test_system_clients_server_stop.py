#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""
Tests that a scan of system.clients is safe when a protocol server it lists
stops. The scans use the maintenance socket, whose server keeps running.

Reproduce SCYLLADB-5736.
"""

import contextlib
import socket

from cassandra.connection import UnixSocketEndPoint
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra.query import SimpleStatement

from test.pylib.driver_utils import safe_shutting_down
from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager


async def maintenance_cluster(manager: ScyllaClusterManager, server: ServerInfo):
    """Return a driver Cluster that connects to the maintenance socket of the server."""
    endpoint = UnixSocketEndPoint(await manager.server_get_maintenance_socket_path(server.server_id))
    return manager.con_gen([endpoint], load_balancing_policy=WhiteListRoundRobinPolicy([endpoint]))


async def test_disablebinary_during_paged_scan(manager: ScyllaClusterManager):
    """
    A scan which is paused between two pages keeps the data of all clients.
    Stopping the CQL server at that point must not abort the node, and the
    scan must be able to continue.
    """
    server = await manager.server_add()

    with safe_shutting_down(await maintenance_cluster(manager, server)) as cluster, contextlib.ExitStack() as stack:
        cql = cluster.connect()
        # Enough rows to fill the buffer of the reader, so that the scan can't finish early.
        for _ in range(200):
            stack.enter_context(socket.create_connection((server.ip_addr, 9042)))
        # The kernel accepts a connection before Scylla lists it.
        while cql.execute("SELECT count(*) FROM system.clients").one()[0] < 200:
            pass

        result = cql.execute(SimpleStatement("SELECT * FROM system.clients", fetch_size=1))
        assert result.has_more_pages

        await manager.api.disablebinary(server.ip_addr)

        while result.has_more_pages:
            result.fetch_next_page()
        assert not list(cql.execute("SELECT * FROM system.clients"))

    assert await manager.server_is_alive(server.server_id), "the node died after its CQL server stopped"
