#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import time

from test.cluster.util import new_test_keyspace, new_test_table, reconnect_driver
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for_cql_and_get_hosts


async def test_empty_element_in_vector_clustering_key(manager: ScyllaClusterManager) -> None:
    """An empty string is a valid text, also as an element of a vector. A row
    with such a vector in its clustering key can be written, so it must also be
    possible to read it, to flush it, and to replay it from the commitlog.
    Reproduces SCYLLADB-7779."""
    # The restart kills the node, so a write must be in the commitlog once acknowledged.
    server = await manager.server_add(config={'commitlog_sync': 'batch'})
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks, \
            new_test_table(manager, ks, "p int, v vector<text, 2>, PRIMARY KEY (p, v)") as table:
        async def check(cql):
            rows = await cql.run_async(f"SELECT v FROM {table} WHERE p = 0")
            assert [list(row.v) for row in rows] == [["", "b"], ["a", ""], ["a", "b"]]

        for v in ["['a', 'b']", "['a', '']", "['', 'b']"]:
            await cql.run_async(f"INSERT INTO {table} (p, v) VALUES (0, {v})")
        await check(cql)

        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)
        await check(cql)

        await manager.api.flush_keyspace(server.ip_addr, ks)
        await check(cql)
