#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import time

import pytest
from cassandra.protocol import InvalidRequest

from test.cluster.util import new_test_keyspace, reconnect_driver
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for_cql_and_get_hosts, wait_for_feature


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_bson_type_needs_cluster_feature(manager: ScyllaClusterManager) -> None:
    """The bson type can't be put into the schema until the BSON_TYPE cluster
       feature is enabled: a node that does not know the type could not read
       a schema that has it.
    """
    server = await manager.server_add(config={
        'error_injections_at_startup': [{'name': 'suppress_features', 'value': 'BSON_TYPE'}],
    })
    cql = manager.get_cql()
    not_yet = "bson type cannot be used until all the nodes"

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (p int PRIMARY KEY, b blob)")
        await cql.run_async(f"CREATE TYPE {ks}.u (a int)")
        for statement in [f"CREATE TABLE {ks}.t2 (p int PRIMARY KEY, doc bson)",
                          f"CREATE TABLE {ks}.t2 (p int PRIMARY KEY, docs list<frozen<tuple<int, bson>>>)",
                          f"ALTER TABLE {ks}.t ADD doc bson",
                          f"CREATE TYPE {ks}.u2 (doc bson)",
                          f"ALTER TYPE {ks}.u ADD doc bson"]:
            with pytest.raises(InvalidRequest, match=not_yet):
                await cql.run_async(statement)

        # Lift the suppression, as an upgrade of the last node would.
        await manager.server_stop_gracefully(server.server_id)
        await manager.server_update_config(server.server_id, 'error_injections_at_startup', [])
        await manager.server_start(server.server_id)
        cql = await reconnect_driver(manager)
        hosts = await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)
        await wait_for_feature('BSON_TYPE', cql, hosts[0], time.time() + 60)

        await cql.run_async(f"CREATE TABLE {ks}.t2 (p int PRIMARY KEY, doc bson)")
        await cql.run_async(f"ALTER TABLE {ks}.t ADD doc bson")
        await cql.run_async(f"ALTER TYPE {ks}.u ADD doc bson")
        await cql.run_async(f"CREATE TYPE {ks}.u2 (doc bson)")
