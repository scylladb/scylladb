#
# Copyright (C) 2022-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Test rejoin of a server after it was stopped suddenly (crash-like)
"""
from test.cluster.cluster_specs import ThreeRacks, use_cluster
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

pytestmark = use_cluster(ThreeRacks)


async def test_start_after_sudden_stop(manager: ScyllaClusterManager, random_tables) -> None:
    """Tests a server can rejoin the cluster after being stopped suddenly"""
    servers = await manager.running_servers()
    table = await random_tables.add_table(ncolumns=5)
    await manager.server_stop(servers[0].server_id, convict=True)
    await table.add_column()
    await manager.server_start(servers[0].server_id)
    await random_tables.verify_schema()
