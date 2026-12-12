#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
from collections import defaultdict

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.internal_types import ServerInfo, HostID
from test.pylib.rest_client import read_barrier
from typing import NamedTuple, Optional

class TabletReplicas(NamedTuple):
    last_token: int
    replicas: list[tuple[HostID, int]]
    # The tablet's raft group of a strongly consistent table, None for any other table.
    raft_group_id: Optional[str] = None

async def get_base_table(manager: ScyllaClusterManager, table_id, host=None):
    """
    Returns the table whose tablet map the given table uses: its base table if it is
    co-located with one, otherwise the table itself.

    :param host: the node to query. By default, the driver picks one, which may not
                 have applied the latest group0 changes yet.
    """
    rows = await manager.get_cql().run_async(f"SELECT base_table FROM system.tablets where table_id = {table_id}",
                                             host=host)
    if len(rows) > 0 and rows[0].base_table:
        return rows[0].base_table
    return table_id

async def get_all_tablet_replicas(manager: ScyllaClusterManager, server: ServerInfo, keyspace_name: str, table_name: str, is_view: bool = False) -> list[TabletReplicas]:
    """
    Retrieves the tablet distribution for a given table.
    This call is guaranteed to see all prior changes applied to group0 tables.

    :param server: server to query. Can be any live node.
    """

    host = manager.get_cql().cluster.metadata.get_host(server.ip_addr)

    # read_barrier is needed to ensure that local tablet metadata on the queried node
    # reflects the finalized tablet movement.
    await read_barrier(manager.api, server.ip_addr)

    table_id = await manager.get_table_or_view_id(keyspace_name, table_name)
    table_id = await get_base_table(manager, table_id, host)
    # system.tablets has the raft_group_id column only with strongly consistent tables enabled,
    # so it can't be named in the query.
    rows = await manager.get_cql().run_async(f"SELECT * FROM system.tablets where "
                                       f"table_id = {table_id}", host=host)
    def raft_group_id(row):
        group_id = getattr(row, "raft_group_id", None)
        return str(group_id) if group_id is not None else None
    return [TabletReplicas(
        last_token=x.last_token,
        replicas=[(HostID(str(host)), shard) for (host, shard) in x.replicas],
        raft_group_id=raft_group_id(x),
    ) for x in rows]

async def get_replica_count_by_host(manager: ScyllaClusterManager, server: ServerInfo, keyspace_name: str, table_name: str, is_view: bool = False) -> dict[HostID, int]:
    """
    Retrieves the count of tablet replicas per host for a given table.

    :param server: server to query. Can be any live node.
    """
    result = defaultdict(int)
    for tablet in await get_all_tablet_replicas(manager, server, keyspace_name, table_name, is_view):
        for host, shard in tablet.replicas:
            result[host] += 1
    return result

async def get_tablet_replicas(manager: ScyllaClusterManager, server: ServerInfo, keyspace_name: str, table_name: str, token: int) -> list[tuple[HostID, int]]:
    """
    Gets tablet replicas of the tablet which owns a given token of a given table.
    This call is guaranteed to see all prior changes applied to group0 tables.

    :param server: server to query. Can be any live node.
    """
    rows = await get_all_tablet_replicas(manager, server, keyspace_name, table_name)
    for row in rows:
        if row.last_token >= token:
            return row.replicas
    return []


async def get_tablet_replica(manager: ScyllaClusterManager, server: ServerInfo, keyspace_name: str, table_name: str, token: int) -> tuple[HostID, int]:
    """
    Get the first replica of the tablet which owns a given token of a given table.
    This call is guaranteed to see all prior changes applied to group0 tables.

    :param server: server to query. Can be any live node.
    """
    replicas = await get_tablet_replicas(manager, server, keyspace_name, table_name, token)
    return replicas[0]

async def get_tablet_info(manager: ScyllaClusterManager, server: ServerInfo, keyspace_name: str, table_name: str, token: int) -> list[tuple[HostID, int]]:
    """
    Gets the tablet information of the tablet which owns a given token of a given table.
    This call is guaranteed to see all prior changes applied to group0 tables.

    :param server: server to query. Can be any live node.
    """

    host = manager.get_cql().cluster.metadata.get_host(server.ip_addr)

    # read_barrier is needed to ensure that local tablet metadata on the queried node
    # reflects the finalized tablet movement.
    await read_barrier(manager.api, server.ip_addr)

    table_id = await manager.get_table_or_view_id(keyspace_name, table_name)
    table_id = await get_base_table(manager, table_id, host)

    rows = await manager.get_cql().run_async(f"SELECT * FROM system.tablets where table_id = {table_id}", host=host)
    for row in rows:
        if row.last_token >= token:
            return row
    return None

async def get_tablet_count(manager: ScyllaClusterManager, server: ServerInfo, keyspace_name: str, table_name: str):
    host = manager.cql.cluster.metadata.get_host(server.ip_addr)

    # read_barrier is needed to ensure that local tablet metadata on the queried node
    # reflects the finalized tablet movement.
    await read_barrier(manager.api, server.ip_addr)

    table_id = await manager.get_table_or_view_id(keyspace_name, table_name)
    table_id = await get_base_table(manager, table_id, host)
    rows = await manager.cql.run_async(f"SELECT tablet_count FROM system.tablets where "
                                       f"table_id = {table_id}", host=host)
    return rows[0].tablet_count if len(rows) > 0 else 0
