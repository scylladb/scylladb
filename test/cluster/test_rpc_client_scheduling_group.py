#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import logging

from cassandra import ConsistencyLevel

from test.cluster.util import get_topology_coordinator, new_test_keyspace, new_test_table
from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)


async def bytes_received_by_group(manager: ScyllaClusterManager, server: ServerInfo) -> dict[str, float]:
    metrics = await manager.metrics.query(server.ip_addr)
    received = {g: metrics.get('scylla_network_bytes_received', {'group': g}) for g in ('gossip', 'sl:default')}
    assert None not in received.values(), f"missing metric: {received}"
    return received


async def test_read_replies_not_received_in_gossip_group(manager: ScyllaClusterManager) -> None:
    """Reproduces SCYLLADB-6454: replies to reads coordinated by the topology coordinator
    must not be processed in the gossip scheduling group."""
    servers = await manager.servers_add(3, auto_rack_dc="dc1")
    leader_id = await get_topology_coordinator(manager)
    host_ids = await asyncio.gather(*(manager.get_host_id(s.server_id) for s in servers))
    leader = next(s for s, h in zip(servers, host_ids) if h == leader_id)

    keys = 2000
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        cql = manager.get_cql()
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            insert = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
            await asyncio.gather(*(cql.run_async(insert, (k, k)) for k in range(keys)))

            leader_cql = await manager.get_cql_exclusive(leader)
            select = leader_cql.prepare(f"SELECT v FROM {table} WHERE pk = ?")
            select.consistency_level = ConsistencyLevel.ALL

            before = {s.server_id: await bytes_received_by_group(manager, s) for s in servers}
            await asyncio.gather(*(leader_cql.run_async(select, (k,)) for k in range(keys)))
            after = {s.server_id: await bytes_received_by_group(manager, s) for s in servers}

    rx = {s.server_id: {g: after[s.server_id][g] - before[s.server_id][g] for g in after[s.server_id]} for s in servers}
    logger.info(f"rx bytes by group during reads, leader is {leader.server_id}: {rx}")

    # Leaked replies are more than half of sl:default's bytes, which include the CQL requests. Raft and gossip traffic is far below a third.
    leader_rx = rx[leader.server_id]
    assert leader_rx['gossip'] < leader_rx['sl:default'] / 3, f"leader received during {keys} reads: {leader_rx}"
