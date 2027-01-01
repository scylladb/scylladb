#
# Copyright (C) 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""
Test clusters can restart fine after an RPC IP address change.
"""

from __future__ import annotations

import time
import asyncio
import logging
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import pytest
from cassandra.connection import DefaultEndPoint

from test.cluster.util import wait_for_token_ring_and_group0_consistency
from test.pylib.scylla_cluster import ReplaceConfig
from test.pylib.util import wait_for

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from test.pylib.random_tables import RandomTables
    from test.pylib.internal_types import IPAddress, ServerInfo, ServerNum
    from test.pylib.scylla_cluster_manager import ScyllaClusterManager


logger = logging.getLogger(__name__)

N_SERVERS = 2

@pytest.fixture
async def two_nodes_cluster(manager: ScyllaClusterManager) -> list[ServerNum]:
    logger.info(f"Booting initial 2-nodes cluster")
    servers = [srv.server_id for srv in await manager.servers_add(N_SERVERS, auto_rack_dc="dc1")]
    await wait_for_token_ring_and_group0_consistency(manager, time.time() + 30)
    return servers


@pytest.mark.replication_factor(N_SERVERS)
async def test_change_rpc_address(two_nodes_cluster: list[ServerNum],
                                  manager: ScyllaClusterManager,
                                  random_tables: RandomTables) -> None:
    """Sequentially stop two nodes, change their RPC IPs and start, check the cluster is functional."""

    table = await random_tables.add_table(ncolumns=5)

    # Scenario 1
    # ----------
    logger.info("Change RPC IP addresses sequentially")
    for server_id in two_nodes_cluster:
        logger.info("Change RPC IP address for server %s", server_id)

        # There is an issue with Python driver (probably related to scylladb/python-driver#170 and/or
        # scylladb/python-driver#230) which can cause reconnect failure after stopping one node.
        # As a workaround, close the connection and reconnect after starting the server.
        manager.driver_close()

        await manager.server_stop_gracefully(server_id)
        await manager.server_change_rpc_address(server_id)
        await manager.server_start(server_id)

        # Connect the Python driver back with updated IP address.
        await manager.driver_connect()
        await manager.get_ready_cql(await manager.running_servers())

        await table.add_column()
        await random_tables.verify_schema()

    await wait_for_token_ring_and_group0_consistency(manager=manager, deadline=time.time() + 30)

    # Scenario 2
    # ----------
    logger.info("Change RPC IP addresses for both servers simultaneously")

    manager.driver_close()

    await asyncio.gather(*[manager.server_stop_gracefully(server_id) for server_id in two_nodes_cluster])
    await asyncio.gather(*[manager.server_change_rpc_address(server_id) for server_id in two_nodes_cluster])
    for server_id in two_nodes_cluster:
        await manager.server_start(server_id)

    # Connect the Python driver back with updated IP addresses.
    await manager.driver_connect()
    await manager.get_ready_cql(await manager.running_servers())

    await table.add_column()
    await random_tables.verify_schema()

    await wait_for_token_ring_and_group0_consistency(manager=manager, deadline=time.time() + 30)


async def add_server_with_own_rpc_address(manager: ScyllaClusterManager) -> ServerInfo:
    """Add a node whose CQL address differs from its internode address."""
    server = await manager.server_add(start=False)
    rpc_address = await manager.server_change_rpc_address(server.server_id)
    await manager.server_start(server.server_id)
    return server._replace(rpc_address=rpc_address)


@asynccontextmanager
async def cql_node_events(manager: ScyllaClusterManager, rpc_address: IPAddress) -> AsyncIterator[list[tuple[str, str]]]:
    """Collect the (type, address) of the node events which the server at `rpc_address` sends."""
    events = []

    def on_event(event: dict) -> None:
        logger.info("CQL event %s", event)
        events.append((event["change_type"], event["address"][0]))

    cluster = manager.con_gen([rpc_address], manager.port, manager.use_ssl, manager.auth_provider)
    conn = await asyncio.to_thread(cluster.connection_factory, DefaultEndPoint(rpc_address, manager.port))
    try:
        await asyncio.to_thread(conn.register_watchers, {"TOPOLOGY_CHANGE": on_event, "STATUS_CHANGE": on_event})
        yield events
    finally:
        conn.close()
        cluster.shutdown()


async def wait_for_node_event(events: list[tuple[str, str]], change_type: str, server: ServerInfo, address: IPAddress, timeout: float = 60) -> None:
    """Wait for an event about `server`, check that it carries `address`, and forget the events so far."""
    async def received() -> str | None:
        return next((a for t, a in events if t == change_type and a in (server.ip_addr, server.rpc_address)), None)

    assert await wait_for(received, time.time() + timeout, label=change_type) == address, f"wrong address in {change_type}"
    events.clear()


async def test_node_events_carry_cql_address(manager: ScyllaClusterManager) -> None:
    """Drivers know a node by its CQL address, so node events must carry it, not the internode address.

    Reproduces SCYLLADB-6285.
    """
    s1 = await add_server_with_own_rpc_address(manager)
    s2 = await add_server_with_own_rpc_address(manager)

    async with cql_node_events(manager, s1.rpc_address) as events:
        s3 = await add_server_with_own_rpc_address(manager)
        await wait_for_node_event(events, "NEW_NODE", s3, s3.rpc_address)

        await manager.server_stop_gracefully(s3.server_id)
        await wait_for_node_event(events, "DOWN", s3, s3.rpc_address)

        await manager.server_start(s3.server_id)
        await wait_for_node_event(events, "UP", s3, s3.rpc_address)

        await manager.server_stop_gracefully(s3.server_id)

    # After this, no live node has the CQL address of s3 in gossip, only in system.peers.
    manager.driver_close()
    await asyncio.gather(*(manager.server_stop_gracefully(s.server_id) for s in (s1, s2)))
    await asyncio.gather(*(manager.server_start(s.server_id) for s in (s1, s2)))

    async with cql_node_events(manager, s1.rpc_address) as events:
        await manager.remove_node(s1.server_id, s3.server_id)
        await wait_for_node_event(events, "REMOVED_NODE", s3, s3.rpc_address)

        await manager.decommission_node(s2.server_id)
        await wait_for_node_event(events, "REMOVED_NODE", s2, s2.rpc_address)


async def test_node_events_with_shared_cql_address(manager: ScyllaClusterManager) -> None:
    """If a node advertises our own CQL address, its events must not carry it: a driver would take them for us."""
    s1 = await manager.server_add()
    async with cql_node_events(manager, s1.rpc_address) as events:
        s2 = await manager.server_add(config={"broadcast_rpc_address": s1.rpc_address}, connect_driver=False)
        s2 = s2._replace(rpc_address=s1.rpc_address)
        # Without a driver, server_add() doesn't wait for the node to join.
        await wait_for_node_event(events, "NEW_NODE", s2, s2.ip_addr, timeout=300)

        await manager.server_stop_gracefully(s2.server_id)
        await wait_for_node_event(events, "DOWN", s2, s2.ip_addr)


async def test_replaced_node_event_with_reused_cql_address(manager: ScyllaClusterManager) -> None:
    """If a new node takes over the CQL address of the node it replaces, the event about the old one must not look like removing the new one."""
    s1 = await manager.server_add()
    await manager.server_add()
    s3 = await add_server_with_own_rpc_address(manager)
    async with cql_node_events(manager, s1.rpc_address) as events:
        await manager.server_stop_gracefully(s3.server_id)
        await manager.server_add(replace_cfg=ReplaceConfig(replaced_id=s3.server_id, reuse_ip_addr=False, use_host_id=True),
                                 config={"broadcast_rpc_address": s3.rpc_address}, connect_driver=False)
        await wait_for_node_event(events, "REMOVED_NODE", s3, s3.ip_addr, timeout=300)


async def test_removed_node_event_with_cql_address_of_down_node(manager: ScyllaClusterManager) -> None:
    """The event about a removed node must not carry the CQL address of another member, even if that one is down."""
    s1, *_ = await manager.servers_add(3)
    s4 = await add_server_with_own_rpc_address(manager)
    async with cql_node_events(manager, s1.rpc_address) as events:
        s5 = await manager.server_add(config={"broadcast_rpc_address": s4.rpc_address}, connect_driver=False)
        # Without a driver, server_add() doesn't wait for the node to join.
        await wait_for_node_event(events, "NEW_NODE", s5, s5.ip_addr, timeout=300)

        await asyncio.gather(*(manager.server_stop_gracefully(s.server_id) for s in (s4, s5)))
        await manager.server_not_sees_other_server(s1.ip_addr, s5.ip_addr)
        await manager.remove_node(s1.server_id, s4.server_id, ignore_dead=[await manager.get_host_id(s5.server_id)])
        await wait_for_node_event(events, "REMOVED_NODE", s4, s4.ip_addr)


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_removed_node_event_with_cql_address_of_orphan(manager: ScyllaClusterManager) -> None:
    """A node which gossiped but never joined isn't a member, so its CQL address must not affect the event about a removed node."""
    s1 = await manager.server_add()
    s2 = await add_server_with_own_rpc_address(manager)
    orphan = await manager.server_add(start=False, config={"broadcast_rpc_address": s2.rpc_address,
                                                           "error_injections_at_startup": ["crash_before_group0_join"]})
    start = asyncio.create_task(manager.server_start(orphan.server_id, expected_error="deliberately crashed for orphan remover test"))

    async def gossip_has_orphan() -> bool | None:
        RPC_ADDRESS = 8 # gms::application_state::RPC_ADDRESS
        return any(state["application_state"] == RPC_ADDRESS and state["value"] == s2.rpc_address
                   for endpoint in await manager.api.get_endpoint_states(s1.ip_addr) if endpoint["addrs"] == orphan.ip_addr
                   for state in endpoint["application_state"]) or None
    await wait_for(gossip_has_orphan, time.time() + 60)
    await manager.api.message_injection(orphan.ip_addr, "crash_before_group0_join")
    await start
    await manager.server_not_sees_other_server(s1.ip_addr, orphan.ip_addr)

    async with cql_node_events(manager, s1.rpc_address) as events:
        await manager.decommission_node(s2.server_id)
        await wait_for_node_event(events, "REMOVED_NODE", s2, s2.rpc_address)
