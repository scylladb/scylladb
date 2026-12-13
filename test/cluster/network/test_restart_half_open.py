#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import logging
import time

import pytest
from cassandra import WriteFailure
from cassandra.policies import FallthroughRetryPolicy
from cassandra.query import SimpleStatement

from test.cluster.network.util import heal_and_wait_all_up
from test.cluster.test_strong_consistency import DEFAULT_CMDLINE, get_table_raft_group_id
from test.cluster.util import ensure_raft_group_leader_on, new_test_keyspace
from test.pylib.network_proxy import NetworkProxy
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT_S = 120


@pytest.mark.skip_mode('release', "error injections aren't enabled in release mode")
async def test_request_on_half_open_connection_fails_when_restart_is_noticed(manager: ScyllaClusterManager, network_proxy: NetworkProxy):
    """
    Verify that a request waiting for a reply on a connection to a crashed host fails as
    soon as the node notices that the host is back, not when the request times out.

    Idea: after a host crash the connections to it stay open on the other side, and a
    request sent before the crash waits on such a connection for a reply which never comes.
    The node which sent it must not wait for the request's own timeout or for the TCP
    keepalive once it knows that the peer has restarted.

    Setup: 3 nodes behind the network proxy, a strongly consistent table of RF=3 with one
    tablet. The failure detector timeout is long, so the restarted node is never marked
    down, and the write timeout is two minutes.

    A write forwarded to the leader is held there. The proxy hides the leader's death from
    the forwarding node, and the leader is killed and started again. When the forwarding
    node has processed the restart, the write must have failed with WriteFailure well
    before its timeout.
    """
    write_hold = "sc_coordinator_wait_before_begin_mutate"
    config = {'failure_detector_timeout_in_ms': 300_000, 'write_request_timeout_in_ms': REQUEST_TIMEOUT_S * 1000}
    servers = await manager.servers_add(3, config=config, auto_rack_dc='dc1',
                                        cmdline=DEFAULT_CMDLINE + ['--logger-log-level', 'storage_service=debug'])
    forwarder, leader, _ = servers
    cql, hosts = await manager.get_ready_cql(servers)
    ks_opts = ("WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
               " AND tablets = {'initial': 1} AND consistency = 'global'")
    async with new_test_keyspace(manager, ks_opts) as ks:
        table = f"{ks}.test"
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v int)")
        group_id = await get_table_raft_group_id(manager, ks, "test")
        await ensure_raft_group_leader_on(manager, leader, group_id)
        forwarder_log = await manager.server_open_log(forwarder.server_id)

        # A forwarded write waits for the leader's reply.
        insert = SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES (1, 1)", retry_policy=FallthroughRetryPolicy())
        await manager.api.enable_injection(leader.ip_addr, write_hold, one_shot=True)
        write = asyncio.ensure_future(cql.run_async(insert, host=hosts[0], timeout=2 * REQUEST_TIMEOUT_S))
        await manager.api.wait_for_injection_enter(leader.ip_addr, write_hold)

        # The leader's host "crashes" and comes back.
        assert await network_proxy.orphan(leader.ip_addr, forwarder.ip_addr) > 0
        mark = await forwarder_log.mark()
        await manager.server_stop(leader.server_id, convict=False)
        assert not write.done()
        await manager.server_start(leader.server_id)
        await forwarder_log.wait_for("Notify node .* has been down", from_mark=mark, timeout=60)
        noticed = time.monotonic()

        with pytest.raises(WriteFailure, match="while forwarding"):
            await asyncio.wait_for(write, timeout=REQUEST_TIMEOUT_S / 4)
        logger.info("The write failed %.1f s after the restart was noticed", time.monotonic() - noticed)


@pytest.mark.skip_mode('release', "error injections aren't enabled in release mode")
async def test_request_on_half_open_connection_fails_when_unreachable_peer_is_marked_down(manager: ScyllaClusterManager,
                                                                                         network_proxy: NetworkProxy):
    """
    Verify that a request waiting for a reply on a connection to a crashed host fails when
    the failure detector marks the host down, if the host came back but cannot be reached.

    Idea: a node which sees a peer restarted keeps its working connections to the peer. A
    half-open one is found by sending on it, which needs the restarted host to answer. When
    nothing sent to the peer arrives, the connection must still go, with the peer's
    conviction by the failure detector, as for any node which stopped answering.

    Setup: 3 nodes behind the network proxy, a strongly consistent table of RF=3 with one
    tablet, the default failure detector timeout (20 s) and a write timeout of two minutes.

    A write forwarded to the leader is held there. The proxy hides the leader's death from
    the forwarding node and withholds everything the forwarding node sends to the leader.
    The leader is killed and started again, the forwarding node sees the restart in gossip,
    and the write must fail with WriteFailure well before its timeout.
    """
    write_hold = "sc_coordinator_wait_before_begin_mutate"
    servers = await manager.servers_add(3, config={'write_request_timeout_in_ms': REQUEST_TIMEOUT_S * 1000}, auto_rack_dc='dc1',
                                        cmdline=DEFAULT_CMDLINE + ['--logger-log-level', 'storage_service=debug'])
    forwarder, leader, _ = servers
    cql, hosts = await manager.get_ready_cql(servers)
    ks_opts = ("WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
               " AND tablets = {'initial': 1} AND consistency = 'global'")
    async with new_test_keyspace(manager, ks_opts) as ks:
        table = f"{ks}.test"
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v int)")
        group_id = await get_table_raft_group_id(manager, ks, "test")
        await ensure_raft_group_leader_on(manager, leader, group_id)
        forwarder_log = await manager.server_open_log(forwarder.server_id)

        # A forwarded write waits for the leader's reply.
        insert = SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES (1, 1)", retry_policy=FallthroughRetryPolicy())
        await manager.api.enable_injection(leader.ip_addr, write_hold, one_shot=True)
        write = asyncio.ensure_future(cql.run_async(insert, host=hosts[0], timeout=2 * REQUEST_TIMEOUT_S))
        await manager.api.wait_for_injection_enter(leader.ip_addr, write_hold)

        # The leader's host "crashes" and comes back, out of the forwarding node's reach.
        assert await network_proxy.orphan(leader.ip_addr, forwarder.ip_addr) > 0
        await network_proxy.cut(forwarder.ip_addr, leader.ip_addr)
        mark = await forwarder_log.mark()
        await manager.server_stop(leader.server_id, convict=False)
        assert not write.done()
        start = asyncio.ensure_future(manager.server_start(leader.server_id))
        try:
            await forwarder_log.wait_for("Notify node .* has been down", from_mark=mark, timeout=60)
            noticed = time.monotonic()
            with pytest.raises(WriteFailure, match="while forwarding"):
                await asyncio.wait_for(write, timeout=REQUEST_TIMEOUT_S / 2)
            logger.info("The write failed %.1f s after the restart was noticed", time.monotonic() - noticed)
        finally:
            await network_proxy.heal()
            await start
            await heal_and_wait_all_up(manager, network_proxy, servers)
