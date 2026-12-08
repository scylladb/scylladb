#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Retry a replace or removenode after an earlier attempt failed.

Each test fails the first attempt in a controlled way, checks that the target
node is still a normal member, retries, and checks that the cluster is clean
at the end. A failed replace or removenode leaves the target node in
system.topology.ignore_nodes, so the retry runs with that leftover entry.
"""
import asyncio
import os
import time
from collections.abc import Coroutine
from dataclasses import dataclass
from typing import Any

import psutil
import pytest
from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement

from test.pylib.internal_types import HostID, ServerInfo, ServerUpState
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster import ReplaceConfig
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import async_rmtree, wait_for, wait_for_cql_and_get_hosts
from test.cluster.util import (BANNED_NOTIFICATION, create_new_test_keyspace, get_coordinator_host,
                               wait_for_no_pending_topology_transition,
                               wait_for_token_ring_and_group0_consistency)

pytestmark = pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')

ROWS = 100
PAUSE_COORDINATOR_INJECTION = 'topology_coordinator_pause_before_processing_backlog'
# Regexes. A cancelled or rolled back replacing node is banned once it is
# marked left, so it can exit on the ban notification before it logs the error.
CANCELLED_REPLACE_ERROR = f"request canceled because some required nodes are dead|{BANNED_NOTIFICATION}"
FAILED_REPLACE_ERROR = f"Replace failed. See earlier errors|{BANNED_NOTIFICATION}"
# Plain substrings. The removenode error names the failure path.
CANCELLED_REMOVENODE_ERROR = "Removenode failed. See earlier errors (Canceled. Dead nodes"
FAILED_REMOVENODE_STREAMING_ERROR = "Removenode failed. See earlier errors (Rolled back: Failed stream ranges"
CANCEL_LOG = "topology coordinator: no request can proceed"


@dataclass
class NodeOpCluster:
    """A cluster with one stopped node to replace or remove (target).

    dying_node starts alive and is in `live`. The cancel tests stop dying_node after
    the first request is queued, so the topology coordinator cancels that request.
    live[0] is never dying_node. The tests use live[0] as the removenode initiator
    and for system.topology reads.
    """
    manager: ScyllaClusterManager
    live: list[ServerInfo]
    target: ServerInfo
    target_id: HostID
    dying_node: ServerInfo
    dying_node_id: HostID
    keyspace: str


async def start_cluster(manager: ScyllaClusterManager, node_count: int) -> NodeOpCluster:
    """Start the cluster, write ROWS rows at RF 3 to a vnodes keyspace and stop the target node."""
    # With 3 nodes, live[0] can be dying_node.
    assert node_count >= 4
    servers = await manager.servers_add(node_count)
    # Pick target and dying_node among the non-coordinator nodes, so stopping them does not move the topology coordinator.
    coordinator = await get_coordinator_host(manager)
    non_coordinators = [server for server in servers if server.server_id != coordinator.server_id]
    target, dying_node = non_coordinators[-1], non_coordinators[-2]
    live = [server for server in servers if server != target]

    cql = manager.get_cql()
    keyspace = await create_new_test_keyspace(
        cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}")
    await cql.run_async(f"CREATE TABLE {keyspace}.t (pk int PRIMARY KEY, v int)")
    insert = cql.prepare(f"INSERT INTO {keyspace}.t (pk, v) VALUES (?, ?)")
    insert.consistency_level = ConsistencyLevel.ALL
    await asyncio.gather(*(cql.run_async(insert, [pk, pk]) for pk in range(ROWS)))

    target_id = await manager.get_host_id(target.server_id)
    dying_node_id = await manager.get_host_id(dying_node.server_id)
    await manager.server_stop(target.server_id, convict=True, seen_by=live)
    return NodeOpCluster(manager, live, target, target_id, dying_node, dying_node_id, keyspace)


async def query_topology(cluster: NodeOpCluster, query: str) -> list[Any]:
    """Run a query against system.topology on the first live node, after a read barrier."""
    server = cluster.live[0]
    await read_barrier(cluster.manager.api, server.ip_addr)
    host = (await wait_for_cql_and_get_hosts(cluster.manager.get_cql(), [server], time.time() + 60))[0]
    return await cluster.manager.get_cql().run_async(query, host=host)


async def get_node_state(cluster: NodeOpCluster, host_id: HostID) -> str | None:
    """The node's node_state in system.topology, or None without a row."""
    rows = await query_topology(
        cluster, f"SELECT node_state FROM system.topology WHERE key = 'topology' AND host_id = {host_id}")
    return rows[0].node_state if rows else None


async def get_ignore_nodes(cluster: NodeOpCluster) -> set[str]:
    """The host ids in system.topology.ignore_nodes."""
    rows = await query_topology(cluster, "SELECT ignore_nodes FROM system.topology WHERE key = 'topology'")
    return {str(host_id) for host_id in (rows[0].ignore_nodes or [])}


async def check_rows(cluster: NodeOpCluster, consistency: ConsistencyLevel) -> None:
    """A read at `consistency` returns all ROWS rows."""
    select = SimpleStatement(f"SELECT pk FROM {cluster.keyspace}.t", consistency_level=consistency)
    rows = await cluster.manager.get_cql().run_async(select)
    assert sorted(row.pk for row in rows) == list(range(ROWS))


async def check_rolled_back(cluster: NodeOpCluster) -> None:
    """The failed operation left the target normal, no transition is pending and the live nodes see each other."""
    await wait_for_no_pending_topology_transition(cluster.manager, time.time() + 120)
    assert await get_node_state(cluster, cluster.target_id) == "normal"
    await cluster.manager.servers_see_each_other(cluster.live)


async def check_left(cluster: NodeOpCluster, host_ids: list[HostID]) -> None:
    """The replaced or removed nodes are in the left state.

    A removenode returns when its request is done. The coordinator marks the
    node left in a later group 0 command, the one that ends the transition.
    """
    await wait_for_no_pending_topology_transition(cluster.manager, time.time() + 120)
    for host_id in host_ids:
        assert await get_node_state(cluster, host_id) == "left"


async def check_replaced(cluster: NodeOpCluster, replacing: ServerInfo) -> None:
    """The target left and every live node sees the replacing node as normal and up, under a new host id."""
    assert await get_node_state(cluster, cluster.target_id) == "left"
    replacing_id = await cluster.manager.get_host_id(replacing.server_id)
    assert replacing_id != cluster.target_id
    cql = cluster.manager.get_cql()

    async def replacing_node_normal_everywhere() -> bool | None:
        hosts = await wait_for_cql_and_get_hosts(cql, cluster.live, time.time() + 60)
        for host in hosts:
            rows = await cql.run_async(
                f"SELECT host_id, status, up FROM system.cluster_status WHERE peer = '{replacing.ip_addr}'", host=host)
            if not rows or str(rows[0].host_id) != replacing_id or rows[0].status != "NORMAL" or not rows[0].up:
                return None
        return True
    await wait_for(replacing_node_normal_everywhere, time.time() + 120)


async def check_clean(cluster: NodeOpCluster, gone_ids: list[HostID]) -> None:
    """The replaced and removed nodes left, ignore_nodes is empty and a read at CL=ALL returns the rows."""
    await wait_for_token_ring_and_group0_consistency(cluster.manager, time.time() + 120)
    await check_left(cluster, gone_ids)
    assert await get_ignore_nodes(cluster) == set()
    await check_rows(cluster, ConsistencyLevel.ALL)


async def remove_dying_node_and_check_clean(cluster: NodeOpCluster) -> None:
    """Remove dying_node, which the retry ignored and which is now banned, and check the cluster is clean.

    dying_node is still a replica until it is removed, so the first read is at QUORUM.
    """
    await check_rows(cluster, ConsistencyLevel.QUORUM)
    await cluster.manager.remove_node(cluster.live[0].server_id, cluster.dying_node.server_id)
    await check_clean(cluster, [cluster.target_id, cluster.dying_node_id])


async def fail_by_cancel(cluster: NodeOpCluster, operation: Coroutine) -> Any:
    """Start `operation`, then stop dying_node before the coordinator processes the request.

    A replace or removenode is rejected at once if a node that is not ignored
    is already down, so dying_node is stopped only after the request is queued.
    The coordinator then cancels every queued request. Removes dying_node from
    cluster.live. Returns what `operation` returns.
    """
    manager = cluster.manager
    # The pause is enabled on dying_node too, in case dying_node became the coordinator.
    await asyncio.gather(*(manager.api.enable_injection(server.ip_addr, PAUSE_COORDINATOR_INJECTION, one_shot=True)
                           for server in cluster.live))
    cluster.live.remove(cluster.dying_node)
    logs = [await manager.server_open_log(server.server_id) for server in cluster.live]
    marks = [await log.mark() for log in logs]
    operation_task = asyncio.create_task(operation)

    async def request_queued_or_operation_ended() -> bool | None:
        if operation_task.done():
            return True
        rows = await query_topology(cluster, "SELECT topology_request FROM system.topology WHERE key = 'topology'")
        return any(row.topology_request for row in rows) or None
    # A replacing node sends the join request only after it boots, and booting is slow in debug mode.
    # The paused coordinator aborts after 5 minutes without a message, so the deadline is 3 minutes.
    await wait_for(request_queued_or_operation_ended, time.time() + 180)
    if operation_task.done():
        # Raises the operation's own error, if it failed.
        await operation_task
        raise AssertionError("the operation ended before dying_node was stopped")

    await manager.server_stop(cluster.dying_node.server_id, convict=True, seen_by=cluster.live)
    await asyncio.gather(*(manager.api.message_injection(server.ip_addr, PAUSE_COORDINATOR_INJECTION)
                           for server in cluster.live))
    result = await operation_task
    # CANCELLED_REPLACE_ERROR also matches the ban notification, which a rolled back
    # replace gets too. Only the coordinator logs CANCEL_LOG, so CANCEL_LOG proves the cancel.
    cancels = [await log.grep(CANCEL_LOG, from_mark=mark) for log, mark in zip(logs, marks)]
    assert any(cancels), "the topology coordinator did not cancel the request"
    # Only the coordinator consumed the one-shot pause. Disable the pause on the other live nodes.
    await asyncio.gather(*(manager.api.disable_injection(server.ip_addr, PAUSE_COORDINATOR_INJECTION)
                           for server in cluster.live))
    return result


async def start_cluster_and_cancel_same_ip_replace(manager: ScyllaClusterManager) -> tuple[NodeOpCluster, ServerInfo]:
    """Start a 5-node cluster and fail a same-IP replace of the target by a cancel.

    Returns the cluster and the replacing node, which is stopped and holds the
    target's IP.
    """
    cluster = await start_cluster(manager, node_count=5)
    replace_cfg = ReplaceConfig(replaced_id=cluster.target.server_id, reuse_ip_addr=True, use_host_id=True)
    # Without these seeds the join request can go through dying_node, and
    # stopping it then fails the replace with "connection is closed" instead.
    seeds = [server.ip_addr for server in cluster.live if server != cluster.dying_node]
    replacing = await fail_by_cancel(cluster, manager.server_add(
        replace_cfg=replace_cfg, seeds=seeds, expected_error=CANCELLED_REPLACE_ERROR))
    await check_rolled_back(cluster)
    return cluster, replacing


async def restart_as_new_node(manager: ScyllaClusterManager, server: ServerInfo) -> None:
    """Restart a stopped replacing node as a new node at its IP.

    The workdir is wiped except conf, and replace_node_first_boot is dropped,
    so the node gets a new host id and bootstraps instead of replacing.
    The harness caches host ids, so manager.get_host_id() can return the old one.
    """
    await manager.server_remove_config_option(server.server_id, 'replace_node_first_boot')
    workdir = await manager.server_get_workdir(server.server_id)
    for entry in os.listdir(workdir):
        if entry != "conf":
            await async_rmtree(os.path.join(workdir, entry))
    await manager.server_start(server.server_id)


async def test_replace_after_cancelled_same_ip_replace(manager: ScyllaClusterManager) -> None:
    """A same-IP replace is cancelled because another node died. Retry the replace, ignoring the dead node."""
    cluster, _ = await start_cluster_and_cancel_same_ip_replace(manager)

    replace_cfg = ReplaceConfig(replaced_id=cluster.target.server_id, reuse_ip_addr=True, use_host_id=True,
                                ignore_dead_nodes=[cluster.dying_node_id])
    replacing = await manager.server_add(replace_cfg=replace_cfg)
    cluster.live.append(replacing)
    await check_replaced(cluster, replacing)
    await remove_dying_node_and_check_clean(cluster)


async def test_removenode_after_cancelled_same_ip_replace(manager: ScyllaClusterManager) -> None:
    """Remove the target after a cancelled same-IP replace, then join a new node at the target's IP.

    On 2025.1 before scylladb#26249 was fixed, the removenode failed with
    "endpoint state not found". The cancelled replacing node's gossip state
    overwrote the target's state, and removing the replacing node deleted both.
    """
    cluster, replacing = await start_cluster_and_cancel_same_ip_replace(manager)

    await manager.remove_node(cluster.live[0].server_id, cluster.target.server_id, [cluster.dying_node_id])
    await check_left(cluster, [cluster.target_id])
    await remove_dying_node_and_check_clean(cluster)

    await restart_as_new_node(manager, replacing)
    cluster.live.append(replacing)
    await manager.servers_see_each_other(cluster.live)
    await check_clean(cluster, [cluster.target_id, cluster.dying_node_id])


@pytest.mark.parametrize("reuse_ip_addr", [True, False], ids=["same_ip", "new_ip"])
async def test_replace_after_failed_replace_streaming(manager: ScyllaClusterManager, reuse_ip_addr: bool) -> None:
    """Streaming fails on the replacing node and the replace is rolled back. Replace again."""
    cluster = await start_cluster(manager, node_count=4)
    replace_cfg = ReplaceConfig(replaced_id=cluster.target.server_id, reuse_ip_addr=reuse_ip_addr, use_host_id=True)

    await manager.server_add(replace_cfg=replace_cfg, config={'error_injections_at_startup': ['stream_ranges_fail']},
                             expected_error=FAILED_REPLACE_ERROR)
    await check_rolled_back(cluster)

    replacing = await manager.server_add(replace_cfg=replace_cfg)
    cluster.live.append(replacing)
    await check_replaced(cluster, replacing)
    await check_clean(cluster, [cluster.target_id])


async def test_replace_after_replacing_node_killed(manager: ScyllaClusterManager) -> None:
    """The replacing node, at the target's IP, is killed just before it streams. Replace again at the same IP."""
    cluster = await start_cluster(manager, node_count=4)
    replace_cfg = ReplaceConfig(replaced_id=cluster.target.server_id, reuse_ip_addr=True, use_host_id=True)

    # stop_before_streaming SIGSTOPs the replacing node when it gets the stream_ranges command.
    frozen = await manager.server_add(replace_cfg=replace_cfg,
                                      config={'error_injections_at_startup': ['stop_before_streaming']},
                                      expected_server_up_state=ServerUpState.PROCESS_STARTED)
    await manager.wait_for_scylla_process_status(frozen.server_id, [psutil.STATUS_STOPPED], time.time() + 180)
    # convict=True would first ask the frozen node for its host id, and that REST call blocks.
    await manager.server_stop(frozen.server_id, convict=False)
    await check_rolled_back(cluster)

    replacing = await manager.server_add(replace_cfg=replace_cfg)
    cluster.live.append(replacing)
    await check_replaced(cluster, replacing)
    await check_clean(cluster, [cluster.target_id])


async def test_removenode_after_failed_removenode_streaming(manager: ScyllaClusterManager) -> None:
    """Streaming fails on one token owner and the removenode is rolled back. Remove again."""
    cluster = await start_cluster(manager, node_count=4)

    # Removenode sends stream_ranges to every normal node, so failing it on one of them fails the removenode.
    await manager.api.enable_injection(cluster.live[1].ip_addr, 'stream_ranges_fail', one_shot=True)
    await manager.remove_node(cluster.live[0].server_id, cluster.target.server_id,
                              expected_error=FAILED_REMOVENODE_STREAMING_ERROR)
    await check_rolled_back(cluster)

    await manager.remove_node(cluster.live[0].server_id, cluster.target.server_id)
    await check_clean(cluster, [cluster.target_id])


async def test_removenode_after_cancelled_removenode(manager: ScyllaClusterManager) -> None:
    """A removenode is cancelled because another node died. Remove again, ignoring the dead node."""
    cluster = await start_cluster(manager, node_count=5)

    await fail_by_cancel(cluster, manager.remove_node(cluster.live[0].server_id, cluster.target.server_id,
                                                      expected_error=CANCELLED_REMOVENODE_ERROR))
    await check_rolled_back(cluster)

    await manager.remove_node(cluster.live[0].server_id, cluster.target.server_id, [cluster.dying_node_id])
    await check_left(cluster, [cluster.target_id])
    await remove_dying_node_and_check_clean(cluster)
