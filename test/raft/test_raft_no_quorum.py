#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import logging

import pytest
import asyncio
from test import DEBUG_MODES, SANITIZE_MODE
from test.cluster.cluster_specs import EmptyCluster, use_cluster
from test.pylib.internal_types import ServerNum
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import inject_error_one_shot, InjectionHandler, read_barrier
from test.cluster.util import create_new_test_keyspace

pytestmark = use_cluster(EmptyCluster)

logger = logging.getLogger(__name__)


@pytest.fixture(name="raft_op_timeout")  # avoid the W0621:redefined-outer-name pylint warning
def fixture_raft_op_timeout(build_mode):
    if build_mode in DEBUG_MODES:
        return 10000
    return 2000 if build_mode == SANITIZE_MODE else 1000


async def update_group0_raft_op_timeout(server_id: ServerNum, manager: ScyllaClusterManager, timeout: int) -> None:
    logger.info(f"Updating group0_raft_op_timeout_in_ms on server {server_id} to {timeout}")
    running_ids = [srv.server_id for srv in await manager.running_servers()]
    if server_id in running_ids:
        # If the node is alive, server_update_config only sends the SIGHUP signal to the Scylla process, so awaiting it
        # doesn't guarantee that the new config file is active. Work around this by looking at the logs.
        log_file = await manager.server_open_log(server_id)
        mark = await log_file.mark()
        await manager.server_update_config(server_id, 'group0_raft_op_timeout_in_ms', timeout)
        await log_file.wait_for("completed re-reading configuration file", from_mark=mark, timeout=60)
    else:
        await manager.server_update_config(server_id, 'group0_raft_op_timeout_in_ms', timeout)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='aarch64/debug is unpredictably slow', platform_key='aarch64')
async def test_cannot_add_new_node(manager: ScyllaClusterManager, raft_op_timeout: int) -> None:
    # This test makes sure that trying to add a new node fails with timeout
    # if the majority of the cluster is not available.
    # To exercise this, we start with a cluster of five nodes. This setup lets us check two situations:
    # one where the new node's join request goes to the leader of the cluster, and
    # another where it goes to a non-leader. Initially, the first node we start
    # becomes the leader. Then, we shut down the last three nodes.
    # This means the new node's request could be handled by either of the
    # first two nodes, depending on which one responds first to the discovery request
    # in persistent_discovery::run.
    # In the second case the non-leader's read barrier waits for the leader's reply.
    # Without a majority the leader doesn't reply, so the read barrier's timeout
    # ends that wait.

    config = {
        'direct_failure_detector_ping_timeout_in_ms': 300,
        'error_injections_at_startup': [
            {
                'name': 'raft-group-registry-fd-threshold-in-ms',
                'value': '500'
            }
        ]
    }
    logger.info("starting a first node (the leader)")
    servers = [await manager.server_add(config=config)]

    logger.info("starting a second node (a follower)")
    servers += [await manager.server_add(config=config)]

    logger.info("starting other three nodes")
    servers += await manager.servers_add(servers_num=3)

    logger.info("stopping the last three nodes")
    await asyncio.gather(manager.server_stop_gracefully(servers[2].server_id),
                         manager.server_stop_gracefully(servers[3].server_id),
                         manager.server_stop_gracefully(servers[4].server_id))

    # Do it here to prevent unexpected timeouts before quorum loss.
    await asyncio.gather(*(update_group0_raft_op_timeout(srv.server_id, manager, raft_op_timeout)
                           for srv in servers[:2]))

    logger.info("starting a sixth node with no quorum")
    # Which stage of the group0 operation trips the timeout depends on what else the
    # handling node has in flight: the read barrier when the operation runs alone, one of
    # the group0 mutexes when it has to queue behind an operation that cannot commit
    # without a quorum. All of them report the same reason, which is what this asserts.
    await manager.server_add(expected_error=r"raft operation \[[^\]]*\] timed out, there is no raft quorum",
                             timeout=60)

    logger.info("done")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='aarch64/debug is unpredictably slow', platform_key='aarch64')
async def test_quorum_lost_during_node_join(manager: ScyllaClusterManager, raft_op_timeout: int) -> None:
    config = {
        'error_injections_at_startup': [
            {
                'name': 'raft-group-registry-fd-threshold-in-ms',
                'value': '500'
            }
        ]
    }
    logger.info("starting a first node (the leader)")
    servers = [await manager.server_add(config=config)]

    logger.info("starting second and third nodes (followers)")
    servers += await manager.servers_add(servers_num=2)

    logger.info(f"injecting join-node-before-add-entry into the leader node {servers[0]}")
    injection_handler = await inject_error_one_shot(manager.api, servers[0].ip_addr, 'join-node-before-add-entry')

    logger.info("starting a fourth node")
    fourth_node_future = asyncio.create_task(manager.server_add(
        seeds=[servers[0].ip_addr],
        expected_error="raft operation \\[add_entry\\] timed out, there is no raft quorum",
        timeout=60))

    logger.info(f"waiting for the leader node {servers[0]} to start handling the join request")
    await manager.api.wait_for_injection_enter(servers[0].ip_addr, "join-node-before-add-entry")

    logger.info("stopping the second and third nodes")
    await asyncio.gather(manager.server_stop_gracefully(servers[1].server_id),
                         manager.server_stop_gracefully(servers[2].server_id))

    # Do it here to prevent unexpected timeouts before quorum loss.
    await update_group0_raft_op_timeout(servers[0].server_id, manager, raft_op_timeout)

    logger.info("release join-node-before-add-entry injection")
    await injection_handler.message()

    logger.info("waiting for fourth node joining process to fail")
    await fourth_node_future


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='aarch64/debug is unpredictably slow', platform_key='aarch64')
async def test_quorum_lost_during_node_join_response_handler(manager: ScyllaClusterManager, raft_op_timeout: int) -> None:
    logger.info("starting a first node (the leader)")
    servers = [await manager.server_add()]

    logger.info("starting second and third nodes (followers)")
    servers += await manager.servers_add(servers_num=2)

    logger.info("adding a fourth node")
    servers += [await manager.server_add(config={
        'error_injections_at_startup': [
            {
                'name': 'raft-group-registry-fd-threshold-in-ms',
                'value': '500'
            },
            {
                'name': 'join-node-response_handler-before-read-barrier'
            }
        ]
    }, start=False)]

    logger.info("starting a fourth node")
    fourth_node_future = asyncio.create_task(
        manager.server_start(servers[3].server_id,
                             expected_error="raft operation \\[read_barrier\\] timed out, there is no raft quorum",
                             # Generous budget: it must cover the graceful stop of two nodes and
                             # the log waits below, all of which are slow in debug mode on a
                             # loaded machine.
                             timeout=120))

    logger.info(
        f"waiting for the fourth node {servers[3]} to hit join-node-response_handler-before-read-barrier")
    await manager.api.wait_for_injection_enter(servers[3].ip_addr, "join-node-response_handler-before-read-barrier")

    # The "there is no raft quorum" suffix in the read_barrier timeout error is produced only
    # if the joining node already knows the group 0 configuration. The configuration arrives
    # with the group 0 snapshot, which races with stopping the followers below - make sure
    # the snapshot is applied before we take the quorum away (SCYLLADB-3411).
    log_file = await manager.server_open_log(servers[3].server_id)
    await log_file.wait_for("transfer snapshot from .* completed", timeout=60)

    follower_host_ids = [str(await manager.get_host_id(srv.server_id)) for srv in servers[1:3]]
    # Make sure the joining node's failure detector saw the followers alive before we stop
    # them: a server that dies before its first successful ping is counted dead implicitly
    # and never logs the "as dead" transition we wait for below.
    for host_id in follower_host_ids:
        await log_file.wait_for(f"marking Raft server {host_id} as alive for raft groups", timeout=60)
    mark = await log_file.mark()

    logger.info("stopping the second and third nodes")
    await asyncio.gather(manager.server_stop_gracefully(servers[1].server_id),
                         manager.server_stop_gracefully(servers[2].server_id))

    # Make sure the joining node's failure detector noticed the quorum loss, so the
    # read_barrier timeout error deterministically carries the no-quorum message.
    for host_id in follower_host_ids:
        await log_file.wait_for(f"marking Raft server {host_id} as dead for raft groups",
                                from_mark=mark, timeout=60)

    # Do it here to prevent unexpected timeouts before quorum loss.
    await update_group0_raft_op_timeout(servers[3].server_id, manager, raft_op_timeout)

    logger.info("release join-node-response_handler-before-read-barrier injection")
    injection_handler = InjectionHandler(manager.api,
                                         'join-node-response_handler-before-read-barrier',
                                         servers[3].ip_addr)
    await injection_handler.message()

    logger.info("waiting for fourth node joining process to fail")
    await fourth_node_future


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='aarch64/debug is unpredictably slow', platform_key='aarch64')
async def test_cannot_run_operations(manager: ScyllaClusterManager, raft_op_timeout: int) -> None:
    logger.info("starting a first node (the leader)")
    servers = [await manager.server_add(config={
        'error_injections_at_startup': [
            {
                'name': 'raft-group-registry-fd-threshold-in-ms',
                'value': '500'
            }
        ]
    }, property_file={"dc": "dc1", "rack": "rack1"})]

    logger.info("starting second and third nodes (followers)")
    servers += await manager.servers_add(servers_num=2, property_file={"dc": "dc1", "rack": "rack2"})

    logger.info('create keyspace and table')
    ks = await create_new_test_keyspace(manager.get_cql(), "with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    await manager.get_cql().run_async(f'create table {ks}.test_table (pk int primary key)')

    logger.info("stopping the second and third nodes")
    await asyncio.gather(manager.server_stop_gracefully(servers[1].server_id),
                         manager.server_stop_gracefully(servers[2].server_id))

    # Do it here to prevent unexpected timeouts before quorum loss.
    await update_group0_raft_op_timeout(servers[0].server_id, manager, raft_op_timeout)

    # Which stage of the group0 operation trips the timeout depends on what else the node
    # has in flight: the read barrier when the operation runs alone, one of the group0
    # mutexes when it has to queue behind an operation that cannot commit without a
    # quorum. All of them report the same reason, which is what these assert.
    logger.info("attempting removenode for the second node")
    await manager.remove_node(servers[0].server_id, servers[1].server_id,
                            expected_error="timed out, there is no raft quorum",
                            timeout=60)

    logger.info("attempting decommission_node for the first node")
    await manager.decommission_node(servers[0].server_id,
                                    expected_error="timed out, there is no raft quorum",
                                    timeout=60)

    logger.info("attempting rebuild_node for the first node")
    await manager.rebuild_node(servers[0].server_id,
                            expected_error="timed out, there is no raft quorum",
                            timeout=60)

    with pytest.raises(Exception, match=r"raft operation \[[^\]]*\] timed out, "
                                        "there is no raft quorum, total voters count 3, alive voters count 1"):
        await manager.get_cql().run_async(f'drop table {ks}.test_table', timeout=60)

    logger.info("done")


@pytest.mark.skip_mode(mode='release', reason='dev mode is sufficient for this test')
@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='dev mode is sufficient for this test')
async def test_can_restart(manager: ScyllaClusterManager, raft_op_timeout: int) -> None:
    """
    Test that restarts work without group 0 quorum. Stop all five nodes and restart them one by one.

    The purpose of this test is to catch regressions that introduce a group 0 quorum requirement on the restart path.
    This could happen if we added code that, for example, adds a group 0 command or executes a group 0 read barrier.

    Note that a restarting node can add a group 0 command if it's upgrading (see e.g.
    system_distributed_keyspace::create_tables that can add a new table). However, we can safely assume that nodes never
    upgrade in quorum loss scenarios.
    """
    logger.info("Adding servers")
    servers = await manager.servers_add(5)

    logger.info(f"Stopping {servers}")
    await asyncio.gather(*(manager.server_stop(srv.server_id, convict=False) for srv in servers))

    # This ensures the read barriers below fail quickly without group 0 quorum.
    await asyncio.gather(*(update_group0_raft_op_timeout(srv.server_id, manager, raft_op_timeout) for srv in servers))

    logger.info(f"Restarting {servers[:2]} with no group 0 quorum")
    for idx, srv in enumerate(servers[:2]):
        await manager.server_start(srv.server_id)
        with pytest.raises(Exception, match="raft operation \\[read_barrier\\] timed out, "
                                            "there is no raft quorum, total voters count 5, "
                                            f"alive voters count {idx + 1}"):
            await read_barrier(manager.api, srv.ip_addr)

    # Increase the timeout back to 300s to ensure the new group 0 leader is elected before the first read barrier below
    # times out.
    await asyncio.gather(*(update_group0_raft_op_timeout(srv.server_id, manager, 300000) for srv in servers))

    logger.info(f"Restarting {servers[2:]} with group 0 quorum")
    for srv in servers[2:]:
        await manager.server_start(srv.server_id)
        await read_barrier(manager.api, srv.ip_addr)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_read_barrier_on_follower_times_out_waiting_for_leader(manager: ScyllaClusterManager) -> None:
    """
    A follower's read barrier asks the leader for a read index. The leader
    replies once a quorum confirms its leadership. Here both followers drop
    the leader's read_quorum requests, so the leader keeps leading but never
    replies. The read barrier's timeout must still end the follower's wait
    for the reply.

    Reproduces: SCYLLADB-6920.
    """

    follower_config = {"error_injections_at_startup": ["avoid_being_raft_leader"]}
    leader = await manager.server_add()
    followers = await manager.servers_add(2, config=follower_config)
    group0_id = (await manager.get_cql().run_async(
        "SELECT value FROM system.scylla_local WHERE key = 'raft_group0_id'"))[0].value

    leader_host_id = await manager.get_host_id(leader.server_id)
    assert await manager.api.get_raft_leader(followers[0].ip_addr) == leader_host_id

    injection = "raft_drop_incoming_read_quorum_for_specified_group"
    for srv in followers:
        await manager.api.enable_injection(srv.ip_addr, injection, one_shot=False,
                                           parameters={"value": str(group0_id)})

    logger.info(f"Running a read barrier on follower {followers[0]}")
    # Without the fix the read barrier waits for the leader's reply
    # long after its timeout.
    with pytest.raises(Exception, match=r"raft operation \[read_barrier\] timed out"):
        await asyncio.wait_for(read_barrier(manager.api, followers[0].ip_addr, timeout=1),
                               timeout=60)
