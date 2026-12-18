#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import logging
import random
import time
from collections import Counter
import pytest

from cassandra.policies import WhiteListRoundRobinPolicy

from test import DEBUG_MODES
from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster import ReplaceConfig
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import read_barrier
from test.pylib.util import scale_timeout_by_mode, wait_for
from test.cluster.util import (get_coordinator_host_ids, get_current_group0_config,
                                ensure_group0_leader_on)


GROUP0_VOTERS_LIMIT = 5


async def get_number_of_voters(manager: ScyllaClusterManager, srv: ServerInfo):
    group0_members = await get_current_group0_config(manager, srv)
    return len([m for m in group0_members if m[1]])


# Make sure the algorithm works with different cluster sizes.
# (3, 1, 1) specifically checks that the largest DC doesn't get 2+ voters
# and keep half or more of all voters, which would make losing that DC unsafe.
@pytest.mark.parametrize('dc1_nodes,dc2_nodes,dc3_nodes', [
    pytest.param(3, 1, 1),
    pytest.param(6, 3, 3,
                 marks=pytest.mark.skip_mode(mode=DEBUG_MODES, reason='larger topology case is too slow in debug on minipcs')),
])
@pytest.mark.parametrize('stop_gracefully', [True, False])
async def test_raft_voters_multidc_kill_dc(
        manager: ScyllaClusterManager, dc1_nodes: int, dc2_nodes: int, dc3_nodes: int, stop_gracefully: bool):
    """
    Test the basic functionality of limited voters in a multi-DC cluster.

    All DCs should now have the same number of voters so the majority shouldn't be lost when one DC out of 3 goes out,
    even if the DC is disproportionally larger than the other two.

    Arrange:
        - create 2 smaller DCs and one large DC
        - the large DC has significantly more nodes than each smaller DC
    Act:
        - kill all the nodes in the large DC
        - this would cause the loss of majority in the cluster without the limited voters feature
    Assert:
        - test the group0 didn't lose the majority by sending a read barrier request to one of the smaller DCs
        - this should work as the large DC should now have the same number of voters as each of the smaller DCs
          (so the majority shouldn't be lost in this scenario)
    """

    config = {
        'endpoint_snitch': 'GossipingPropertyFileSnitch',
    }
    dc_setup = [
        {
            'property_file': {'dc': 'dc1', 'rack': 'rack1'},
            'num_nodes': dc1_nodes,
        },
        {
            'property_file': {'dc': 'dc2', 'rack': 'rack2'},
            'num_nodes': dc2_nodes,
        },
        {
            'property_file': {'dc': 'dc3', 'rack': 'rack3'},
            'num_nodes': dc3_nodes,
        },
    ]

    # Arrange: create DCs / servers

    dc_servers = []
    for dc in dc_setup:
        logging.info(f"Creating {dc['property_file']['dc']} with {dc['num_nodes']} nodes")
        dc_servers.append(await manager.servers_add(dc['num_nodes'], config=config,
                                                    property_file=dc['property_file']))

    assert len(dc_servers) == len(dc_setup)

    logging.info('Creating connections to all DCs')
    dc_cqls = []
    for servers in dc_servers:
        dc_cqls.append(manager.con_gen([servers[0].ip_addr],
                                       load_balancing_policy=WhiteListRoundRobinPolicy([servers[0].ip_addr])).connect())

    assert len(dc_cqls) == len(dc_servers)

    # Act: Kill all nodes in dc1

    logging.info('Killing all nodes in dc1')
    if stop_gracefully:
        await asyncio.gather(*(manager.server_stop_gracefully(srv.server_id) for srv in dc_servers[0]))
    else:
        await asyncio.gather(*(manager.server_stop(srv.server_id, convict=False) for srv in dc_servers[0]))

    # Assert: Verify that the majority has not been lost (we can change the topology)

    logging.info('Executing read barrier')
    await read_barrier(manager.api, dc_servers[1][0].ip_addr)


async def test_raft_limited_voters_retain_coordinator(manager: ScyllaClusterManager):
    """
    Test that the topology coordinator is retained as a voter when possible.

    This test ensures that if a voter needs to be removed and the topology coordinator
    is among the candidates for removal, the coordinator is prioritized to remain a voter.

    Arrange:
        - Create 2 DCs with 3 nodes each.
        - Retrieve the current topology coordinator.
    Act:
        - Add a third DC with 1 node.
        - This will require removing one voter from either DC1 or DC2.
    Assert:
        - Verify that the topology coordinator is retained as a voter.
    """

    # Arrange: Create a 3-node cluster with the limited voters feature disabled

    dc_setup = [
        {
            'property_file': {'dc': 'dc1', 'rack': 'rack1'},
            'num_nodes': 3,
        },
        {
            'property_file': {'dc': 'dc2', 'rack': 'rack2'},
            'num_nodes': 3,
        },
    ]

    dc_servers = []
    for dc in dc_setup:
        logging.info(
            f"Creating {dc['property_file']['dc']} with {dc['num_nodes']} nodes")
        dc_servers.append(await manager.servers_add(dc['num_nodes'],
                                                    property_file=dc['property_file']))

    assert len(dc_servers) == len(dc_setup)

    coordinator_ids = await get_coordinator_host_ids(manager)
    assert coordinator_ids, "At least 1 coordinator id should be found"

    coordinator_id = coordinator_ids[0]

    # Act: Add a new DC with one node

    logging.info('Adding a new DC with one node')
    await manager.servers_add(1, property_file={'dc': 'dc3', 'rack': 'rack3'})

    # Assert: Verify that the topology coordinator is still the voter

    group0_members = await get_current_group0_config(manager, dc_servers[0][0])
    assert any(m[0] == coordinator_id and m[1] for m in group0_members), \
        f"The coordinator {coordinator_id} should be a voter (but is not)"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_raft_voters_stop_leader_keeps_quorum(manager: ScyllaClusterManager, build_mode: str):
    """
    Gracefully stopping the group0 leader must not leave the cluster without
    quorum (SCYLLADB-3026).

    On shutdown the leader announces STATUS=SHUTDOWN and drops out of its own
    get_live_members() while staying group0 coordinator. A voter refresh in that
    window runs update_nodes() with self absent, so calc_voters_max caps voters at
    1: a healthy node is demoted and the dead leader keeps its vote, leaving
    voters = {dead_leader, 1 alive} — permanent no-quorum.
    """

    # 3-node cluster. 1s tablet-load-stats refresh lands the periodic voter refresh inside the short shutdown window
    # (default 60s is too coarse). It is just a convenient periodic trigger - if that subsystem changes, another way of
    # triggering the voter refresh in the window is needed.
    config = {'tablet_load_stats_refresh_interval_in_seconds': 1}
    servers = await manager.servers_add(3, config=config)
    assert len(servers) == 3

    # Pin the group0 leader so we know which node drives the refresh.
    leader = servers[0]
    await ensure_group0_leader_on(manager, leader)

    leader_host_id = await manager.get_host_id(leader.server_id)
    survivor = servers[1]
    logging.info(f"Leader: {leader} (host_id={leader_host_id}), survivor: {survivor}")

    leader_log = await manager.server_open_log(leader.server_id)

    # Sanity: all 3 nodes are voters up front, so a demotion in the window shows up as a drop in the voter count.
    assert await get_number_of_voters(manager, survivor) == 3

    # Pause the leader right after it announces STATUS=SHUTDOWN (self excluded from
    # its own live members) but before the topology coordinator fiber is aborted.
    injection = 'gossiper_pause_after_shutdown_announce'
    await manager.api.enable_injection(leader.ip_addr, injection, one_shot=True)

    # Drain via REST (mirrors the field incident). Drain commits STATUS=SHUTDOWN
    # while the node is still alive, so self is excluded from get_live_members() in
    # the window. (A plain SIGTERM aborts gossip before the STATUS commits, so the
    # bug does not fire.) Drain blocks in the injection, so run it as a task.
    drain_task = asyncio.create_task(
        manager.api.client.post("/storage_service/drain", host=leader.ip_addr))

    await manager.api.wait_for_injection_enter(leader.ip_addr, injection)
    logging.info("Leader paused in the post-shutdown-announce window")

    mark = await leader_log.mark()

    # In-window the tablet-load-stats refresher (1s) wakes the voter refresher; with the bug, update_nodes() runs
    # with self absent and demotes a healthy node while the dead leader keeps its vote. Wait for two completed
    # refreshes rather than a fixed timeout: refreshes are serialized by the voter lock, so the second one provably
    # started - and read the gossiper live members - after the mark, i.e. inside the window, while the first one
    # might have already been in flight when the window opened.
    refresh_done = 'group0_voter_handler - Voter update done'

    async def two_refreshes_done() -> bool | None:
        return len(await leader_log.grep(refresh_done, from_mark=mark)) >= 2 or None

    refresh_timeout = scale_timeout_by_mode(build_mode, 60)
    await wait_for(two_refreshes_done, deadline=time.time() + refresh_timeout)
    logging.info("Two voter refreshes completed inside the shutdown window")

    # A voter refresh provably ran inside the window, so with the bug the demotion is already committed by now.
    assert await get_number_of_voters(manager, survivor) == 3, \
        "Healthy node demoted during the leader shutdown window (SCYLLADB-3026 reproduced)"
    # Release the pause; drain stops gossip and the peers mark the leader dead.
    await manager.api.message_injection(leader.ip_addr, injection)
    await drain_task

    # Stop the process so the cluster sees the leader as permanently down.
    await manager.server_stop_gracefully(leader.server_id)

    # A read barrier on a survivor must succeed. With the bug the config is
    # {dead_leader (voter), survivor (voter), 1 non-voter} — 2 voters, 1 alive —
    # and the barrier fails with "there is no raft quorum, total voters count 2,
    # alive voters count 1". Short timeout so a quorum loss surfaces fast.
    barrier_timeout = scale_timeout_by_mode(build_mode, 5)
    await read_barrier(manager.api, survivor.ip_addr, timeout=barrier_timeout)


@pytest.mark.parametrize('scenario', [
    pytest.param('two_racks', marks=pytest.mark.xfail(reason="SCYLLADB-7300")),
    'zero_token_rack3',
    'zero_token_in_lost_rack',
    pytest.param('zero_token_in_lost_rack_kill_all', marks=pytest.mark.xfail(reason="SCYLLADB-7300")),
])
async def test_raft_voters_kill_rack_with_two_voters_keeps_quorum(manager: ScyllaClusterManager, scenario: str):
    """
    Test that group 0 keeps the quorum when the 2 voters of a rack are killed at once.

    Arrange:
        - create a DC with 2 racks of 2 nodes each
        - two_racks: the voter calculator gives the cluster 3 voters, 2 in one rack and 1 in the other
        - zero_token_rack3: add a third rack with a single zero-token node, so all 5 nodes are voters (2 + 2 + 1)
        - zero_token_in_lost_rack(_kill_all): add a zero-token node to the rack with 2 voters, so all 5 nodes are
          voters (3 + 2)
    Act:
        - kill both token-owning nodes of a rack with 2 voters at once
        - zero_token_in_lost_rack_kill_all: kill the zero-token node of that rack too
    Assert:
        - the surviving nodes are running and see each other alive
        - group 0 didn't lose the quorum: a read barrier succeeds on each surviving node
        - a new node can join the lost rack by replacing a killed node

    The voter calculator tolerates only the loss of the rack with fewer voters (see group0_voter_calculator.hh),
    so two_racks fails with "there is no raft quorum". So does zero_token_in_lost_rack_kill_all, as only 2 of 5
    voters survive (SCYLLADB-7300). In the other zero-token scenarios 3 of 5 voters survive.
    """
    zero_token_config = {'join_ring': False}
    servers = await manager.servers_add(4, property_file=[{'dc': 'dc1', 'rack': f'rack{i // 2 + 1}'} for i in range(4)])
    if scenario == 'zero_token_rack3':
        servers.append(await manager.server_add(config=zero_token_config, property_file={'dc': 'dc1', 'rack': 'rack3'}))

    async def count_voters_by_rack() -> Counter:
        voters = {host_id for host_id, is_voter in await get_current_group0_config(manager, servers[0]) if is_voter}
        return Counter([srv.rack for srv in servers if str(await manager.get_host_id(srv.server_id)) in voters])

    logging.info('Checking the voters distribution')
    voters_by_rack = await count_voters_by_rack()
    expected_voters = [1, 2, 2] if scenario == 'zero_token_rack3' else [1, 2]
    assert sorted(voters_by_rack.values()) == expected_voters, f"Unexpected voters distribution: {voters_by_rack}"
    lost_rack = voters_by_rack.most_common(1)[0][0]
    victims = [srv for srv in servers if srv.rack == lost_rack]

    if scenario.startswith('zero_token_in_lost_rack'):
        logging.info(f'Adding a zero-token node to {lost_rack}')
        zero_token_node = await manager.server_add(config=zero_token_config, property_file=victims[0].property_file())
        servers.append(zero_token_node)
        voters_by_rack = await count_voters_by_rack()
        assert voters_by_rack[lost_rack] == 3 and voters_by_rack.total() == 5, f"Unexpected voters distribution: {voters_by_rack}"
        if scenario == 'zero_token_in_lost_rack_kill_all':
            victims.append(zero_token_node)

    survivors = [srv for srv in servers if srv not in victims]
    victim_host_ids = [await manager.get_host_id(srv.server_id) for srv in victims]

    logging.info('Checking the group 0 quorum')
    await asyncio.gather(*(read_barrier(manager.api, srv.ip_addr) for srv in servers))

    logging.info(f'Killing nodes in {lost_rack}: {victims}')
    # Kill them at once and without convicting: if the leader saw one victim down while another was still up,
    # it could move a vote to another rack, which is a different scenario.
    await asyncio.gather(*(manager.server_stop(srv.server_id, convict=False) for srv in victims))

    logging.info('Checking the alive nodes')
    assert {srv.server_id for srv in await manager.running_servers()} == {srv.server_id for srv in survivors}
    for srv in survivors:
        assert {s.ip_addr for s in survivors} <= set(await manager.api.get_alive_endpoints(srv.ip_addr))

    logging.info('Checking that group 0 kept the quorum')
    # Fails with "there is no raft quorum" if the killed nodes held the majority of voters.
    # With the quorum kept the barrier passes in seconds; the timeout only cuts short the 300s default on a loss.
    for srv in survivors:
        await read_barrier(manager.api, srv.ip_addr, timeout=60)

    # The topology coordinator cancels a bootstrap while dead nodes are in the cluster, so the new node joins
    # the lost rack by replacing a killed node, ignoring the other ones. Convict the killed nodes to skip waiting
    # for the gossiper to notice them.
    await asyncio.gather(*(manager.convict_on_all(host_id) for host_id in victim_host_ids))
    logging.info(f'Adding a new node to {lost_rack}')
    replace_cfg = ReplaceConfig(replaced_id=victims[0].server_id, reuse_ip_addr=False, use_host_id=True,
                                ignore_dead_nodes=victim_host_ids[1:])
    await manager.server_add(replace_cfg=replace_cfg, property_file=victims[0].property_file())
