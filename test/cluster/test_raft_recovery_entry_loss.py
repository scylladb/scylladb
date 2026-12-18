#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import logging
import time
import pytest

from cassandra.cluster import Session
from cassandra.pool import Host
from uuid import UUID
from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import get_host_api_address, read_barrier
from test.pylib.util import gather_safely, wait_for_cql_and_get_hosts
from test.cluster.util import check_system_topology_and_cdc_generations_v3_consistency, \
        check_token_ring_and_group0_consistency, delete_discovery_state_and_group0_id, delete_raft_group_data, \
        find_recovery_leader_after_apply_committed, reconnect_driver, wait_for_cdc_generations_publishing

async def get_group0_schema_version(cql: Session, h: Host) -> UUID | None:
    rs = await cql.run_async("select value from system.scylla_local where key = 'group0_schema_version'", host=h)
    if rs:
        return UUID(rs[0].value)
    return None

async def get_local_schema_version(cql: Session, h: Host) -> UUID:
    rs = await cql.run_async("select schema_version from system.local where key = 'local'", host=h)
    assert(rs)
    return rs[0].schema_version

async def test_raft_recovery_entry_loss(manager: ScyllaClusterManager):
    """
    Test that the Raft-based recovery procedure works correctly if some committed group 0 entry has been permanently
    lost (it has been committed only by dead nodes).

    1. Start a cluster with 5 nodes
    2. Create a scenario where nodes have the following group 0 states:
    - node 1: v1,
    - node 2: v2,
    - nodes 3-5: v3.
    3. Kill nodes 3-5 causing a permanent group 0 majority loss. We also permanently lose v3. After recovering majority,
    nodes 1-2 should have v2, which is the only safe option.
    4. Run the recovery procedure to recreate group 0 with nodes 1, 2 as the only members. We make sure node 2
    becomes the leader of new group 0 since it has a newer group 0 state. When node 1 joins new group 0, it receives
    a group 0 snapshot with v2 from node 2 and applies it. If node 1 became the leader, node 1 would end up with v1 and
    node 2 would end up with v2. The snapshot transfer from node 1 to node 2 would not do anything due to mutations from
    v2 having later timestamps.
    5. Check that node 1 has moved its group 0 state to v2.
    6. Remove nodes 3-5 from topology using the standard removenode procedure.
    7. Add a new node (a sanity check verifying that the cluster is functioning properly).

    Additionally, verify that no schema pulls take place during the recovery procedure at the end of the test. This is
    a regression test for https://github.com/scylladb/scylladb/issues/26569.
    """
    logging.info('Adding initial servers')
    servers = await manager.servers_add(5)
    live_servers = servers[:2]
    dead_servers = servers[2:]
    logging.info(f'Servers to survive majority loss: {live_servers}, servers to be killed: {dead_servers}')

    cql, hosts = await manager.get_ready_cql(servers)

    first_group0_id = (await cql.run_async(
            "SELECT value FROM system.scylla_local WHERE key = 'raft_group0_id'"))[0].value

    logging.info(f'Stopping {live_servers[0].server_id} to keep its group 0 state in v1')
    await manager.server_stop(live_servers[0].server_id, convict=False)

    logging.info('Creating keyspace ks1, moving the group 0 state to v2')
    await cql.run_async(
            "CREATE KEYSPACE ks1 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")

    logging.info(f'Waiting until {live_servers[1].server_id} moves its group 0 state to v2')
    host = [h for h in hosts if h.address == live_servers[1].ip_addr][0]
    await read_barrier(manager.api, get_host_api_address(host))

    logging.info(f'Stopping {live_servers[1].server_id} to keep its group 0 state in v2')
    await manager.server_stop(live_servers[1].server_id, convict=False)

    logging.info('Creating keyspace ks2, moving the group 0 state to v3')
    await cql.run_async(
            "CREATE KEYSPACE ks2 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")

    cql = await reconnect_driver(manager)
    dead_hosts = await wait_for_cql_and_get_hosts(cql, dead_servers, time.time() + 60)

    logging.info(f'Waiting until {dead_servers} move their group 0 state to v3')
    await asyncio.gather(*(read_barrier(manager.api, get_host_api_address(host)) for host in dead_hosts))

    v_group0 = await get_group0_schema_version(cql, dead_hosts[0])
    logging.info(f'Found group 0 schema version {v_group0}')

    logging.info(f'Killing {dead_servers}')
    await asyncio.gather(*(manager.server_stop(server_id=srv.server_id, convict=False) for srv in dead_servers))

    logging.info(f'Starting {live_servers}')
    await asyncio.gather(*(manager.server_start(server_id=srv.server_id) for srv in live_servers))

    cql = await reconnect_driver(manager)
    hosts = await wait_for_cql_and_get_hosts(cql, live_servers, time.time() + 60)

    v_node1 = await get_local_schema_version(cql, hosts[0])
    logging.info(f'Found schema version {v_node1} on {live_servers[0].server_id}')
    v_node2 = await get_local_schema_version(cql, hosts[1])
    logging.info(f'Found schema version {v_node2} on {live_servers[1].server_id}')
    assert v_group0 != v_node1 and v_node1 != v_node2 and v_node2 != v_group0

    logging.info('Starting the recovery procedure')

    logging.info(f'Finding the recovery leader among {live_servers}')
    recovery_leader = await find_recovery_leader_after_apply_committed(manager, live_servers)
    assert recovery_leader.server_id == live_servers[1].server_id, \
        f'{live_servers[1]} has the newest group 0 state, but {recovery_leader} was chosen as the recovery leader'

    logging.info(f'Deleting the persistent discovery state and group 0 ID on {live_servers}')
    await gather_safely(*(delete_discovery_state_and_group0_id(cql, h) for h in hosts))

    recovery_leader_id = await manager.get_host_id(recovery_leader.server_id)

    async def set_recovery_leader(srv: ServerInfo):
        await manager.server_update_config(srv.server_id, 'recovery_leader', recovery_leader_id)

    logging.info(f'Restarting {live_servers[::-1]} with recovery leader {live_servers[1].server_id}')
    await manager.rolling_restart(live_servers[::-1], with_down=set_recovery_leader)

    # Restart again to check that noninitial restarts with recovery_leader work. Noninitial restarts should not break
    # the recovery procedure. Note that nodes join the new group 0 only during the first restart with
    # recovery_leader, so the following restarts have a different execution path.
    logging.info(f'Restarting {live_servers[::-1]} again')
    await manager.rolling_restart(live_servers[::-1])

    cql = await reconnect_driver(manager)
    hosts = await wait_for_cql_and_get_hosts(cql, live_servers, time.time() + 60)

    new_v_group0 = await get_group0_schema_version(cql, hosts[1])
    logging.info(f'Found new group 0 schema version {new_v_group0}')
    new_v_node1 = await get_local_schema_version(cql, hosts[0])
    logging.info(f'Found new schema version {new_v_node1} on {live_servers[0].server_id}')
    new_v_node2 = await get_local_schema_version(cql, hosts[1])
    logging.info(f'Found new schema version {new_v_node2} on {live_servers[1].server_id}')
    assert v_group0 != new_v_group0 and new_v_group0 == new_v_node1 and new_v_node1 == new_v_node2

    logging.info(f'Removing {dead_servers}')
    for i, being_removed in enumerate(dead_servers):
        ignored = [dead_srv.ip_addr for dead_srv in dead_servers[i + 1:]]
        initiator = live_servers[i % 2]
        await manager.remove_node(initiator.server_id, being_removed.server_id, ignored)

    logging.info(f'Unsetting the recovery_leader config option on {live_servers}')
    await gather_safely(*(manager.server_remove_config_option(srv.server_id, 'recovery_leader') for srv in live_servers))

    cql = await reconnect_driver(manager)
    hosts = await wait_for_cql_and_get_hosts(cql, live_servers, time.time() + 60)

    logging.info(f'Deleting persistent data of group 0 {first_group0_id} on {live_servers}')
    await gather_safely(*(delete_raft_group_data(first_group0_id, cql, h) for h in hosts))

    # A migration of a tablet of the system keyspaces changes system.topology, which
    # check_system_topology_and_cdc_generations_v3_consistency reads from one node after another.
    await manager.disable_tablet_balancing()

    logging.info('Performing consistency checks after the recovery procedure')
    await wait_for_cdc_generations_publishing(cql, hosts, time.time() + 60)
    await check_token_ring_and_group0_consistency(manager)
    await check_system_topology_and_cdc_generations_v3_consistency(manager, hosts, ignored_hosts=dead_hosts)

    logging.info('Adding a new server')
    new_server = await manager.server_add()
    live_servers.append(new_server)

    hosts = await wait_for_cql_and_get_hosts(cql, live_servers, time.time() + 60)

    logging.info(f'Performing consistency checks after adding {new_server}')
    await wait_for_cdc_generations_publishing(cql, hosts, time.time() + 60)
    await check_token_ring_and_group0_consistency(manager)
    await check_system_topology_and_cdc_generations_v3_consistency(manager, hosts, ignored_hosts=dead_hosts)

    logging.info(f'Checking that there were no schema pulls on {live_servers}')
    log_files = await asyncio.gather(*[manager.server_open_log(srv.server_id) for srv in live_servers])
    for log_file in log_files:
        matches = await log_file.grep('Requesting schema pull') + await log_file.grep('Pulling schema')
        assert not matches
