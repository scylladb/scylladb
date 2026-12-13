#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.util import get_topology_coordinator, trigger_stepdown, new_test_keyspace, new_test_table

import asyncio
import pytest
import logging
import time

from cassandra.auth import PlainTextAuthProvider

from test.pylib.rest_client import read_barrier
from test.pylib.tablets import get_tablet_replica
from test.pylib.util import unique_name, wait_for

logger = logging.getLogger(__name__)


class StaleVersionHeld(AssertionError):
    pass


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_load_stats_on_coordinator_failover(manager: ScyllaClusterManager):
    cfg = {
        'data_file_capacity': 7000000,
        'tablet_load_stats_refresh_interval_in_seconds': 1,
        # The test overrides disk capacity but the disk usage remains real leading the disk_space_monitor
        # to announce 100% disk utilization and active OoS prevention mechanisms.
        'error_injections_at_startup': ['suppress_disk_space_threshold_checks'],
    }
    servers = await manager.servers_add(3, config=cfg)
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    cql = manager.get_cql()

    coord = await get_topology_coordinator(manager)
    coord_idx = host_ids.index(coord)
    await trigger_stepdown(manager, servers[coord_idx])

    async def get_capacity():
        rows = cql.execute(f"SELECT * FROM system.load_per_node WHERE node = {host_ids[coord_idx]}")
        return rows.one().storage_capacity

    # Check that query works when there is no leader yet, it should wait for election
    assert await get_capacity() == 7000000

    while True:
        coord2 = await get_topology_coordinator(manager)
        if coord2:
            break
        assert await get_capacity() == 7000000

    # Check that query works immediately after election, it should wait for stats to become available
    assert await get_capacity() == 7000000

    assert coord != coord2

    # Now "coord" has stats with capacity=70000000.
    # Change capacity and trigger failover back to "coord" and see that it doesn't
    # present stale stats. That's a serious bug because load balancer could make incorrect
    # decisions based on stale stats.

    await manager.server_update_config(servers[coord_idx].server_id, 'data_file_capacity', 3000000)
    logger.info("Waiting for load balancer to pick up new capacity")
    while True:
        if await get_capacity() == 3000000:
            break

    non_coord = None
    for h in host_ids:
        if h != coord and h != coord2:
            non_coord =  h
            break

    logger.info("Trigger stepdown of coord2")
    await trigger_stepdown(manager, servers[host_ids.index(coord2)])

    # Wait for election
    await read_barrier(manager.api, servers[host_ids.index(non_coord)].ip_addr)

    # Make sure "coord" gets the leadership again
    if await get_topology_coordinator(manager) == non_coord:
        await trigger_stepdown(manager, servers[host_ids.index(non_coord)])

    while True:
        # Check that the new leader doesn't work with stale stats
        assert await get_capacity() == 3000000
        coord3 = await get_topology_coordinator(manager)
        if coord3:
            break


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_load_stats_refresh_during_shutdown(manager: ScyllaClusterManager):
    """Verify that _tablet_load_stats_refresh is properly joined during
    topology coordinator shutdown, even when a schema change notification
    triggers a refresh between run() completing and stop() being called.

    Reproduces the scenario using two injection points:
    - topology_coordinator_pause_before_stop: pauses after run() finishes
      but before stop() is called
    - refresh_tablet_load_stats_pause: holds refresh_tablet_load_stats()
      so it's still in-flight during shutdown

    Without the join in stop(), the refresh task outlives the coordinator
    and accesses freed memory.
    """
    servers = await manager.servers_add(3)
    await manager.get_ready_cql(servers)

    async with new_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        coord = await get_topology_coordinator(manager)
        host_ids = [await manager.get_host_id(s.server_id) for s in servers]
        coord_idx = host_ids.index(coord)
        coord_server = servers[coord_idx]

        # Injection B: pause between run() returning and stop() being called.
        await manager.api.enable_injection(
            coord_server.ip_addr, "topology_coordinator_pause_before_stop", one_shot=True)

        # Stepdown causes the topology coordinator to abort and shut down.
        logger.info("Triggering stepdown on coordinator")
        await trigger_stepdown(manager, coord_server)

        # Wait for injection B to fire. The coordinator has finished run() but
        # the schema change listener is still registered.
        await manager.api.wait_for_injection_enter(coord_server.ip_addr, "topology_coordinator_pause_before_stop")

        # Injection A: block refresh_tablet_load_stats() before it accesses _shared_tm.
        # Enable it now so it only catches the notification-triggered call.
        await manager.api.enable_injection(
            coord_server.ip_addr, "refresh_tablet_load_stats_pause", one_shot=True)

        # CREATE TABLE fires on_create_column_family on the old coordinator which
        # fire-and-forgets _tablet_load_stats_refresh.trigger() scheduling a task
        # via with_scheduling_group on the gossip scheduling group.
        logger.info("Issuing CREATE TABLE while coordinator is paused before stop()")
        async with new_test_table(manager, ks, "pk int PRIMARY KEY", reuse_tables=False):
            # Wait for injection A: refresh_tablet_load_stats() is now blocked before
            # accessing _shared_tm. The topology_coordinator is still alive (paused at B).
            await manager.api.wait_for_injection_enter(coord_server.ip_addr, "refresh_tablet_load_stats_pause")

            # Release injection B: coordinator proceeds through stop().
            # Without the fix, stop() returns quickly and run_topology_coordinator
            # frees the topology_coordinator frame. With the fix, stop() blocks at
            # _tablet_load_stats_refresh.join() until injection A is released.
            logger.info("Releasing injection B: coordinator will stop")
            await manager.api.message_injection(
                coord_server.ip_addr, "topology_coordinator_pause_before_stop")

            # Release injection A: refresh_tablet_load_stats() resumes and accesses
            # this->_shared_tm via get_token_metadata_ptr(). Without the fix, 'this'
            # points to freed memory and ASan detects heap-use-after-free.
            logger.info("Releasing injection A: refresh resumes")
            await manager.api.message_injection(
                coord_server.ip_addr, "refresh_tablet_load_stats_pause")

            # If the bug is present, the node crashed. read_barrier will fail.
            await read_barrier(manager.api, coord_server.ip_addr)


@pytest.mark.xfail(reason="SCYLLADB-6292", raises=StaleVersionHeld)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_load_stats_collection_does_not_hold_token_metadata(manager: ScyllaClusterManager):
    """Reproduces SCYLLADB-6292: collect_tablet_load_stats() held the token
    metadata of the topology coordinator while it waited for the load stats
    of all nodes. A new topology version could not drain the old one on the
    coordinator node until the slowest node answered or the RPC timed out
    after 30 s.

    Node B cannot apply group0 entries, so its load stats handler waits in
    a read barrier. While the coordinator waits for B, a tablet move makes
    a new topology version. Check that barrier_and_drain of the move ends on
    the coordinator node before the RPC to B times out.
    """
    cfg = {
        'tablet_load_stats_refresh_interval_in_seconds': 1,
        'authenticator': 'PasswordAuthenticator',
        'authorizer': 'CassandraAuthorizer',
    }
    cmdline = ['--logger-log-level', 'raft_topology=debug']
    servers = await manager.servers_add(3, config=cfg, cmdline=cmdline,
        driver_connect_opts={'auth_provider': PlainTextAuthProvider(username='cassandra', password='cassandra')})
    cql, hosts = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    coord = await get_topology_coordinator(manager)
    coord_idx = host_ids.index(coord)
    server_a = servers[coord_idx]
    server_b, server_c = [s for i, s in enumerate(servers) if i != coord_idx]
    host_a = next(h for h in hosts if h.address == server_a.ip_addr)
    host_c = next(h for h in hosts if h.address == server_c.ip_addr)
    log_a = await manager.server_open_log(server_a.server_id)

    async with new_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
        src_host, src_shard = await get_tablet_replica(manager, server_a, ks, 't', 0)
        dst_host = next(h for h in host_ids if h != src_host)

        # Stop the periodic refresh before it takes the token metadata.
        pause = "refresh_tablet_load_stats_pause"
        await manager.api.enable_injection(server_a.ip_addr, pause, one_shot=True)
        await manager.api.wait_for_injection_enter(server_a.ip_addr, pause)

        # Commit a group0 entry that B cannot apply, so that a read barrier on B waits.
        block_apply = "group0_state_machine::block_apply"
        await manager.api.enable_injection(server_b.ip_addr, block_apply, one_shot=False)
        role = "r" + unique_name()
        pending = [cql.run_async(f"CREATE ROLE {role}", host=host_c)]

        async def applied_on_a() -> bool | None:
            rows = await cql.run_async(f"SELECT role FROM system.roles WHERE role = '{role}'", host=host_a)
            return True if rows else None

        try:
            await wait_for(applied_on_a, time.time() + 60, period=0.1)

            mark = await log_a.mark()
            await manager.api.message_injection(server_a.ip_addr, pause)
            await log_a.wait_for("Refreshing table load stats for DC", from_mark=mark, timeout=60)

            mark = await log_a.mark()
            pending.append(asyncio.create_task(manager.api.move_tablet(
                server_a.ip_addr, ks, 't', src_host, src_shard, dst_host, 0, 0)))
            await log_a.wait_for(r"Got raft_topology_cmd::barrier_and_drain, version", from_mark=mark, timeout=60)
            try:
                # The info line comes after all shards drained, the coordinator shard too.
                await log_a.wait_for(r"INFO .* raft_topology_cmd::barrier_and_drain version \d+: done", from_mark=mark, timeout=15)
            except TimeoutError:
                raise StaleVersionHeld("barrier_and_drain on the coordinator node waits for the load stats collection")
        finally:
            await manager.api.disable_injection(server_b.ip_addr, block_apply)
            await asyncio.gather(*pending)
