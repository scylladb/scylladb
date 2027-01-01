#
# Copyright (C) 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
from test import DEBUG_MODES
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import inject_error
from test.cluster.util import new_test_keyspace, get_topology_version
from cassandra import WriteFailure
import pytest
import logging
import asyncio

logger = logging.getLogger(__name__)


async def test_no_cleanup_when_unnecessary(manager: ScyllaClusterManager):
    """The test runs two bootstraps and checks that there is no cleanup in between.
       Then it runs a decommission and checks that cleanup runs automatically and then
       it runs one more decommission and checks that no cleanup runs again.
       Second part checks manual cleanup triggering. It adds a node. Triggers cleanup
       through the REST API, checks that is runs, decommissions a node and check that the
       cleanup did not run again.
    """
    logger.info("start first server")
    await manager.server_add(property_file={"dc": "dc1", "rack": "rack1"})

    logger.info("start another two servers")
    servers = await manager.running_servers()
    logs = [await manager.server_open_log(srv.server_id) for srv in servers]
    marks = [await log.mark() for log in logs]
    await manager.server_add(property_file={"dc": "dc1", "rack": "rack2"})
    await manager.server_add(property_file={"dc": "dc1", "rack": "rack3"})
    matches = [await log.grep("raft_topology - start vnodes_cleanup", from_mark=mark) for log, mark in zip(logs, marks)]
    assert sum(len(x) for x in matches) == 0

    servers = await manager.running_servers()
    host_id_2  = await manager.get_host_id(servers[2].server_id)
    logger.info(f"decommission {servers[2].server_id}")
    logs = [await manager.server_open_log(srv.server_id) for srv in servers]
    marks = [await log.mark() for log in logs]
    await manager.decommission_node(servers[2].server_id)
    matches = [await log.grep("raft_topology - start vnodes_cleanup", from_mark=mark)
               for log, mark in zip(logs, marks)]
    assert sum(len(x) for x in matches) == 2
    coordinator_log_matches = await logs[0].grep(
        f"vnodes cleanup required by 'leave' of the node {host_id_2}: running global_token_metadata_barrier",
        from_mark=marks[0])
    assert len(coordinator_log_matches) == 1

    servers = await manager.running_servers()
    logger.info(f"decommission {servers[1].server_id}")
    logs = [await manager.server_open_log(srv.server_id) for srv in servers]
    marks = [await log.mark() for log in logs]
    await manager.decommission_node(servers[1].server_id)
    matches = [await log.grep("raft_topology - start vnodes_cleanup", from_mark=mark) for log, mark in zip(logs, marks)]
    assert sum(len(x) for x in matches) == 0

    logger.info("add another server")
    await manager.server_add(property_file={"dc": "dc1", "rack": "rack4"})
    servers = await manager.running_servers()
    logs = [await manager.server_open_log(srv.server_id) for srv in servers]
    marks = [await log.mark() for log in logs]
    await manager.api.cleanup_all(servers[0].ip_addr)
    matches = [await log.grep("raft_topology - start vnodes_cleanup", from_mark=mark) for log, mark in zip(logs, marks)]
    assert sum(len(x) for x in matches) == 1

    logger.info(f"decommission {servers[1].server_id}")
    marks = [await log.mark() for log in logs]
    await manager.decommission_node(servers[1].server_id)
    matches = [await log.grep("raft_topology - start vnodes_cleanup", from_mark=mark) for log, mark in zip(logs, marks)]
    assert sum(len(x) for x in matches) == 0


@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='dev is enough')
@pytest.mark.requires_error_injection
async def test_cleanup_waits_for_stale_writes(manager: ScyllaClusterManager):
    """Scenario:
       * Start two nodes, a vnodes-based table with an rf=2
       * Run insert while bootstrapping another node, suspend this insert in database_apply injection
       * Bootstrap succeeds, capture the final topology version
       * Start decommission -> triggers global barrier, which we fail on another injection
       * This failure is not fatal, the cleanup procedure continues and blocks on waiting for the stale write
       * We release the database_apply injection, cleanup succeeds, write fails with 'stale topology exception'
    """

    config = {'tablets_mode_for_new_keyspaces': 'disabled'}

    logger.info("start first server")
    servers = [await manager.server_add(property_file={"dc": "dc1", "rack": "rack1"}, config=config)]
    servers += [await manager.server_add(property_file={"dc": "dc1", "rack": "rack2"}, config=config)]

    (cql, hosts) = await manager.get_ready_cql(servers)
    log0 = await manager.server_open_log(servers[0].server_id)
    log1 = await manager.server_open_log(servers[1].server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        logger.info("Create table my_test_table")
        await cql.run_async(f"CREATE TABLE {ks}.my_test_table (pk int PRIMARY KEY, c int);")

        # Have a bootstrapping node hang in write_both_read_new
        logger.info("Add third node")
        servers += [await manager.server_add(
            property_file={"dc": "dc1", "rack": "rack3"},
            config=config,
            start=False
        )]
        logger.info("Enable 'topology_coordinator/write_both_read_new/after_barrier' injection")
        await manager.api.enable_injection(servers[0].ip_addr,
                                           'topology_coordinator/write_both_read_new/after_barrier',
                                           True)
        logger.info("Start bootstrapping the third node")
        bootstrap_task = asyncio.create_task(manager.server_start(servers[2].server_id))
        logger.info("Waiting for topology_coordinator/write_both_read_new/after_barrier")
        await manager.api.wait_for_injection_enter(servers[0].ip_addr, "topology_coordinator/write_both_read_new/after_barrier")

        # Have a write request with write_both_read_new version stuck on both nodes:
        # - On the first node, this exercises the coordinator fencing code path.
        # - On the second node, this exercises the replica code path.
        logger.info("Enable 'database_apply' injection")
        for s in servers[:-1]:
            await manager.api.enable_injection(s.ip_addr, 'database_apply',
                                               False, parameters={'ks_name': ks, 'cf_name': 'my_test_table', 'what': 'wait'})
        logger.info("Start write")
        write_task = cql.run_async(f"INSERT INTO {ks}.my_test_table (pk, c) VALUES (1, 1)", host=hosts[0])
        logger.info("Waiting for database_apply")
        await log0.wait_for("database_apply: wait")
        await log1.wait_for("database_apply: wait")

        # Finish bootstrapping the node
        logger.info("Trigger topology_coordinator/write_both_read_new/after_barrier")
        await manager.api.message_injection(servers[0].ip_addr, "topology_coordinator/write_both_read_new/after_barrier")
        await bootstrap_task
        version_after_node2_bootstrap = await get_topology_version(cql, hosts[0])
        host1_id = await manager.get_host_id(servers[1].server_id)

        # Have a cleanup started by decommission and failed on global barrier wait for the stale write
        logger.info("Enable 'raft_topology_barrier_and_drain_fail_before' and 'raft_topology_barrier_fail' injections")
        await manager.api.enable_injection(servers[0].ip_addr, 'raft_topology_barrier_and_drain_fail_before', True)
        await manager.api.enable_injection(servers[0].ip_addr, 'raft_topology_barrier_fail', True)
        await manager.api.enable_injection(servers[1].ip_addr, 'raft_topology_barrier_and_drain_fail_before', True)
        logger.info("Start decommission the new node")
        decommission_task = asyncio.create_task(
            manager.decommission_node(servers[1].server_id))
        logger.info("Waiting for global_token_metadata_barrier to fail")
        await log0.wait_for(f"vnodes cleanup required by 'leave' of the node {host1_id}: global_token_metadata_barrier threw an error", timeout=15)
        await log0.wait_for(f"update_fence_version: new fence_version {version_after_node2_bootstrap} is set, prev fence_version {version_after_node2_bootstrap - 1}, pending stale writes 1", timeout=15)
        await log0.wait_for("vnodes_cleanup: wait for stale pending writes", timeout=15)
        flush_matches = await log0.grep("vnodes_cleanup: flush_commitlog")
        assert len(flush_matches) == 0
        await log1.wait_for(f"update_fence_version: new fence_version {version_after_node2_bootstrap} is set, prev fence_version {version_after_node2_bootstrap - 1}, pending stale writes 1", timeout=15)
        await log1.wait_for("vnodes_cleanup: wait for stale pending writes", timeout=15)
        flush_matches = await log0.grep("vnodes_cleanup: flush_commitlog")
        assert len(flush_matches) == 0

        # Release the write -- the cleanup process should resume and the decommission succeed
        await manager.api.message_injection(servers[0].ip_addr, "database_apply")
        await log0.wait_for("vnodes_cleanup: flush_commitlog", timeout=15)
        await manager.api.message_injection(servers[1].ip_addr, "database_apply")
        await log1.wait_for("vnodes_cleanup: flush_commitlog", timeout=15)

        await decommission_task

        with pytest.raises(WriteFailure, match="stale topology exception"):
            await write_task


async def test_cleanup_skips_sstables_without_unowned_data(manager: ScyllaClusterManager):
    """Scenario:
       * Start a node in each of the three racks, create a keyspace with RF=3 and a keyspace with RF=1
       * Add a node to rack1. With RF=3 it takes ranges only from the other node of rack1,
         with RF=1 it takes ranges from all the nodes, so all of them need cleanup.
       * Decommission the added node, which triggers the cleanup
       * Check that RF=3 sstables were rewritten in rack1, and were not in rack2 and rack3
    """
    # Split the ring evenly. Odd tokens go to the first three nodes in turn, even ones to the added node,
    # so that it takes half of each range from each of them.
    tokens = [-2**63 + i * 2**64 // 25 for i in range(1, 25)]

    def config(node_tokens: list[int]) -> dict:
        return {'tablets_mode_for_new_keyspaces': 'disabled', 'initial_token': ', '.join(map(str, node_tokens))}

    servers = [await manager.server_add(property_file={"dc": "dc1", "rack": f"rack{i + 1}"}, config=config(tokens[2 * i + 1::6]))
               for i in range(3)]
    cql = manager.get_cql()
    logs = [await manager.server_open_log(s.server_id) for s in servers]

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks_rf3, \
               new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks_rf1:
        keys = range(1000)
        for ks in (ks_rf3, ks_rf1):
            await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, c int)")
            await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.t (pk, c) VALUES ({k}, {k})") for k in keys])
            for s in servers:
                await manager.api.flush_keyspace(s.ip_addr, ks)

        new_server = await manager.server_add(property_file={"dc": "dc1", "rack": "rack1"}, config=config(tokens[::2]))
        await manager.decommission_node(new_server.server_id)

        async def cleaned_up(log, ks):
            assert len(await log.grep(f"vnodes_cleanup {ks} finished")) == 1
            return len(await log.grep(f"The following SSTables require cleanup in this compaction: .*/{ks}/t-")) > 0

        assert [await cleaned_up(log, ks_rf3) for log in logs] == [True, False, False]
        assert [await cleaned_up(log, ks_rf1) for log in logs] == [True, True, True]

        for ks in (ks_rf3, ks_rf1):
            rows = await cql.run_async(f"SELECT pk, c FROM {ks}.t")
            assert sorted((r.pk, r.c) for r in rows) == [(k, k) for k in keys]


@pytest.mark.requires_error_injection
async def test_cleanup_is_limited_by_disk_space(manager: ScyllaClusterManager):
    """Scenario:
       * Start a node with two shards and no free disk space, write data to both shards
       * Add a second node, so that both shards of the first one have something to clean up
       * Start cleanup and check that the second shard waits while the first one rewrites its sstable
       * Let the first shard finish and check that cleanup completes on both
    """
    config = {
        'tablets_mode_for_new_keyspaces': 'disabled',
        # Usage of the real disk is above this capacity, so there is no space for concurrent cleanup jobs.
        'data_file_capacity': 7000000,
        # Without it the node would reject writes and disable compaction because of the high disk utilization.
        'error_injections_at_startup': ['suppress_disk_space_threshold_checks'],
    }
    server = await manager.server_add(config=config, cmdline=['--smp', '2'])
    cql = manager.get_cql()
    log = await manager.server_open_log(server.server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        keys = range(1000)
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, c int)")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.t (pk, c) VALUES ({k}, {k})") for k in keys])
        await manager.api.flush_keyspace(server.ip_addr, ks)
        await manager.server_add(config=config)

        mark = await log.mark()
        async with inject_error(manager.api, server.ip_addr, "sstable_cleanup_wait"):
            cleanup_task = asyncio.create_task(manager.api.cleanup_keyspace(server.ip_addr, ks))
            await log.wait_for("sstable_cleanup_wait: waiting", from_mark=mark)
            await log.wait_for(f"Cleanup of {ks}.t.*: waiting for .* bytes of disk space", from_mark=mark)
            assert len(await log.grep("sstable_cleanup_wait: waiting", from_mark=mark)) == 1
        await cleanup_task

        rows = await cql.run_async(f"SELECT pk, c FROM {ks}.t")
        assert sorted((r.pk, r.c) for r in rows) == [(k, k) for k in keys]
