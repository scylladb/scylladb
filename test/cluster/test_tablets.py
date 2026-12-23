#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import uuid

from cassandra import Unavailable
from cassandra.cluster import NoHostAvailable
from cassandra.protocol import ConfigurationException, InvalidRequest, SyntaxException
from cassandra.query import SimpleStatement, ConsistencyLevel
from test.cluster.tasks.task_manager_client import TaskManagerClient
from test.cluster.test_tablets2 import safe_rolling_restart
from test.pylib.internal_types import ServerInfo, ServerUpState
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.repair import create_table_insert_data_for_repair
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster import ReplaceConfig
from test.pylib.skip_types import skip_env
from test.pylib.tablets import get_tablet_replica, get_all_tablet_replicas
from test.pylib.util import unique_name, wait_for, wait_for_first_completed
from test.cluster.util import wait_for_cql_and_get_hosts, create_new_test_keyspace, new_test_keyspace, reconnect_driver, \
    get_topology_coordinator, parse_replication_options, get_replication, get_replica_count, get_current_group0_config, \
    FeatureConfig
from contextlib import nullcontext as does_not_raise
import time
import pytest
import logging
import asyncio
import re
import requests
import random
import os
import glob
import shutil

logger = logging.getLogger(__name__)

# The glob below is designed to match the version-generation-format-component.extension format, e.g.
# da-3gqu_1hke_4919c2kfgur9y2bm77-bti-Data.db
# me-1-big-TOC.txt
sstable_filename_glob = "??-*-???-*.*"

async def test_tablet_replication_factor_enough_nodes(manager: ScyllaClusterManager):
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}
    # This test verifies that Scylla rejects creating a table if there are too few token-owning nodes.
    # That means that a keyspace must already be in place, but that's impossible with RF-rack-valid
    # keyspaces being enforced. We could go over this constraint by creating 3 nodes and then
    # decommissioning one of them before attempting to create a table, but if we decide to constraint
    # decommission later on, this test will have to be modified again. Let's simply disable the option.
    cfg = cfg | {'rf_rack_valid_keyspaces': False}
    servers = await manager.servers_add(2, config=cfg)

    cql = manager.get_cql()
    res = await cql.run_async("SELECT data_center FROM system.local")
    this_dc = res[0].data_center

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 3}}") as ks:
        with pytest.raises(ConfigurationException, match=f"Datacenter {this_dc} doesn't have enough token-owning nodes"):
            await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 2}}")
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")


async def test_tablet_scaling_option_is_respected(manager: ScyllaClusterManager):
    # 32 is high enough to ensure we demand more tablets than the default choice.
    cfg = {'tablets_mode_for_new_keyspaces': 'enabled', 'tablets_initial_scale_factor': 32}
    servers = await manager.servers_add(1, config=cfg, cmdline=['--smp', '2'])

    cql = manager.get_cql()

    await cql.run_async(f"CREATE KEYSPACE test WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}")
    await cql.run_async("CREATE TABLE test.test (pk int PRIMARY KEY, c int);")

    tablets = await get_all_tablet_replicas(manager, servers[0], 'test', 'test')
    assert len(tablets) == 64


async def test_tablet_cannot_decommision_below_replication_factor(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}
    servers = await manager.servers_add(4, config=cfg, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"}
    ])

    logger.info("Creating table")
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        logger.info("Populating table")
        keys = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        logger.info("Decommission some node")
        await manager.decommission_node(servers[0].server_id)

        with pytest.raises(RuntimeError, match="Decommission failed"):
            logger.info("Decommission another node")
            await manager.decommission_node(servers[1].server_id)

        # Three nodes should still provide CL=3
        logger.info("Checking table")
        query = SimpleStatement(f"SELECT * FROM {ks}.test;", consistency_level=ConsistencyLevel.THREE)
        rows = await cql.run_async(query)
        assert len(rows) == len(keys)
        for r in rows:
            assert r.c == r.pk

async def test_tablet_degraded_scan_query(manager: ScyllaClusterManager):
    """Scan queries must fail cleanly when too many nodes are down.

    With RF=3 over three racks, every tablet has exactly one replica in
    rack r1, on one of the two nodes there. Keeping alive only the r1 node
    which does not hold the first tablet leaves that tablet with no live
    replica at all, so a full scan cannot be served at any consistency
    level and must report unavailability rather than hang or return
    partial results.
    """
    logger.info("Bootstrapping cluster")
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}
    servers = await manager.servers_add(4, config=cfg, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"}
    ])

    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    await manager.disable_tablet_balancing()

    logger.info("Creating table")
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        # Pick the survivor: the r1 node which is not a replica of the first
        # tablet, so that tablet is guaranteed to have no live replica.
        tablet = (await get_all_tablet_replicas(manager, servers[0], ks, 'test'))[0]
        tablet_hosts = {host_id for host_id, _ in tablet.replicas}
        host_ids = {srv.server_id: await manager.get_host_id(srv.server_id) for srv in servers}
        survivors = [srv for srv in servers if srv.rack == 'r1' and host_ids[srv.server_id] not in tablet_hosts]
        assert len(survivors) == 1, f"Expected exactly one r1 node outside tablet {tablet}, got {survivors}"
        survivor = survivors[0]
        others = [srv for srv in servers if srv.server_id != survivor.server_id]

        stmt = f"SELECT * FROM {ks}.test"
        consistency_levels = [ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_ONE,
                              ConsistencyLevel.TWO, ConsistencyLevel.THREE,
                              ConsistencyLevel.QUORUM, ConsistencyLevel.LOCAL_QUORUM,
                              ConsistencyLevel.ALL]

        # Control: with the whole cluster up, every one of these scans succeeds,
        # so the failures below are caused by the nodes going down and not by
        # the query, the keyspace or the driver.
        for cl in consistency_levels:
            logger.info(f"Scanning at consistency level {cl} with all nodes up")
            assert await cql.run_async(SimpleStatement(stmt, consistency_level=cl)) == []

        # The stops must be graceful: a stopping node announces its shutdown
        # over gossip, so the survivor marks it down at once and reports
        # unavailability. After a kill, the survivor would keep the node alive
        # for a while and the scan would time out instead.
        logger.info(f"Stopping all nodes but {survivor}")
        for srv in others:
            await manager.server_stop_gracefully(srv.server_id)

        for cl in consistency_levels:
            logger.info(f"Scanning at consistency level {cl} with 3 of 4 nodes down")
            query = SimpleStatement(stmt, consistency_level=cl)
            with pytest.raises((NoHostAvailable, Unavailable),
                               match=r"Cannot achieve consistency level for cl \w+\. Requires [1-3], alive [0-1]") as excinfo:
                await cql.run_async(query)
            logger.info(f"Got the expected error: {excinfo.value}")

        # Bring the cluster back so the keyspace can be dropped on exit: with
        # three of four nodes down there is no group0 majority, so the nodes
        # are started together rather than one after the other, as none can
        # make progress on its own.
        logger.info("Restarting the stopped nodes")
        await asyncio.gather(*[manager.server_start(srv.server_id) for srv in others])
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

async def test_reshape_with_tablets(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}
    server = (await manager.servers_add(1, config=cfg, cmdline=['--smp', '1', '--logger-log-level', 'compaction=debug']))[0]

    logger.info("Creating table")
    cql = manager.get_cql()
    number_of_tablets = 2
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} and tablets = {{'initial': {number_of_tablets} }}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        logger.info("Disabling autocompaction for the table")
        await manager.api.disable_autocompaction(server.ip_addr, ks, "test")

        logger.info("Populating table")
        loop_count = 32
        for _ in range(loop_count):
            await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in range(64)])
            await manager.api.keyspace_flush(server.ip_addr, ks, "test")
        # After populating the table, expect loop_count number of sstables per tablet
        sstable_info = await manager.api.get_sstable_info(server.ip_addr, ks, "test")
        assert len(sstable_info[0]['sstables']) == number_of_tablets * loop_count

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        # Restart the server and verify that the sstables have been reshaped down to one sstable per tablet
        logger.info("Restart the server")
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)

        await log.wait_for(f"Reshape {ks}.test .* Reshaped 32 sstables to .*", from_mark=mark, timeout=30)
        sstable_info = await manager.api.get_sstable_info(server.ip_addr, ks, "test")
        assert len(sstable_info[0]['sstables']) == number_of_tablets


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_stop_reshape_aborts_all_compaction_groups(manager: ScyllaClusterManager):
    """Verify that stop RESHAPE aborts reshape across all tables and compaction groups.

    The bug: stop_compaction("RESHAPE") only stops the currently-running reshape task,
    but the parent task iterates over compaction groups in a for-loop and starts a new
    reshape for the next compaction group after the current one is aborted.

    This test uses two tables in separate keyspaces to verify that stop RESHAPE is
    effective globally, not just for the table whose reshape was active at the time.
    """
    logger.info("Bootstrapping single-shard node")
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}
    server = (await manager.servers_add(1, config=cfg, cmdline=['--smp', '1']))[0]

    cql = manager.get_cql()
    number_of_tablets = 2
    loop_count = 32

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': {number_of_tablets}}}") as ks1:
        async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': {number_of_tablets}}}") as ks2:
            for ks in [ks1, ks2]:
                await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
                await manager.api.disable_autocompaction(server.ip_addr, ks, "test")

            logger.info("Populating both tables")
            for _ in range(loop_count):
                for ks in [ks1, ks2]:
                    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in range(64)])
                    await manager.api.keyspace_flush(server.ip_addr, ks, "test")

            for ks in [ks1, ks2]:
                sstable_info = await manager.api.get_sstable_info(server.ip_addr, ks, "test")
                assert len(sstable_info[0]['sstables']) == number_of_tablets * loop_count

            injection = "reshape_compaction_group_before_compact"

            logger.info("Configuring injection for next startup")
            await manager.server_update_config(server.server_id,
                "error_injections_at_startup", [injection])

            logger.info("Restarting server (reshape happens on boot)")
            await manager.server_stop_gracefully(server.server_id)
            await manager.server_start(server.server_id,
                                       expected_server_up_state=ServerUpState.HOST_ID_QUERIED)

            logger.info("Waiting for reshape to hit the injection point")
            await manager.api.wait_for_injection_enter(server.ip_addr, injection,
                                                       threshold=1, deadline=time.time() + 60)
            async def reshape_tasks_registered():
                compactions = await manager.api.client.get_json("/compaction_manager/compactions", host=server.ip_addr)
                reshapes = [
                    c for c in compactions
                    if c["task_type"] == "RESHAPE"
                    and c["ks"] in [ks1, ks2]
                    and c["cf"] == "test"
                ]
                return True if len(reshapes) >= 2 else None

            await wait_for(
                reshape_tasks_registered,
                time.time() + 60,
                label="registered reshape compactions")

            logger.info("Stopping RESHAPE globally and releasing injection")
            stop_task = asyncio.create_task(manager.api.stop_compaction(server.ip_addr, "RESHAPE"))
            await asyncio.sleep(0.5)
            await manager.api.message_injection(server.ip_addr, injection)
            await stop_task

            logger.info("Stop RESHAPE completed. Recording enters and verifying no new reshape starts.")
            enters_after_stop = await manager.api.client.get_json(
                f"/v2/error_injection/injection/{injection}/enters",
                host=server.ip_addr)
            logger.info(f"Injection entered {enters_after_stop} times by the time stop completed")

            # Wait and verify no additional enters happen after stop completed
            await asyncio.sleep(5)

            enters_final = await manager.api.client.get_json(
                f"/v2/error_injection/injection/{injection}/enters",
                host=server.ip_addr)
            logger.info(f"Injection entered {enters_final} times total (after waiting)")

            # The key invariant: after stop RESHAPE completes, no new reshape work
            # should start. The enters count must not increase after stop returns.
            # Total CGs across both tables = number_of_tablets * 2 = 4. If reshape
            # was NOT stopped, all 4 would eventually be entered.
            total_cgs = number_of_tablets * 2
            assert enters_final == enters_after_stop, (
                f"Reshape continued after stop: enters went from {enters_after_stop} to {enters_final}"
            )
            assert enters_final < total_cgs, (
                f"All {total_cgs} compaction groups were reshaped ({enters_final} enters), "
                f"stop RESHAPE had no effect."
            )

            # Disable the injection and let the node finish booting so cleanup can proceed
            await manager.api.disable_injection(server.ip_addr, injection)
            await reconnect_driver(manager)

            # Verify the node is fully online and serving reads on both keyspaces
            cql = manager.get_cql()
            for ks in [ks1, ks2]:
                rows = await cql.run_async(f"SELECT count(*) FROM {ks}.test")
                logger.info(f"Read from {ks}.test returned {rows[0].count} rows")
                assert rows[0].count > 0


@pytest.mark.parametrize("direction", ["up", "down", "none"])
async def test_tablet_rf_change(manager: ScyllaClusterManager, direction):
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}
    servers = await manager.servers_add(2, config=cfg, auto_rack_dc="dc1")
    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    res = await cql.run_async("SELECT data_center FROM system.local")
    this_dc = res[0].data_center

    if direction == 'up':
        rf_from_opt = "['rack1']"
        rf_to_opt = "['rack1', 'rack2']"
        rf_from = 1
        rf_to = 2
    if direction == 'down':
        rf_from_opt = "['rack1', 'rack2']"
        rf_to_opt = "['rack1']"
        rf_from = 2
        rf_to = 1
    if direction == 'none':
        rf_from_opt = "['rack1']"
        rf_to_opt = "['rack1']"
        rf_from = 1
        rf_to = 1

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', '{this_dc}': {rf_from_opt}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.test_mv AS SELECT pk FROM {ks}.test WHERE pk IS NOT NULL PRIMARY KEY (pk)")

        logger.info("Populating table")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in range(128)])

        async def check_allocated_replica(expected: int):
            replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'test')
            replicas = replicas + await get_all_tablet_replicas(manager, servers[0], ks, 'test_mv', is_view=True)
            for r in replicas:
                logger.info(f"{r.replicas}")
                assert len(r.replicas) == expected

        logger.info(f"Checking {rf_from} allocated replicas")
        await check_allocated_replica(rf_from)

        logger.info(f"Altering RF {rf_from} -> {rf_to}")
        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', '{this_dc}': {rf_to_opt}}}")

        logger.info(f"Checking {rf_to} re-allocated replicas")
        await check_allocated_replica(rf_to)

        if direction != 'up':
            # Don't check fragments for up/none changes, scylla crashes when checking nodes
            # that (validly) miss the replica, see scylladb/scylladb#18786
            return

        fragments = { pk: set() for pk in random.sample(range(128), 17) }
        for s in servers:
            host_id = await manager.get_host_id(s.server_id)
            host = await wait_for_cql_and_get_hosts(cql, [s], time.time() + 30)
            await read_barrier(manager.api, s.ip_addr)  # scylladb/scylladb#18199
            for k in fragments:
                res = await cql.run_async(f"SELECT partition_region FROM MUTATION_FRAGMENTS({ks}.test) WHERE pk={k}", host=host[0])
                for fragment in res:
                    if fragment.partition_region == 0: # partition start
                        fragments[k].add(host_id)
        logger.info("Checking fragments")
        for k in fragments:
            assert len(fragments[k]) == rf_to, f"Found mutations for {k} key on {fragments[k]} hosts, but expected only {rf_to} of them"


async def test_tablet_mutation_fragments_unowned_partition(manager: ScyllaClusterManager):
    """Check that MUTATION_FRAGMENTS() queries handle the case when a partition
    not owned by the node is attempted to be read."""
    cfg = {'enable_user_defined_functions': False,
           'tablets_mode_for_new_keyspaces': 'enabled' }
    servers = await manager.servers_add(3, config=cfg, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"}
    ])

    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        logger.info("Populating table")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in range(4)])

        for s in servers:
            host_id = await manager.get_host_id(s.server_id)
            host = await wait_for_cql_and_get_hosts(cql, [s], time.time() + 30)
            for k in range(4):
                await cql.run_async(f"SELECT partition_region FROM MUTATION_FRAGMENTS({ks}.test) WHERE pk={k}", host=host[0])


# The test checks that describe_ring and range_to_address_map API return
# information that's consistent with system.tablets contents
@pytest.mark.parametrize("endpoint", ["describe_ring", "range_to_endpoint", "tokens_endpoint"])
async def test_tablets_api_consistency(manager: ScyllaClusterManager, endpoint):
    servers = []
    servers += await manager.servers_add(2, property_file={'dc': f'dc1', 'rack': 'rack1'})
    servers += await manager.servers_add(2, property_file={'dc': f'dc1', 'rack': 'rack2'})
    servers += await manager.servers_add(2, property_file={'dc': f'dc1', 'rack': 'rack3'})
    await manager.disable_tablet_balancing()
    hosts = { await manager.get_host_id(s.server_id): s.ip_addr for s in servers }
    cql = manager.get_cql()
    expected_tablet_count = 4
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH TABLETS = {{'min_tablet_count': {expected_tablet_count}, 'max_tablet_count': {expected_tablet_count}}};")


        def columnar(lst):
            return f"\n    {'\n    '.join([f'{x}' for x in lst])}"

        replicas = await get_all_tablet_replicas(manager, servers[0], ks, "test")
        logger.info(f'system.tablets: {columnar(replicas)}')
        # replicas contains a list of objects, one per tablet, so in the end len(replicas) returns the current number of tablets.
        # with load balancing disabled and min_tablet_count being equal to max_tablet_count, 
        # we expect the same number of tablets as the min/max_tablet_count value 
        assert len(replicas) == expected_tablet_count, f"Expected {expected_tablet_count} tablets, got {len(replicas)}"

        if endpoint == 'describe_ring':
            ring_info = await manager.api.describe_ring(servers[0].ip_addr, ks, "test")
            logger.info(f'api.describe_ring: {columnar(ring_info)}')
            api_data = [ { 'token': x['end_token'], 'nodes': set(x['endpoints']) } for x in ring_info ]
        elif endpoint == 'range_to_endpoint':
            rte_info = await manager.api.range_to_endpoint_map(servers[0].ip_addr, ks, "test")
            rte_info.sort(key = lambda x: int(x['key'][1])) # sort by end token
            logger.info(f'api.range_to_endpoint_map: {columnar(rte_info)}')
            api_data = [ { 'token': x['key'][1], 'nodes': set(x['value']) } for x in rte_info ]
        elif endpoint == 'tokens_endpoint':
            te_info = await manager.api.tokens_endpoint(servers[0].ip_addr, ks, "test")
            logger.info(f'api.tokens_endpoint: {columnar(te_info)}')
            api_data = [ { 'token': x['key'], 'node': x['value'] } for x in te_info ]
        else:
            raise RuntimeError('invalid endpoint parameter')

        assert len(replicas) == len(api_data), f"{endpoint} returned wrong number of ranges"
        for x, rep in zip(api_data, replicas):
            assert x['token'] == f'{rep.last_token}'
            nodes = set([hosts[r[0]] for r in rep.replicas])
            if 'nodes' in x:
                assert x['nodes'] == nodes
            elif 'node' in x:
                assert x['node'] in nodes
            else:
                raise RuntimeError('api_data is badly prepared')


# ALTER KEYSPACE cannot change the replication factor by more than 1 at a time.
# That provides us with a guarantee that the old and the new QUORUM overlap.
# In this test, we verify that in a simple scenario with one DC. We explicitly disable
# enforcing RF-rack-valid keyspaces to be able to perform more flexible alterations.
async def test_singledc_alter_tablets_rf(manager: ScyllaClusterManager):
    await manager.server_add(config={"rf_rack_valid_keyspaces": "false", "enable_tablets": "true"}, property_file={"dc": "dc1", "rack": "r1"})
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1}") as ks:
        async def change_rf(rf):
            await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': {rf}}}")

        await change_rf(2) # Increasing the RF by 1 should be OK.
        await change_rf(3) # Increasing the RF by 1 again should also be OK.
        await change_rf(3) # Setting the same RF shouldn't cause any problems.
        await change_rf(4) # Increasing the RF by 1 again should still be OK.
        await change_rf(3) # Decreasing the RF by 1 should be OK.

        with pytest.raises(InvalidRequest):
            await change_rf(5) # Trying to increase the RF by 2 should fail.
        with pytest.raises(InvalidRequest):
            await change_rf(1) # Trying to decrease the RF by 2 should fail.
        with pytest.raises(InvalidRequest):
            await change_rf(10) # Trying to increase the RF by more than 2 should fail.
        with pytest.raises(InvalidRequest):
            await change_rf(0) # Trying to decrease the RF by more than 2 should fail.

async def test_arbitrary_multi_rf_change_fails(manager: ScyllaClusterManager):
    config = {"rf_rack_valid_keyspaces": "false", "enable_tablets": "true", "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ['--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']
    await manager.server_add(config=config, cmdline=cmdline, property_file={"dc": "dc1", "rack": "r1"})
    await manager.server_add(config=config, cmdline=cmdline, property_file={"dc": "dc1", "rack": "r2"})
    await manager.server_add(config=config, cmdline=cmdline, property_file={"dc": "dc1", "rack": "r3"})
    await manager.server_add(config=config, cmdline=cmdline, property_file={"dc": "dc2", "rack": "r4"})
    await manager.server_add(config=config, cmdline=cmdline, property_file={"dc": "dc3", "rack": "r7"})

    cql = manager.get_cql()

    err_msg = "Only one DC's RF can be changed at a time and not by more than 1"
    nts = "'class': 'NetworkTopologyStrategy'"

    # DDL waits for schema agreement: create one keyspace per starting RF, reuse it
    # for all rejected ALTERs and never drop it (private cluster).
    async def create_ks(rf):
        return await create_new_test_keyspace(cql, f"WITH replication = {{{nts}, {rf}}}")

    async def alter_fails(ks, rf):
        with pytest.raises(InvalidRequest, match=err_msg):
            await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{{nts}, {rf}}}")

    # RF change by more than 1 in a single DC (1->3), and adding a DC while also changing RF in another DC
    ks = await create_ks("'dc1': 1")
    await alter_fails(ks, "'dc1': 3")
    await alter_fails(ks, "'dc1': 2, 'dc2': 1")

    # RF change by more than 1 in a single DC (3->1)
    ks = await create_ks("'dc1': 3")
    await alter_fails(ks, "'dc1': 1")

    # Removing a DC while also changing RF in another DC
    ks = await create_ks("'dc1': 2, 'dc2': 1")
    await alter_fails(ks, "'dc1': 1, 'dc2': 0")

    # Adding one DC and removing another at the same time
    ks = await create_ks("'dc1': 1, 'dc2': 1")
    await alter_fails(ks, "'dc1': 1, 'dc2': 0, 'dc3': 1")

    # ---- Rack list variants ----

    # RF change by more than 1 in a single DC using rack lists (1->3), and adding a DC while also changing RF in another DC
    ks = await create_ks("'dc1': ['r1']")
    await alter_fails(ks, "'dc1': ['r1', 'r2', 'r3']")
    await alter_fails(ks, "'dc1': ['r1', 'r2'], 'dc2': ['r4']")

    # RF change by more than 1 in a single DC using rack lists (3->1)
    ks = await create_ks("'dc1': ['r1', 'r2', 'r3']")
    await alter_fails(ks, "'dc1': ['r1']")

    # Removing a DC while also changing RF in another DC, using rack lists
    ks = await create_ks("'dc1': ['r1', 'r2'], 'dc2': ['r4']")
    await alter_fails(ks, "'dc1': ['r1'], 'dc2': 0")

    # Adding one DC and removing another at the same time (with rack lists)
    ks = await create_ks("'dc1': ['r1'], 'dc2': ['r4']")
    await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{{nts}, 'dc1': ['r1'], 'dc2': 0, 'dc3': ['r7']}}")

async def test_alter_tablets_rf_dc_drop(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> None:
    config = {"endpoint_snitch": "GossipingPropertyFileSnitch", "tablets_mode_for_new_keyspaces": "enabled"}

    logger.info("Creating a new cluster of 2 nodes in 1st DC and 2 nodes in 2nd DC")
    # we have to have at least 2 nodes in each DC if we want to try setting RF to 2 in each DC
    await manager.servers_add(2, config=config, auto_rack_dc="dc1")
    await manager.servers_add(2, config=config, auto_rack_dc="dc2")

    cql = manager.get_cql()
    servers = await manager.running_servers()
    host = (await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 30))[0]

    async def check_rf(ks: str, expected_dc1_rf: int, expected_dc2_rf: int):
        await read_barrier(manager.api, servers[0].ip_addr)
        res = await cql.run_async(f"SELECT * FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'", host=host)
        repl = parse_replication_options(res[0].replication)
        logger.info(f"repl = {repl}")
        assert get_replica_count(repl['dc1']) == expected_dc1_rf if expected_dc1_rf > 0 else 'dc1' not in repl
        assert get_replica_count(repl['dc2']) == expected_dc2_rf if expected_dc2_rf > 0 else 'dc2' not in repl
        return repl

    async with new_test_keyspace(manager, "with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        await cql.run_async(f"create table {ks}.t (pk int primary key)")

        await check_rf(ks=ks, expected_dc1_rf=1, expected_dc2_rf=1)

        with pytest.raises(ConfigurationException, match="Attempted to implicitly drop replicas in datacenter dc2. If this is the desired behavior, set replication factor to 0 in dc2 explicitly."):
            await cql.run_async(f"alter keyspace {ks} with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2']}}")
        repl = await check_rf(ks=ks, expected_dc1_rf=1, expected_dc2_rf=1)

        dc1_rf = repl['dc1']
        await cql.run_async(f"alter keyspace {ks} with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': {dc1_rf}, 'dc2': 0}}")
        await check_rf(ks=ks, expected_dc1_rf=1, expected_dc2_rf=0)

        await cql.run_async(f"alter keyspace {ks} with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2']}}")
        await check_rf(ks=ks, expected_dc1_rf=2, expected_dc2_rf=0)

        await cql.run_async(f"alter keyspace {ks} with durable_writes = true")
        await check_rf(ks=ks, expected_dc1_rf=2, expected_dc2_rf=0)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_numeric_rf_to_rack_list_conversion(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> None:
    async def get_replication_options(ks: str, host, ip_addr):
        await read_barrier(manager.api, ip_addr)
        res = await cql.run_async(f"SELECT * FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'", host=host)
        repl = parse_replication_options(res[0].replication_v2 or res[0].replication)
        return repl

    injection = "create_with_numeric"
    config = {"tablets_mode_for_new_keyspaces": "enabled", "error_injections_at_startup": [injection]}

    servers = [await manager.server_add(config=config, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
                await manager.server_add(config=config, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
                await manager.server_add(config=config, property_file={'dc': 'dc2', 'rack': 'rack2a'}),
                await manager.server_add(config=config, property_file={'dc': 'dc2', 'rack': 'rack2b'})]

    host_ids = [await manager.get_host_id(s.server_id) for s in servers]

    cql = manager.get_cql()
    host = (await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 30))[0]

    await cql.run_async(f"create keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 1}} and tablets = {{'initial': 4}};")
    await cql.run_async("create table ks1.t (pk int primary key);")
    repl = await get_replication_options("ks1", host, servers[0].ip_addr)
    assert repl['dc1'] == '1'

    await cql.run_async("create keyspace ks2 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 2} and tablets = {'initial': 4};")
    await cql.run_async("create table ks2.t (pk int primary key);")
    repl = await get_replication_options("ks2", host, servers[0].ip_addr)
    assert repl['dc1'] == '1'
    assert repl['dc2'] == '2'

    await cql.run_async("create keyspace ks3 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1} and tablets = {'initial': 4};")
    await cql.run_async("create table ks3.t (pk int primary key);")
    repl = await get_replication_options("ks3", host, servers[0].ip_addr)
    assert repl['dc1'] == '1'

    await cql.run_async("create keyspace ks4 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1} and tablets = {'initial': 4};")
    await cql.run_async("create table ks4.t (pk int primary key);")
    repl = await get_replication_options("ks4", host, servers[0].ip_addr)
    assert repl['dc1'] == '1'

    await cql.run_async(f"create keyspace ks5 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 2}} and tablets = {{'initial': 4}};")
    await cql.run_async("create table ks5.t (pk int primary key);")
    repl = await get_replication_options("ks5", host, servers[0].ip_addr)
    assert repl['dc1'] == '2'
    assert repl['dc2'] == '2'

    await cql.run_async(f"create keyspace ks6 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 2}} and tablets = {{'initial': 4}};")
    await cql.run_async("create table ks6.t (pk int primary key);")
    repl = await get_replication_options("ks6", host, servers[0].ip_addr)
    assert repl['dc1'] == '2'

    [await manager.api.disable_injection(s.ip_addr, injection) for s in servers]

    await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1b']};")
    repl = await get_replication_options("ks1", host, servers[0].ip_addr)
    assert repl['dc1'] == ['rack1b']

    tablet_replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(tablet_replicas) == 4
    for r in tablet_replicas:
        assert len(r.replicas) == 1
        assert r.replicas[0][0] == host_ids[1]

    await cql.run_async("alter keyspace ks2 with replication = {'class': 'NetworkTopologyStrategy', 'dc1' : ['rack1a'], 'dc2' : ['rack2a', 'rack2b']};")
    repl = await get_replication_options("ks2", host, servers[0].ip_addr)
    assert repl['dc1'] == ['rack1a']
    assert len(repl['dc2']) == 2
    assert 'rack2a' in repl['dc2'] and 'rack2b' in repl['dc2']

    tablet_replicas = await get_all_tablet_replicas(manager, servers[0], "ks2", "t")
    assert len(tablet_replicas) == 4
    for r in tablet_replicas:
        assert len(r.replicas) == 3
        ks_replicas = [host_ids[0], host_ids[2], host_ids[3]]
        assert all(replica[0] in ks_replicas for replica in r.replicas)
        assert all(host_id in [r[0] for r in r.replicas] for host_id in ks_replicas)

    try:
        await cql.run_async("alter keyspace ks3 with replication = {'class': 'NetworkTopologyStrategy', 'dc1' : ['rack1a'], 'dc2' : ['rack2a']};")
        assert False
    except ConfigurationException:
        pass

    try:
        await cql.run_async("alter keyspace ks4 with replication = {'class': 'NetworkTopologyStrategy', 'dc1' : ['rack1a', 'rack1b']};")
        assert False
    except ConfigurationException:
        pass

    await cql.run_async("alter keyspace ks5 with replication = {'class': 'NetworkTopologyStrategy', 'dc1' : ['rack1a', 'rack1b'], 'dc2' : 2};")
    repl = await get_replication_options("ks5", host, servers[0].ip_addr)
    assert len(repl['dc1']) == 2
    assert 'rack1a' in repl['dc1'] and 'rack1b' in repl['dc1']
    assert repl['dc2'] == '2'

    await cql.run_async("alter keyspace ks6 with replication = {'class': 'NetworkTopologyStrategy', 'dc1' : 2, 'dc2' : ['rack2a']};")
    repl = await get_replication_options("ks6", host, servers[0].ip_addr)
    assert repl['dc1'] == '2'
    assert len(repl['dc2']) == 1
    assert repl['dc2'][0] == 'rack2a'

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_enforce_rack_list_option(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> None:
    async def get_replication_options(ks: str, host, ip_addr):
        await read_barrier(manager.api, ip_addr)
        res = await cql.run_async(f"SELECT * FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'", host=host)
        repl = parse_replication_options(res[0].replication_v2 or res[0].replication)
        return repl

    injection = "create_with_numeric"
    config = {
        "tablets_mode_for_new_keyspaces": "enabled",
        "rf_rack_valid_keyspaces": "false",
        "error_injections_at_startup": [injection],
        # The RF change waits until every node has complete tablet load stats; the default 60s refresh dominates the runtime.
        "tablet_load_stats_refresh_interval_in_seconds": 1,
    }

    servers = await manager.servers_add(4, config=config, cmdline=['--smp=1'], property_file=[
        {'dc': 'dc1', 'rack': 'rack1a'},
        {'dc': 'dc1', 'rack': 'rack1b'},
        {'dc': 'dc2', 'rack': 'rack2a'},
        {'dc': 'dc2', 'rack': 'rack2b'},
    ])

    cql = manager.get_cql()
    host = (await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 30))[0]

    await cql.run_async(f"create keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 1}} and tablets = {{'initial': 1}};")
    await cql.run_async("create table ks1.t (pk int primary key);")
    repl = await get_replication_options("ks1", host, servers[0].ip_addr)
    assert repl['dc1'] == '1'

    await cql.run_async("CREATE KEYSPACE ksv WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2} AND tablets = {'enabled': false}")

    [await manager.api.disable_injection(s.ip_addr, injection) for s in servers]

    await manager.server_stop_gracefully(servers[-1].server_id)
    failed = False
    try:
        await manager.server_start(server_id=servers[-1].server_id, wait_others=3, connect_driver=True, cmdline_options_override=["--enforce-rack-list", "true"])
    except Exception:
        failed = True
        await manager.server_stop_gracefully(servers[-1].server_id)
        await manager.remove_node(servers[0].server_id, servers[-1].server_id)
    assert failed

    servers = servers[0:-1]

    await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1b']};")
    repl = await get_replication_options("ks1", host, servers[0].ip_addr)
    assert repl['dc1'] == ['rack1b']

    logging.info("Rolling restart")
    await manager.rolling_restart(servers, wait_for_cql=True, cmdline_options_override=["--enforce-rack-list", "true", "--error-injections-at-startup", "[]"])

    await cql.run_async(f"create keyspace ks2 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 2}} and tablets = {{'initial': 4}};")
    repl = await get_replication_options("ks2", host, servers[0].ip_addr)
    assert len(repl['dc1']) == 2
    assert 'rack1a' in repl['dc1'] and 'rack1b' in repl['dc1']

    await cql.run_async(f"create keyspace ks3 with replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} and tablets = {{'initial': 4}};")
    repl = await get_replication_options("ks3", host, servers[0].ip_addr)
    assert len(repl['dc1']) == 1
    assert len(repl['dc2']) == 1
    assert 'rack1a' in repl['dc1'] or 'rack1b' in repl['dc1']
    assert 'rack2a' in repl['dc2']

    await cql.run_async("create keyspace ksv2 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1};")

    failed = False
    try:
        await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2};")
    except Exception:
        failed = True
    assert failed

    await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1b'], 'dc2': 1};")
    repl = await get_replication_options("ks1", host, servers[0].ip_addr)
    assert len(repl['dc1']) == 1
    assert repl['dc1'][0] == 'rack1b'
    assert len(repl['dc2']) == 1
    assert repl['dc2'][0] == 'rack2a'

    # dc1 - removed; dc2 - the same value
    await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': 0, 'dc2': 1};")

    await manager.server_add(config=config, cmdline=["--enforce-rack-list", "true", "--smp", "1"], property_file={'dc': 'dc2', 'rack': 'rack2b'})

    await cql.run_async("alter keyspace ksv with replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1};")

async def check_system_schema_keyspaces(manager, keyspace, replication, next_replication):
    def compare_replications(r1, r2):
        assert len(r1) == len(r2)
        for k, v in r1.items():
            assert k in r2
            is_list = isinstance(r2[k], list)
            if is_list:
                assert len(v) == len(r2[k])
                assert all([rack in r2[k] for rack in v])
                assert all([rack in v for rack in r2[k]])
            else:
                assert len(v) == r2[k]

    await asyncio.gather(*[read_barrier(manager.api, s.ip_addr) for s in await manager.running_servers()])

    cql = manager.get_cql()
    res = await cql.run_async(f"select * from system_schema.keyspaces where keyspace_name = '{keyspace}';")

    repl = parse_replication_options(res[0].replication_v2 or res[0].replication)
    repl.pop('class')
    compare_replications(repl, replication)

    if next_replication is not None:
        next_repl = parse_replication_options(res[0].next_replication)
        next_repl.pop('class')
        compare_replications(next_repl, next_replication)
    else:
        assert res[0].next_replication is None

async def test_multi_rf_change_multi_dc_0_N(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> None:
    """Test RF changes where each DC transitions only between 0 and N replicas."""
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": "false", "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ["--enforce-rack-list", "true", "--smp", "2", '--logger-log-level', 'load_balancer=debug', '--logger-log-level', 'raft_topology=debug']

    servers = [await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1c'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2c'})]

    dc1_host_ids = [await manager.get_host_id(s.server_id) for s in servers[0:3]]
    dc2_host_ids = [await manager.get_host_id(s.server_id) for s in servers[3:6]]

    cql = manager.get_cql()
    dc1_host = (await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 30))[0]

    # Create keyspace with RF=3 in dc1 only.
    await cql.run_async(f"create keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a', 'rack1b', 'rack1c']}} and tablets = {{'initial': 4}};")
    await cql.run_async("create table ks1.t (pk int primary key);")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO ks1.t (pk) VALUES ({k});", host=dc1_host) for k in range(10)])
    await check_system_schema_keyspaces(manager, "ks1", {'dc1': ['rack1a', 'rack1b', 'rack1c']}, None)
    replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(replicas) > 0
    for t in replicas:
        assert len(t.replicas) == 3
        for rep in t.replicas:
            assert rep[0] in dc1_host_ids

    # Move all replicas from dc1 to dc2 (dc1: 3->0, dc2: 0->3).
    await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': [], 'dc2': ['rack2a', 'rack2b', 'rack2c']};")
    await check_system_schema_keyspaces(manager, "ks1", {'dc2': ['rack2a', 'rack2b', 'rack2c']}, None)
    replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(replicas) > 0
    for t in replicas:
        assert len(t.replicas) == 3
        for rep in t.replicas:
            assert rep[0] in dc2_host_ids
        assert all(host in [r[0] for r in t.replicas] for host in dc2_host_ids)

    # Move replicas from dc2 to dc1 with different RF (dc1: 0->2, dc2: 3->0).
    await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a', 'rack1b'], 'dc2': []};")
    await check_system_schema_keyspaces(manager, "ks1", {'dc1': ['rack1a', 'rack1b']}, None)
    replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(replicas) > 0
    for t in replicas:
        assert len(t.replicas) == 2
        for rep in t.replicas:
            assert rep[0] in dc1_host_ids

    # Move replicas from dc1 to dc2 with RF=1 (dc1: 2->0, dc2: 0->1).
    await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': [], 'dc2': ['rack2a']};")
    await check_system_schema_keyspaces(manager, "ks1", {'dc2': ['rack2a']}, None)
    replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(replicas) > 0
    for t in replicas:
        assert len(t.replicas) == 1
        assert t.replicas[0][0] in dc2_host_ids

async def test_multi_rf_change_colocated_tables_0_N(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> None:
    """Test RF changes with colocated tables where each DC transitions only between 0 and N replicas."""
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": "false", "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ["--enforce-rack-list", "true", "--smp", "2", '--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']

    servers = [await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1c'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2c'})]

    cql = manager.get_cql()

    dc1_host = (await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 30))[0]

    await cql.run_async("create keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a']} and tablets = {'initial': 4};")
    await cql.run_async("create table ks1.t (pk int primary key, v int);")
    await cql.run_async("create materialized view ks1.tv as select * from ks1.t where pk is not null and v is not null primary key (pk, v)")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO ks1.t (pk, v) VALUES ({k}, {k});", host=dc1_host) for k in range(10)])

    async def check_replicas(expected_rf: int):
        base_replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
        view_replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "tv", is_view=True)
        assert len(base_replicas) > 0
        assert len(view_replicas) > 0
        for r in base_replicas:
            logger.info(f"base: {r.replicas}")
            assert len(r.replicas) == expected_rf
        for r in view_replicas:
            logger.info(f"view: {r.replicas}")
            assert len(r.replicas) == expected_rf

    await check_system_schema_keyspaces(manager, "ks1", {'dc1': ['rack1a']}, None)
    await check_replicas(1)

    # dc1: 1->0, dc2: 0->3.
    await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': [], 'dc2': ['rack2a', 'rack2b', 'rack2c']};")
    await check_system_schema_keyspaces(manager, "ks1", {'dc2': ['rack2a', 'rack2b', 'rack2c']}, None)
    await check_replicas(3)

    # dc1: 0->1, dc2: 3->0.
    await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a'], 'dc2': []};")
    await check_system_schema_keyspaces(manager, "ks1", {'dc1': ['rack1a']}, None)
    await check_replicas(1)

@pytest.mark.parametrize("enforce_rack_list", ['false', 'true'])
async def test_multi_rf_change_0_N(request: pytest.FixtureRequest, manager: ScyllaClusterManager, enforce_rack_list) -> None:
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": "false", "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ["--enforce-rack-list", enforce_rack_list, "--smp", "2", '--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']

    servers = [await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2b'})]

    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a', 'rack1b']} AND tablets = {'initial': 4}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY)")
        await asyncio.gather(*[cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk) VALUES ({k})", consistency_level=ConsistencyLevel.QUORUM)) for k in range(10)])

        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': ['rack2a', 'rack2b']}}")
        replicas = await get_all_tablet_replicas(manager, servers[0], ks, "t")
        assert len(replicas) > 0
        for r in replicas:
            assert len(r.replicas) == 4

        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 0, 'dc2': ['rack2a', 'rack2b']}}")
        replicas = await get_all_tablet_replicas(manager, servers[0], ks, "t")
        assert len(replicas) > 0
        for r in replicas:
            assert len(r.replicas) == 2

async def test_multi_rf_change_0_N_keeps_rack_list(manager: ScyllaClusterManager) -> None:
    """
    An RF change adds a DC, with one of the two racks of that DC in the rack list. Neither
    rf_rack_valid_keyspaces nor enforce_rack_list is on, so the load balancer plans per DC.

    The plan which completes the RF change used to be made per DC too, while the keyspace still had
    its old replication options, without the added DC. The load balancer then moved some of the new
    replicas to the other rack, and later RF changes of the keyspace failed with
    "replacing racks unsupported".

    Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-7297.
    """
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": "false", "enforce_rack_list": "false",
              "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ['--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']

    servers = [await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2b'})]
    rack2a_host_id = await manager.get_host_id(servers[2].server_id)
    rack2b_host_id = await manager.get_host_id(servers[3].server_id)

    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a']} AND tablets = {'initial': 8}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY)")
        # The load balancer ignores a node until it has the node's load statistics.
        await manager.api.quiesce_topology(servers[0].ip_addr)

        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a'], 'dc2': ['rack2b']}}")
        await manager.api.quiesce_topology(servers[0].ip_addr)

        replicas = await get_all_tablet_replicas(manager, servers[0], ks, "t")
        assert len(replicas) == 8
        for r in replicas:
            hosts = [host for host, _ in r.replicas]
            assert rack2b_host_id in hosts and rack2a_host_id not in hosts, f"The replicas of tablet {r.last_token} are not in the rack list: {r.replicas}"

        # A later RF change needs the replicas to match the rack list.
        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a', 'rack1b'], 'dc2': ['rack2b']}}")
        replicas = await get_all_tablet_replicas(manager, servers[0], ks, "t")
        for r in replicas:
            assert len(r.replicas) == 3

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_multi_rf_change_fails_when_new_rack_leaves(manager: ScyllaClusterManager, scale_timeout) -> None:
    """
    An RF change adds a rack, and the only node of this rack leaves the cluster before the
    end of the RF change. This is possible when the tables of the keyspace are dropped.
    The RF change must fail and keep the old replication, not be retried forever.
    """
    config = {"tablets_mode_for_new_keyspaces": "enabled"}
    servers = await manager.servers_add(2, config=config, property_file=[
        {"dc": "dc1", "rack": "rack1a"},
        {"dc": "dc2", "rack": "rack2a"}])
    cql, hosts = await manager.get_ready_cql(servers)
    dc1_host = hosts[0]
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a']}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY)")

    # Hold the RF change after dc2 gets its replicas, before the new replication is stored.
    injection = "determine_rf_change_actions_per_rack_throw"
    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, injection, one_shot=False) for s in servers])
    rf_change = cql.run_async(
        "ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a'], 'dc2': ['rack2a']}", host=dc1_host)
    await manager.api.wait_for_injection_enter_on_any([s.ip_addr for s in servers], injection, deadline=time.time() + scale_timeout(60))

    # Without tables, nothing keeps the node of rack2a in the cluster.
    await cql.run_async("DROP TABLE ks.t", host=dc1_host)
    await manager.decommission_node(servers[1].server_id)

    # Let the RF change finish.
    await manager.api.disable_injection(servers[0].ip_addr, injection)
    with pytest.raises(InvalidRequest, match="dc2"):
        await rf_change
    await check_system_schema_keyspaces(manager, "ks", {'dc1': ['rack1a']}, None)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_multi_rf_change_fails_when_new_rack_is_leaving(manager: ScyllaClusterManager, scale_timeout) -> None:
    """
    Like test_multi_rf_change_fails_when_new_rack_leaves, but the node of the new rack is still
    leaving at the end of the RF change, because it has tablets of another keyspace.
    The RF change must fail, not store a rack that can be gone soon.
    """
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": False}
    servers = await manager.servers_add(3, config=config, property_file=[
        {"dc": "dc1", "rack": "rack1a"},
        {"dc": "dc2", "rack": "rack2a"},
        {"dc": "dc2", "rack": "rack2b"}])
    cql, hosts = await manager.get_ready_cql(servers)
    dc1_host = hosts[0]
    await cql.run_async("CREATE KEYSPACE other WITH replication = {'class': 'NetworkTopologyStrategy', 'dc2': 1} AND tablets = {'initial': 8}")
    await cql.run_async("CREATE TABLE other.t (pk int PRIMARY KEY)")
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a']}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY)")

    # Hold the RF change after rack2a gets its replicas, before the new replication is stored.
    # This also holds all tablet migrations.
    injection = "determine_rf_change_actions_per_rack_throw"
    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, injection, one_shot=False) for s in servers])
    rf_change = cql.run_async(
        "ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a'], 'dc2': ['rack2a']}", host=dc1_host)
    await manager.api.wait_for_injection_enter_on_any([s.ip_addr for s in servers], injection, deadline=time.time() + scale_timeout(60))

    await cql.run_async("DROP TABLE ks.t", host=dc1_host)
    decommission = asyncio.create_task(manager.decommission_node(servers[1].server_id, expected_error="Decommission failed"))
    async def leave_requested():
        rows = await cql.run_async("SELECT topology_request FROM system.topology WHERE key = 'topology'", host=dc1_host)
        return any(row.topology_request == 'leave' for row in rows) or None
    await wait_for(leave_requested, time.time() + scale_timeout(60))

    # Let the RF change finish. The load balancer cancels the decommission in the same step, because
    # during an RF change it moves tablets only within their rack.
    await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, injection) for s in servers])
    with pytest.raises(InvalidRequest, match="rack2a"):
        await rf_change
    await decommission
    await check_system_schema_keyspaces(manager, "ks", {'dc1': ['rack1a']}, None)

async def test_multi_rf_change_stores_racks_with_replicas(manager: ScyllaClusterManager) -> None:
    """
    When rack lists are enforced, ALTER KEYSPACE that adds a datacenter with a numeric RF
    picks the racks at random. The rack list stored at the end of the RF change must name
    the racks that got the replicas.

    Reproduces SCYLLADB-7530.
    """
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": False, "enforce_rack_list": True}
    servers = await manager.servers_add(4, config=config, property_file=[
        {"dc": "dc1", "rack": "rack1a"},
        {"dc": "dc2", "rack": "rack2a"},
        {"dc": "dc2", "rack": "rack2b"},
        {"dc": "dc2", "rack": "rack2c"}])
    rack_of_host = {await manager.get_host_id(s.server_id): s.rack for s in servers}
    cql, _ = await manager.get_ready_cql(servers)

    # Two random picks of 1 rack out of 3 are often equal. For all 6 keyspaces, that happens once in 729 runs.
    keyspaces = [f"ks{i}" for i in range(6)]
    for ks in keyspaces:
        await cql.run_async(f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a']}}"
                            " AND tablets = {'initial': 1}")
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY)")

    await asyncio.gather(*[
        cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a'], 'dc2': 1}}")
        for ks in keyspaces])

    await asyncio.gather(*[read_barrier(manager.api, s.ip_addr) for s in servers])
    for ks in keyspaces:
        tablets = await get_all_tablet_replicas(manager, servers[0], ks, "t")
        racks_with_replicas = {rack_of_host[host] for tablet in tablets for host, _ in tablet.replicas}
        replication = get_replication(cql, ks)
        assert racks_with_replicas == {"rack1a", *replication["dc2"]}, f"{ks} is stored with {replication}"

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_multi_rf_change_keeps_concurrent_durable_writes(manager: ScyllaClusterManager, scale_timeout) -> None:
    """
    ALTER KEYSPACE can set durable_writes while an RF change of the same keyspace is running.
    The end of the RF change must not reset it.
    """
    config = {"tablets_mode_for_new_keyspaces": "enabled"}
    servers = await manager.servers_add(2, config=config, property_file=[
        {"dc": "dc1", "rack": "rack1a"},
        {"dc": "dc2", "rack": "rack2a"}])
    cql, _ = await manager.get_ready_cql(servers)
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a']}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY)")

    # Hold the RF change after dc2 gets its replicas, before the new replication is stored.
    injection = "determine_rf_change_actions_per_rack_throw"
    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, injection, one_shot=False) for s in servers])
    rf_change = cql.run_async(
        "ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a'], 'dc2': ['rack2a']}")
    await manager.api.wait_for_injection_enter_on_any([s.ip_addr for s in servers], injection, deadline=time.time() + scale_timeout(60))

    await cql.run_async("ALTER KEYSPACE ks WITH durable_writes = false")

    # Let the RF change finish.
    await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, injection) for s in servers])
    await rf_change

    await check_system_schema_keyspaces(manager, "ks", {'dc1': ['rack1a'], 'dc2': ['rack2a']}, None)
    rows = await cql.run_async("SELECT durable_writes FROM system_schema.keyspaces WHERE keyspace_name = 'ks'")
    assert rows[0].durable_writes is False

@pytest.mark.parametrize("enforce_rack_list", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_multi_rf_change_completes_when_new_rack_cannot_leave(manager: ScyllaClusterManager, scale_timeout, enforce_rack_list: bool) -> None:
    """
    An RF change adds replicas in rack2a, and then the only node of this rack is decommissioned.
    The replicas can't move to another rack, so the decommission must fail and the RF change must complete.
    """
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": False, "enforce_rack_list": enforce_rack_list}
    servers = await manager.servers_add(3, config=config, property_file=[
        {"dc": "dc1", "rack": "rack1a"},
        {"dc": "dc2", "rack": "rack2a"},
        {"dc": "dc2", "rack": "rack2b"}])
    rack_of_host = {await manager.get_host_id(s.server_id): s.rack for s in servers}
    cql, hosts = await manager.get_ready_cql(servers)
    dc1_host = hosts[0]
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a']} AND tablets = {'initial': 8}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY)")

    # Hold the RF change after rack2a gets its replicas, before the new replication is stored.
    # This also holds all tablet migrations.
    injection = "determine_rf_change_actions_per_rack_throw"
    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, injection, one_shot=False) for s in servers])
    rf_change = cql.run_async(
        "ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a'], 'dc2': ['rack2a']}", host=dc1_host)
    await manager.api.wait_for_injection_enter_on_any([s.ip_addr for s in servers], injection, deadline=time.time() + scale_timeout(60))

    decommission = asyncio.create_task(manager.decommission_node(servers[1].server_id, expected_error="Decommission failed"))
    async def leave_requested():
        rows = await cql.run_async("SELECT topology_request FROM system.topology WHERE key = 'topology'", host=dc1_host)
        return any(row.topology_request == 'leave' for row in rows) or None
    await wait_for(leave_requested, time.time() + scale_timeout(60))

    # Let the RF change finish, and then the decommission.
    await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, injection) for s in servers])
    await rf_change
    await decommission

    await check_system_schema_keyspaces(manager, "ks", {'dc1': ['rack1a'], 'dc2': ['rack2a']}, None)
    tablets = await get_all_tablet_replicas(manager, servers[0], "ks", "t")
    assert {rack_of_host[host] for tablet in tablets for host, _ in tablet.replicas} == {"rack1a", "rack2a"}

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_multi_rf_increase_abort_0_N(request: pytest.FixtureRequest, manager: ScyllaClusterManager, scale_timeout) -> None:
    """Test aborting a 0->N RF increase (adding a new DC)."""
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": "false", "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ["--enforce-rack-list", "true", "--smp", "2", '--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']
    injection = "determine_rf_change_actions_per_rack_throw"

    servers = [await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1c'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2c'})]

    dc1_host_ids = [await manager.get_host_id(s.server_id) for s in servers[0:3]]

    cql = manager.get_cql()

    dc1_host = (await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + scale_timeout(30)))[0]

    await cql.run_async(f"create keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a', 'rack1b', 'rack1c']}} and tablets = {{'initial': 4}};")
    await cql.run_async("create table ks1.t (pk int primary key, v int);")
    await cql.run_async("create materialized view ks1.tv as select * from ks1.t where pk is not null and v is not null primary key (v, pk)")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO ks1.t (pk, v) VALUES ({k}, {k});", host=dc1_host) for k in range(10)])

    for s in servers:
        await manager.api.enable_injection(s.ip_addr, injection, one_shot=False)

    # Add dc2 (dc2: 0->3).
    async def alter_keyspace():
        await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a', 'rack1b', 'rack1c'], 'dc2': ['rack2a', 'rack2b', 'rack2c']};")

    alter_task = asyncio.create_task(alter_keyspace())

    await manager.api.wait_for_injection_enter_on_any([s.ip_addr for s in servers], injection, deadline=time.time() + scale_timeout(60))
    await check_system_schema_keyspaces(manager, "ks1", {'dc1': ['rack1a', 'rack1b', 'rack1c']}, {'dc1': ['rack1a', 'rack1b', 'rack1c'], 'dc2': ['rack2a', 'rack2b', 'rack2c']})

    task_manager_client = TaskManagerClient(manager.api)
    tasks = await task_manager_client.list_tasks(servers[0].ip_addr, "global_topology_requests")
    rf_change_tasks = [t for t in tasks if t.type == "keyspace_rf_change"]
    assert len(rf_change_tasks) == 1
    task_id = rf_change_tasks[0].task_id
    await task_manager_client.abort_task(servers[0].ip_addr, task_id)

    for s in servers:
        await manager.api.message_injection(s.ip_addr, injection)
        await manager.api.disable_injection(s.ip_addr, injection)

    task = await task_manager_client.wait_for_task(servers[0].ip_addr, task_id)
    assert task.state == "failed"

    failed = False
    try:
        await alter_task
    except Exception as e:
        failed = True
    assert failed

    await check_system_schema_keyspaces(manager, "ks1", {'dc1': ['rack1a', 'rack1b', 'rack1c']}, None)
    replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(replicas) > 0
    for t in replicas:
        assert len(t.replicas) == 3
        for rep in t.replicas:
            assert rep[0] in dc1_host_ids
    view_replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "tv", is_view=True)
    assert len(view_replicas) > 0
    for t in view_replicas:
        assert len(t.replicas) == 3
        for rep in t.replicas:
            assert rep[0] in dc1_host_ids

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_multi_rf_decrease_abort_0_N(request: pytest.FixtureRequest, manager: ScyllaClusterManager, scale_timeout) -> None:
    """Test aborting an N->0 RF decrease (removing a DC). Abort should not be allowed."""
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": "false", "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ["--enforce-rack-list", "true", "--smp", "2", '--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']
    injection = "determine_rf_change_actions_per_rack_throw"

    servers = [await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1c'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2c'})]

    dc1_host_ids = [await manager.get_host_id(s.server_id) for s in servers[0:3]]

    cql = manager.get_cql()

    await cql.run_async(f"create keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a', 'rack1b', 'rack1c'], 'dc2': ['rack2a', 'rack2b', 'rack2c']}} and tablets = {{'initial': 4}};")
    await cql.run_async("create table ks1.t (pk int primary key, v int);")
    await cql.run_async("create materialized view ks1.tv as select * from ks1.t where pk is not null and v is not null primary key (v, pk)")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO ks1.t (pk, v) VALUES ({k}, {k});") for k in range(10)])

    for s in servers:
        await manager.api.enable_injection(s.ip_addr, injection, one_shot=False)

    # Remove dc2 (dc2: 3->0).
    async def alter_keyspace():
        await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a', 'rack1b', 'rack1c'], 'dc2': []};")

    alter_task = asyncio.create_task(alter_keyspace())

    await manager.api.wait_for_injection_enter_on_any([s.ip_addr for s in servers], injection, deadline=time.time() + scale_timeout(60))
    await check_system_schema_keyspaces(manager, "ks1", {'dc1': ['rack1a', 'rack1b', 'rack1c'], 'dc2': ['rack2a', 'rack2b', 'rack2c']}, {'dc1': ['rack1a', 'rack1b', 'rack1c']})

    task_manager_client = TaskManagerClient(manager.api)
    tasks = await task_manager_client.list_tasks(servers[0].ip_addr, "global_topology_requests")
    rf_change_tasks = [t for t in tasks if t.type == "keyspace_rf_change"]
    assert len(rf_change_tasks) == 1
    task_id = rf_change_tasks[0].task_id
    await task_manager_client.abort_task(servers[0].ip_addr, task_id)

    for s in servers:
        await manager.api.message_injection(s.ip_addr, injection)
        await manager.api.disable_injection(s.ip_addr, injection)

    # Aborting a rf change that removed replicas isn't allowed.
    task = await task_manager_client.wait_for_task(servers[0].ip_addr, task_id)
    assert task.state == "done"

    await alter_task

    await check_system_schema_keyspaces(manager, "ks1", {'dc1': ['rack1a', 'rack1b', 'rack1c']}, None)
    replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(replicas) > 0
    for t in replicas:
        assert len(t.replicas) == 3
        for rep in t.replicas:
            assert rep[0] in dc1_host_ids
    view_replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "tv", is_view=True)
    assert len(view_replicas) > 0
    for t in view_replicas:
        assert len(t.replicas) == 3
        for rep in t.replicas:
            assert rep[0] in dc1_host_ids

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_multi_rf_of_many_keyspaces_0_N(request: pytest.FixtureRequest, manager: ScyllaClusterManager, scale_timeout) -> None:
    """Test concurrent 0->N RF changes across multiple keyspaces."""
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": "false", "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ["--enforce-rack-list", "true", "--smp", "4", '--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']
    injection = "determine_rf_change_actions_per_rack_throw"

    servers = [await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2b'})]

    dc2_host_ids = [await manager.get_host_id(s.server_id) for s in servers[2:4]]

    cql = manager.get_cql()

    dc1_host = (await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + scale_timeout(30)))[0]

    await cql.run_async(f"create keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a']}} and tablets = {{'initial': 1}};")
    await cql.run_async("create table ks1.t (pk int primary key, v int);")
    await cql.run_async("create materialized view ks1.tv as select * from ks1.t where pk is not null and v is not null primary key (v, pk)")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO ks1.t (pk, v) VALUES ({k}, {k});", host=dc1_host) for k in range(10)])

    await cql.run_async(f"create keyspace ks2 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1b']}} and tablets = {{'initial': 1}};")
    await cql.run_async("create table ks2.t (pk int primary key, v int);")
    await cql.run_async("create materialized view ks2.tv as select * from ks2.t where pk is not null and v is not null primary key (v, pk)")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO ks2.t (pk, v) VALUES ({k}, {k});", host=dc1_host) for k in range(10)])

    for s in servers:
        await manager.api.enable_injection(s.ip_addr, injection, one_shot=False)

    # Move each keyspace from dc1 to dc2 (dc1: 1->0, dc2: 0->2).
    async def alter_keyspace1():
        await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': [], 'dc2': ['rack2a', 'rack2b']};", timeout=400)

    async def alter_keyspace2():
        await cql.run_async("alter keyspace ks2 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': [], 'dc2': ['rack2a', 'rack2b']};", timeout=400)
    alter_task1 = asyncio.create_task(alter_keyspace1())
    alter_task2 = asyncio.create_task(alter_keyspace2())

    # Wait for every keyspace to reach the barrier.
    await manager.api.wait_for_injection_enter_on_any([s.ip_addr for s in servers], injection, threshold=2, deadline=time.time() + scale_timeout(60))

    for s in servers:
        await manager.api.message_injection(s.ip_addr, injection)
        await manager.api.disable_injection(s.ip_addr, injection)

    await alter_task1
    await alter_task2

    for ks in ["ks1", "ks2"]:
        await check_system_schema_keyspaces(manager, ks, {'dc2': ['rack2a', 'rack2b']}, None)
        replicas = await get_all_tablet_replicas(manager, servers[0], ks, "t")
        assert len(replicas) > 0
        for t in replicas:
            assert len(t.replicas) == 2
            for rep in t.replicas:
                assert rep[0] in dc2_host_ids
            for host_id in dc2_host_ids:
                assert host_id in [r[0] for r in t.replicas]
        view_replicas = await get_all_tablet_replicas(manager, servers[0], ks, "tv", is_view=True)
        assert len(view_replicas) > 0
        for t in view_replicas:
            assert len(t.replicas) == 2
            for rep in t.replicas:
                assert rep[0] in dc2_host_ids
            for host_id in dc2_host_ids:
                assert host_id in [r[0] for r in t.replicas]

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_multi_rf_increase_before_decrease_0_N(request: pytest.FixtureRequest, manager: ScyllaClusterManager, scale_timeout) -> None:
    """Test aborting an RF change that involves both 0->N increase and N->0 decrease across DCs."""
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": "false", "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ["--enforce-rack-list", "true", "--smp", "2", '--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']
    injection = "determine_rf_change_actions_per_rack_throw"

    servers = [await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1c'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2b'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2c'})]

    host_ids = [await manager.get_host_id(s.server_id) for s in servers]

    cql = manager.get_cql()

    dc1_host = (await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + scale_timeout(30)))[0]

    # Start with dc1 only (dc2: 0).
    await cql.run_async(f"create keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a', 'rack1b', 'rack1c']}} and tablets = {{'initial': 4}};")
    await cql.run_async("create table ks1.t (pk int primary key, v int);")
    await cql.run_async("create materialized view ks1.tv as select * from ks1.t where pk is not null and v is not null primary key (v, pk)")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO ks1.t (pk, v) VALUES ({k}, {k});", host=dc1_host) for k in range(10)])

    for s in servers:
        await manager.api.enable_injection(s.ip_addr, injection, one_shot=False)

    # Move all replicas from dc1 to dc2 (dc1: 3->0, dc2: 0->3).
    async def alter_keyspace():
        await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': [], 'dc2': ['rack2a', 'rack2b', 'rack2c']};")

    alter_task = asyncio.create_task(alter_keyspace())

    await manager.api.wait_for_injection_enter_on_any([s.ip_addr for s in servers], injection, deadline=time.time() + scale_timeout(60))

    dc1_host_ids = set(host_ids[0:3])
    replicas_mid = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(replicas_mid) > 0
    for t in replicas_mid:
        t_dc1 = [r for r in t.replicas if r[0] in dc1_host_ids]
        # dc1 replicas must not have decreased (still 3)
        assert len(t_dc1) == 3, f"Expected 3 dc1 replicas, got {len(t_dc1)}"

    task_manager_client = TaskManagerClient(manager.api)
    tasks = await task_manager_client.list_tasks(servers[0].ip_addr, "global_topology_requests")
    rf_change_tasks = [t for t in tasks if t.type == "keyspace_rf_change"]
    assert len(rf_change_tasks) == 1
    task_id = rf_change_tasks[0].task_id
    await task_manager_client.abort_task(servers[0].ip_addr, task_id)

    for s in servers:
        await manager.api.message_injection(s.ip_addr, injection)
        await manager.api.disable_injection(s.ip_addr, injection)

    task = await task_manager_client.wait_for_task(servers[0].ip_addr, task_id)
    assert task.state == "failed"

    failed = False
    try:
        await alter_task
    except Exception as e:
        failed = True
    assert failed

    await check_system_schema_keyspaces(manager, "ks1", {'dc1': ['rack1a', 'rack1b', 'rack1c']}, None)
    replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(replicas) > 0
    for t in replicas:
        assert len(t.replicas) == 3
        for rep in t.replicas:
            assert rep[0] in host_ids[0:3]
        assert all(host in [r[0] for r in t.replicas] for host in host_ids[0:3])
    view_replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "tv", is_view=True)
    assert len(view_replicas) > 0
    for t in view_replicas:
        assert len(t.replicas) == 3
        for rep in t.replicas:
            assert rep[0] in host_ids[0:3]
        assert all(host in [r[0] for r in t.replicas] for host in host_ids[0:3])

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_numeric_rf_to_rack_list_conversion_abort(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> None:
    async def get_replication_options(ks: str, host, ip_addr):
        await read_barrier(manager.api, ip_addr)
        res = await cql.run_async(f"SELECT * FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'", host=host)
        repl = parse_replication_options(res[0].replication_v2 or res[0].replication)
        return repl

    numeric_injection = "create_with_numeric"
    colocation_injection = "wait_with_rack_list_colocation"
    config = {"tablets_mode_for_new_keyspaces": "enabled", "error_injections_at_startup": [numeric_injection, colocation_injection]}
    cmdline = [
        '--logger-log-level', 'load_balancer=debug',
        '--smp=2',
    ]

    servers = [await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
                await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'})]

    host_ids = [await manager.get_host_id(s.server_id) for s in servers]

    cql = manager.get_cql()
    host = (await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 30))[0]

    await cql.run_async(f"create keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 1}} and tablets = {{'initial': 4}};")
    await cql.run_async("create table ks1.t (pk int primary key);")
    repl = await get_replication_options("ks1", host, servers[0].ip_addr)
    assert repl['dc1'] == '1'

    [await manager.api.disable_injection(s.ip_addr, numeric_injection) for s in servers]

    coord = await get_topology_coordinator(manager)
    coord_serv = await manager.find_server_by_host_id(servers, coord)
    s1_log = await manager.server_open_log(coord_serv.server_id)
    s1_mark = await s1_log.mark()

    async def alter_keyspace():
        await cql.run_async("alter keyspace ks1 with replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1b']};")

    alter_task = asyncio.create_task(alter_keyspace())

    await s1_log.wait_for('In make_rack_list_colocation_plan', from_mark=s1_mark)

    task_manager_client = TaskManagerClient(manager.api)
    tasks = await task_manager_client.list_tasks(servers[0].ip_addr, "global_topology_requests")
    rf_change_tasks = [t for t in tasks if t.type == "keyspace_rf_change"]
    assert len(rf_change_tasks) == 1
    task_id = rf_change_tasks[0].task_id
    await task_manager_client.abort_task(servers[0].ip_addr, task_id)

    task = await task_manager_client.wait_for_task(servers[0].ip_addr, task_id)
    assert task.state == "failed"

    failed = False
    try:
        await alter_task
    except Exception as e:
        failed = True
    assert failed

    repl = await get_replication_options("ks1", host, servers[0].ip_addr)
    assert repl['dc1'] == '1'

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_failed_tablet_rebuild_is_retried(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> None:
    async def alter_keyspace(new_rf):
        await cql.run_async(f"alter keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', {new_rf}}};")

    injection = "rebuild_repair_stage_fail"
    config = {"tablets_mode_for_new_keyspaces": "enabled", "error_injections_at_startup": [injection]}
    cmdline = [
        '--logger-log-level', 'load_balancer=debug',
        '--smp=2',
    ]

    servers = await manager.servers_add(3, config=config, cmdline=cmdline, property_file=[
        {'dc': 'dc1', 'rack': 'rack1a'},
        {'dc': 'dc1', 'rack': 'rack1b'},
        {'dc': 'dc1', 'rack': 'rack1c'},
    ])

    cql = manager.get_cql()

    await cql.run_async(f"create keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a']}} and tablets = {{'initial': 4}};")
    await cql.run_async("create table ks1.t (pk int primary key);")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO ks1.t (pk) VALUES ({pk});") for pk in range(16)])

    coord = await get_topology_coordinator(manager)
    coord_serv = await manager.find_server_by_host_id(servers, coord)
    log = await manager.server_open_log(coord_serv.server_id)
    mark = await log.mark()

    # ALTER returns only after the topology goes idle, which the endless retries
    # prevent while the injection is enabled. So don't await ALTERs until it's disabled.
    alter1 = asyncio.create_task(alter_keyspace("'dc1': ['rack1a', 'rack1b']"))

    await log.wait_for('updating topology state: Retry failed tablet rebuilds', from_mark=mark)

    alter2 = asyncio.create_task(alter_keyspace("'dc1': ['rack1a', 'rack1b', 'rack1c']"))
    await log.wait_for('Invalid state of a tablet', from_mark=mark)

    mark1 = await log.mark()
    [await manager.api.disable_injection(s.ip_addr, injection) for s in servers]

    await log.wait_for('No failed RF change rebuilds to retry', from_mark=mark1)

    await alter1
    with pytest.raises(InvalidRequest, match="Invalid state of a tablet"):
        await alter2

    await manager.api.quiesce_topology(coord_serv.ip_addr)

    await alter_keyspace("'dc1': ['rack1a', 'rack1b', 'rack1c']")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_failed_tablet_rebuild_is_retried_on_alter(manager: ScyllaClusterManager) -> None:
    async def alter_keyspace(new_rf):
        await cql.run_async(f"alter keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', {new_rf}}};")

    fail_injection = "rebuild_repair_stage_fail"
    skip_fix_injection = "maybe_retry_failed_rf_change_tablet_rebuilds_skip"
    config = {
        "tablets_mode_for_new_keyspaces": "enabled",
        "error_injections_at_startup": [skip_fix_injection, fail_injection],
    }
    cmdline = [
        '--logger-log-level', 'load_balancer=debug',
        '--smp=2',
    ]

    servers = [await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
               await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
               await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1c'})]

    cql = manager.get_cql()

    await cql.run_async(f"create keyspace ks1 with replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1a']}} and tablets = {{'initial': 4}};")
    await cql.run_async("create table ks1.t (pk int primary key);")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO ks1.t (pk) VALUES ({pk});") for pk in range(16)])

    await alter_keyspace("'dc1': ['rack1a', 'rack1b']")

    tablet_replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(tablet_replicas) == 4
    for r in tablet_replicas:
        assert len(r.replicas) == 1

    [await manager.api.disable_injection(s.ip_addr, fail_injection) for s in servers]

    await alter_keyspace("'dc1': ['rack1a', 'rack1b']")

    tablet_replicas = await get_all_tablet_replicas(manager, servers[0], "ks1", "t")
    assert len(tablet_replicas) == 4
    for r in tablet_replicas:
        assert len(r.replicas) == 2

# Regression test: when the target rack in a rack_list colocation has no
# available nodes (all excluded), the ALTER KEYSPACE must fail promptly
# instead of livelocking with the request endlessly bouncing between
# paused and resumed states.
@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_rack_list_colocation_livelock_no_target_nodes(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> None:
    async def get_replication_options(ks: str, host=None):
        res = await cql.run_async(f"SELECT * FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'", host=host)
        repl = parse_replication_options(res[0].replication_v2 or res[0].replication)
        return repl

    numeric_injection = "create_with_numeric"
    colocation_injection = "wait_with_rack_list_colocation"
    config = {
        "tablets_mode_for_new_keyspaces": "enabled",
        "error_injections_at_startup": [numeric_injection, colocation_injection],
        "failure_detector_timeout_in_ms": 2000,
        "tablet_load_stats_refresh_interval_in_seconds": 1,
    }
    cmdline = ['--logger-log-level', 'load_balancer=debug', '--smp=2']

    servers = [
        await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
        await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1a'}),
        await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1b'}),
    ]

    host_ids = [await manager.get_host_id(s.server_id) for s in servers]

    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    live_host = hosts[0]

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1} AND tablets = {'initial': 8}", host=live_host) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY);", host=live_host)
        repl = await get_replication_options(ks, host=live_host)
        assert repl['dc1'] == '1'

        # Verify at least one tablet is on rack1a so colocation is triggered
        # when we ALTER to ['rack1b'].
        tablet_replicas = await get_all_tablet_replicas(manager, servers[0], ks, "t")
        rack1a_tablets = [r for r in tablet_replicas if r.replicas[0][0] in (host_ids[0], host_ids[1])]
        assert len(rack1a_tablets) > 0, "Need at least one tablet on rack1a for colocation to trigger"

        # Disable the numeric injection so ALTER produces rack_list format.
        for s in servers:
            await manager.api.disable_injection(s.ip_addr, numeric_injection)

        # Find topology coordinator and open its log.
        coord = await get_topology_coordinator(manager)
        coord_serv = await manager.find_server_by_host_id(servers, coord)
        coord_log = await manager.server_open_log(coord_serv.server_id)
        mark = await coord_log.mark()

        # ALTER KEYSPACE in background: convert numeric RF=1 to rack_list ['rack1b'].
        # Tablets on rack1a need colocation to rack1b first. The injection prevents
        # colocation from progressing.
        async def alter_keyspace():
            await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1b']}};", host=live_host)
        alter_task = asyncio.create_task(alter_keyspace())

        # Wait for the request to be paused for colocation.
        await coord_log.wait_for(f'keyspace_rf_change for keyspace {ks} postponed for colocation', from_mark=mark)

        # Stop the rack1b node and mark it as excluded. The node remains in the
        # topology with state=normal but is_excluded()=true, so
        # make_rack_list_colocation_plan skips it when building nodes_by_load_dst.
        await manager.server_stop(servers[2].server_id, convict=True)
        await manager.others_not_see_server(servers[2].ip_addr)
        await manager.api.exclude_node(servers[0].ip_addr, hosts=[host_ids[2]])
        live_servers = servers[:2]

        # Re-detect coordinator (may have changed if servers[2] was the coordinator).
        coord = await get_topology_coordinator(manager)
        coord_serv = await manager.find_server_by_host_id(live_servers, coord)
        coord_log = await manager.server_open_log(coord_serv.server_id)

        # Disable the colocation injection on live nodes so the real colocation
        # plan runs. rack1b has no non-excluded nodes, so the system must detect
        # the situation and fail the ALTER rather than looping forever.
        for s in live_servers:
            await manager.api.disable_injection(s.ip_addr, colocation_injection)

        # The ALTER must complete (with an error) within a reasonable time.
        # If the livelock bug is present, this times out.
        try:
            await asyncio.wait_for(alter_task, timeout=60)
        except asyncio.TimeoutError:
            alter_task.cancel()
            try:
                await alter_task
            except (asyncio.CancelledError, Exception):
                pass
            pytest.fail("ALTER KEYSPACE livelocked: request kept bouncing between paused and resumed states")
        except Exception:
            pass  # Expected: ALTER should fail when target rack has no available nodes

        # The ALTER should not have succeeded — the keyspace must still have
        # its original numeric RF.
        repl = await get_replication_options(ks, host=live_host)
        assert repl['dc1'] == '1'

# Reproducer for https://github.com/scylladb/scylladb/issues/18110
# Check that an existing cached read, will be cleaned up when the tablet it reads
# from is migrated away.
async def test_saved_readers_tablet_migration(manager: ScyllaClusterManager, build_mode):
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}

    if build_mode != "release":
        cfg['error_injections_at_startup'] = [{'name': 'querier-cache-ttl-seconds', 'value': 999999999}]

    servers = await manager.servers_add(2, config=cfg)
    await manager.disable_tablet_balancing()

    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH"
                        " replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                        " and tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int, ck int, c int, PRIMARY KEY (pk, ck));")

        logger.info("Populating table")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, ck, c) VALUES (0, {k}, 0);") for k in range(128)])

        statement = SimpleStatement(f"SELECT * FROM {ks}.test WHERE pk = 0", fetch_size=10)
        cql.execute(statement)

        def get_querier_cache_population(server):
            metrics = requests.get(f"http://{server.ip_addr}:9180/metrics").text
            pattern = re.compile("^scylla_database_querier_cache_population")
            for metric in metrics.split('\n'):
                if pattern.match(metric) is not None:
                    return int(float(metric.split()[1]))

        assert any(map(lambda x: x > 0, [get_querier_cache_population(server) for server in servers]))

        table_id = await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = 'test'")
        table_id = table_id[0].id

        tablet_infos = await cql.run_async(f"SELECT last_token, replicas FROM system.tablets WHERE table_id = {table_id}")
        tablet_infos = list(tablet_infos)

        assert len(tablet_infos) == 1
        tablet_info = tablet_infos[0]
        assert len(tablet_info.replicas) == 1

        hosts = {await manager.get_host_id(server.server_id) for server in servers}
        print(f"HOSTS: {hosts}")
        source_host, source_shard = tablet_info.replicas[0]

        hosts.remove(str(source_host))
        target_host, target_shard = list(hosts)[0], source_shard

        await manager.api.move_tablet(
            node_ip=servers[0].ip_addr,
            ks=ks,
            table="test",
            src_host=source_host,
            src_shard=source_shard,
            dst_host=target_host,
            dst_shard=target_shard,
            token=tablet_info.last_token)

        # The tablet move should have evicted the cached reader.
        assert all(map(lambda x: x == 0, [get_querier_cache_population(server) for server in servers]))

# Reproducer for https://github.com/scylladb/scylladb/issues/19052
#   1) table A has N tablets and views
#   2) migration starts for a tablet of A from node 1 to 2.
#   3) migration is at write_both_read_old stage
#   4) coordinator will push writes to both nodes
#   5) A has view, so writes to it will also result in reads (table::push_view_replica_updates())
#   6) tablet's update_effective_replication_map() is not refreshing tablet sstable set (for new tablet migrating in)
#   7) so read on step 5 is not being able to find sstable set for tablet migrating in
@pytest.mark.parametrize("with_cache", ['false', 'true'])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_read_of_pending_replica_during_migration(manager: ScyllaClusterManager, with_cache):
    logger.info("Bootstrapping cluster")
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'raft_topology=debug',
        '--enable-cache', with_cache,
    ]
    servers = [await manager.server_add(cmdline=cmdline, config=cfg)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1};") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv1 AS \
            SELECT * FROM {ks}.test WHERE pk IS NOT NULL AND c IS NOT NULL \
            PRIMARY KEY (c, pk);")

        servers.append(await manager.server_add(cmdline=cmdline, config=cfg))

        key = 7 # Whatever
        tablet_token = 0 # Doesn't matter since there is one tablet
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({key}, 0)")
        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == 1

        replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)

        s0_host_id = await manager.get_host_id(servers[0].server_id)
        s1_host_id = await manager.get_host_id(servers[1].server_id)
        dst_shard = 0

        await manager.api.enable_injection(servers[1].ip_addr, "stream_mutation_fragments", one_shot=True)
        s1_log = await manager.server_open_log(servers[1].server_id)
        s1_mark = await s1_log.mark()

        # Drop cache to remove dummy entry indicating that underlying mutation source is empty
        await manager.api.drop_sstable_caches(servers[1].ip_addr)

        migration_task = asyncio.create_task(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, dst_shard, tablet_token))

        await manager.api.wait_for_injection_enter(servers[1].ip_addr, "stream_mutation_fragments")
        s1_mark = await s1_log.mark()

        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({key}, 1)")
        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == 1

        # Release abandoned streaming
        await manager.api.message_injection(servers[1].ip_addr, "stream_mutation_fragments")
        await s1_log.wait_for('stream_mutation_fragments: done', from_mark=s1_mark)

        logger.info("Waiting for migration to finish")
        await migration_task
        logger.info("Migration done")

        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == 1


# This test checks that --enable-tablets option and the TABLETS parameters of the CQL CREATE KEYSPACE
# statement are mutually correct.
@pytest.mark.parametrize("tablets_mode_for_new_keyspaces", ["enabled", "disabled", "enforced"])
async def test_keyspace_creation_cql_vs_config_sanity(manager: ScyllaClusterManager, tablets_mode_for_new_keyspaces):
    cfg = {'tablets_mode_for_new_keyspaces': tablets_mode_for_new_keyspaces}
    server = await manager.server_add(config=cfg)
    cql = manager.get_cql()

    """
    tablets_mode_for_new_keyspaces |       enabled      |      disabled      |      enforced      |
                                   |--------------------|--------------------|--------------------|
             AND tablets = {}      | enabled | disabled | enabled | disabled | enabled | disabled |
                                   |   None  |          |         |   None   |   None  |          |
    -------------------------------|---------|----------|---------|----------|--------------------|
         "NetworkTopologyStrategy" |    OK   |    OK    |    OK   |    OK    |    OK   |   Error  |
         "SimpleStrategy"          |  Error  |    OK    |  Error  |    OK    |  Error  |   Error  |
         "EverywhereStrategy"      |  Error  |    OK    |  Error  |    OK    |  Error  |   Error  |
         "LocalStrategy"           |  Error  |    OK    |  Error  |    OK    |  Error  |   Error  |
    """
    # One server per mode: the cql_tablets_params x replication_strategy cases share it to save boots.
    failures = []
    for cql_tablets_params in ["enabled", "disabled", None]:
        for replication_strategy in ["NetworkTopologyStrategy", "SimpleStrategy", "EverywhereStrategy", "LocalStrategy"]:
            no_misconfiguration = (
                (replication_strategy == "NetworkTopologyStrategy" and (tablets_mode_for_new_keyspaces != "enforced" or cql_tablets_params != "disabled"))
                or (tablets_mode_for_new_keyspaces == "enabled" and cql_tablets_params == "disabled")
                or (tablets_mode_for_new_keyspaces == "disabled" and cql_tablets_params != "enabled")
            )
            expect_tablets = (replication_strategy == "NetworkTopologyStrategy") and (
                (tablets_mode_for_new_keyspaces == "enforced" and cql_tablets_params != "disabled")
                or (tablets_mode_for_new_keyspaces == "enabled" and cql_tablets_params != "disabled")
                or (tablets_mode_for_new_keyspaces == "disabled" and cql_tablets_params == "enabled")
            )

            if no_misconfiguration:
                expectation = does_not_raise()
            else:
                expectation = pytest.raises(ConfigurationException)

            tablets_opt = ""
            if cql_tablets_params == "enabled":
                tablets_opt = f"AND TABLETS = {{'enabled': true }}"
            if cql_tablets_params == "disabled":
                tablets_opt = f"AND TABLETS = {{'enabled': false }}"

            try:
                with expectation:
                    ks = await create_new_test_keyspace(cql, f"WITH replication = {{'class': '{replication_strategy}', 'replication_factor': 1}} {tablets_opt}")
                    res = cql.execute(f"SELECT initial_tablets FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
                    if expect_tablets:
                        assert res.one().initial_tablets == 0
                    else:
                        assert not res
                    await cql.run_async(f"drop keyspace {ks}")
            except (Exception, pytest.fail.Exception) as e:  # pytest.raises signals a missing exception via Failed
                failures.append(f"cql_tablets_params={cql_tablets_params}, replication_strategy={replication_strategy}: {e!r}")
    assert not failures, "\n".join(failures)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_streaming_with_unbuilt_view(manager: ScyllaClusterManager):
    """
    Reproducer for https://github.com/scylladb/scylladb/issues/21564
        1) Create a table with 1 initial tablet and populate it
        2) Create a view on the table but prevent the generator from processing it using error injection
        3) Start migration of the tablet from node 1 to 2
        4) Once migration completes, the view should have the correct number of rows
    """
    logger.info("Starting Node 1")
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'raft_topology=debug',
        '--logger-log-level', 'view_building_coordinator=debug',
        '--logger-log-level', 'view_building_worker=debug',
    ]
    servers = [await manager.server_add(cmdline=cmdline, config=cfg)]
    await manager.disable_tablet_balancing()

    logger.info("Create table, populate it and flush the table to disk")
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1};") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        num_of_rows = 64
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k%3});") for k in range(num_of_rows)])
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")

        logger.info("Starting Node 2")
        servers.append(await manager.server_add(cmdline=cmdline, config=cfg))
        s1_host_id = await manager.get_host_id(servers[1].server_id)

        logger.info("Inject error to make view building worker pause before processing the sstable")
        injection_name = "view_building_worker_pause_build_range_task"
        await manager.api.enable_injection(servers[0].ip_addr, injection_name, one_shot=True)

        logger.info("Create view")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv1 AS \
                SELECT * FROM {ks}.test WHERE pk IS NOT NULL AND c IS NOT NULL \
                PRIMARY KEY (c, pk);")

        logger.info("Wait for view building worker to reach the injection point")
        await manager.api.wait_for_injection_enter(servers[0].ip_addr, injection_name)

        logger.info("Migrate the tablet to node 2")
        tablet_token = 0 # Doesn't matter since there is one tablet
        replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, 0, tablet_token)
        logger.info("Migration done")

        async def check_table():
            result = await cql.run_async(f"SELECT * FROM system.built_views WHERE keyspace_name='{ks}' AND view_name='mv1'")
            if len(result) == 1:
                return True
            else:
                return None
        await wait_for(check_table, time.time() + 30)

        # Verify the table has expected number of rows
        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == num_of_rows
        # Verify that the view has the expected number of rows
        rows = await cql.run_async(f"SELECT c from {ks}.mv1")
        assert len(list(rows)) == num_of_rows

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_streaming_with_staged_sstables(manager: ScyllaClusterManager):
    """
    Reproducer for https://github.com/scylladb/scylladb/issues/19149
        1) Create a table with 1 initial tablet and populate it
        2) Create a view on the table but prevent the generator
        3) Inject error to prevent processing of new sstables in view generator
        4) Create an sstable, move it into upload directory of test table and start upload
        5) Start migration of the tablet from node 1 to 2
        6) Once migration completes, the view should have the correct number of rows
    """
    logger.info("Starting Node 1")
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'raft_topology=debug',
        '--logger-log-level', 'view_building_coordinator=debug',
        '--logger-log-level', 'view_building_worker=debug',
    ]
    servers = [await manager.server_add(cmdline=cmdline, config=cfg)]
    await manager.disable_tablet_balancing()

    logger.info("Create the test table, populate few rows and flush to disk")
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1};") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k%3});") for k in range(64)])
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")

        logger.info("Create view")
        # Pause view building worker at the range processing point
        pause_build_injection = "view_building_worker_pause_build_range_task"
        await manager.api.enable_injection(servers[0].ip_addr, pause_build_injection, one_shot=True)
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv1 AS \
                SELECT * FROM {ks}.test WHERE pk IS NOT NULL AND c IS NOT NULL \
                PRIMARY KEY (c, pk);")
        
        # Wait for view building worker to reach the injection point (deterministic synchronization)
        logger.info("Waiting for view building worker to reach injection point")
        await manager.api.wait_for_injection_enter(servers[0].ip_addr, pause_build_injection)

        logger.info("Generate an sstable and move it to upload directory of test table")
        # create an sstable using a dummy table
        await cql.run_async(f"CREATE TABLE {ks}.dummy (pk int PRIMARY KEY, c int);")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.dummy (pk, c) VALUES ({k}, {k%3});") for k in range(64, 128)])
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "dummy")
        node_workdir = await manager.server_get_workdir(servers[0].server_id)
        dummy_table_dir = glob.glob(os.path.join(node_workdir, "data", ks, "dummy-*"))[0]
        test_table_upload_dir = glob.glob(os.path.join(node_workdir, "data", ks, "test-*", "upload"))[0]
        for src_path in glob.glob(os.path.join(dummy_table_dir, sstable_filename_glob)):
            dst_path = os.path.join(test_table_upload_dir, os.path.basename(src_path))
            os.rename(src_path, dst_path)
        await cql.run_async(f"DROP TABLE {ks}.dummy;")

        logger.info("Starting Node 2")
        servers.append(await manager.server_add(cmdline=cmdline, config=cfg))
        s1_host_id = await manager.get_host_id(servers[1].server_id)

        logger.info("Inject error to prevent view generator from processing staged sstables")
        injection_name = "view_update_generator_consume_staging_sstable"
        await manager.api.enable_injection(servers[0].ip_addr, injection_name, one_shot=True)

        logger.info("Load the sstables from upload directory")
        await manager.api.load_new_sstables(servers[0].ip_addr, ks, "test")

        # The table now has both staged and unstaged sstables.
        # Verify that tablet migration handles them both without causing any base-view inconsistencies.
        logger.info("Migrate the tablet to node 2")
        tablet_token = 0 # Doesn't matter since there is one tablet
        replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, 0, tablet_token)
        logger.info("Migration done")

        async def check_view_is_built():
            result = await cql.run_async(f"SELECT * FROM system.built_views WHERE keyspace_name='{ks}' AND view_name='mv1'")
            if len(result) == 1:
                return True
            else:
                return None
        await wait_for(check_view_is_built, time.time() + 60)

        expected_num_of_rows = 128
        # Verify the table has expected number of rows
        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == expected_num_of_rows
        # Verify that the view has the expected number of rows
        rows = await cql.run_async(f"SELECT c from {ks}.mv1")
        assert len(list(rows)) == expected_num_of_rows

async def test_orphaned_sstables_on_startup(manager: ScyllaClusterManager):
    """
    Reproducer for https://github.com/scylladb/scylladb/issues/18038
        1) Start a node (node1)
        2) Create a table with 1 initial tablet and populate it
        3) Start another node (node2)
        4) Migrate the existing tablet from node1 to node2
        5) Stop node1
        6) Copy the sstables from node2 to node1
        7) Attempting to start node1 should fail as it now has an 'orphaned' sstable
    """
    logger.info("Starting Node 1")
    cfg = {'enable_user_defined_functions': False, 'tablets_mode_for_new_keyspaces': 'enabled'}
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'raft_topology=debug',
    ]
    servers = [await manager.server_add(cmdline=cmdline, config=cfg)]
    await manager.disable_tablet_balancing()

    logger.info("Create the test table, populate few rows and flush to disk")
    cql = manager.get_cql()
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k%3});") for k in range(256)])
    await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")
    node0_workdir = await manager.server_get_workdir(servers[0].server_id)
    node0_table_dir = glob.glob(os.path.join(node0_workdir, "data", ks, "test-*"))[0]

    logger.info("Start Node 2")
    servers.append(await manager.server_add(cmdline=cmdline, config=cfg))
    await manager.disable_tablet_balancing()
    node1_workdir = await manager.server_get_workdir(servers[1].server_id)
    node1_table_dir = glob.glob(os.path.join(node1_workdir, "data", ks, "test-*"))[0]
    s1_host_id = await manager.get_host_id(servers[1].server_id)

    logger.info("Migrate the tablet from node1 to node2")
    tablet_token = 0 # Doesn't matter since there is one tablet
    replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
    await manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, 0, tablet_token)
    logger.info("Migration done")

    logger.info("Stop node1 and copy the sstables from node2")
    await manager.server_stop(servers[0].server_id, convict=False)
    for src_path in glob.glob(os.path.join(node1_table_dir, sstable_filename_glob)):
        dst_path = os.path.join(node0_table_dir, os.path.basename(src_path))
        shutil.copy(src_path, dst_path)

    # try starting the server again
    logger.info("Start node1 with the orphaned sstables and expect it to fail")
    # Error thrown is of format : "Unable to load SSTable {sstable_name} : Storage wasn't found for tablet {tablet_id} of table {ks}.test"
    await manager.server_start(servers[0].server_id, expected_error="Storage wasn't found for tablet", expected_crash=True)

@pytest.mark.parametrize("with_zero_token_node", [False, True])
async def test_remove_failure_with_no_normal_token_owners_in_dc(manager: ScyllaClusterManager, with_zero_token_node: bool):
    """
    Reproducer for #21826
    Verify that a node cannot be removed with tablets when
    there are not enough nodes in a datacenter to satisfy the configured replication factor,
    even when there is a zero-token node in the same datacenter and in another datacenter,
    and when there is another down node in the datacenter, leaving no normal token owners.
    """
    servers: dict[str, list[ServerInfo]] = dict()
    servers['dc1'] = await manager.servers_add(servers_num=2, property_file=[
        {'dc': 'dc1', 'rack': 'rack1_1'},
        {'dc': 'dc1', 'rack': 'rack1_2'}])
    # if testing with no zero-token-node, add an additional node to dc2 to maintain raft quorum
    extra_node = 0 if with_zero_token_node else 1
    servers['dc2'] = await manager.servers_add(servers_num=2 + extra_node, property_file={'dc': 'dc2', 'rack': 'rack2'})
    if with_zero_token_node:
        servers['dc1'].append(await manager.server_add(config={'join_ring': False}, property_file={'dc': 'dc1', 'rack': 'rack1_1'}))
        servers['dc3'] = [await manager.server_add(config={'join_ring': False}, property_file={'dc': 'dc3', 'rack': 'rack3'})]

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = { 'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1 } AND tablets = { 'initial': 1 }") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        node_to_remove = servers['dc1'][0]
        node_to_replace = servers['dc1'][1]
        replaced_host_id = await manager.get_host_id(node_to_replace.server_id)
        initiator_node = servers['dc2'][0]

        # Stop both token owners in dc1 to leave no token owners in the datacenter
        await manager.server_stop_gracefully(node_to_remove.server_id)
        await manager.server_stop_gracefully(node_to_replace.server_id)

        logger.info("Attempting removenode - expected to fail")

        with pytest.raises(Exception, match=r"Removenode failed"):
            await manager.remove_node(initiator_node.server_id, server_id=node_to_remove.server_id, ignore_dead=[replaced_host_id])

        logger.info(f"Replacing {node_to_replace} with a new node")
        replace_cfg = ReplaceConfig(replaced_id=node_to_remove.server_id, reuse_ip_addr = False, use_host_id=True, wait_dead=True,
                                    ignore_dead_nodes=[replaced_host_id])
        await manager.server_add(replace_cfg=replace_cfg, property_file=node_to_remove.property_file())

async def test_excludenode(manager: ScyllaClusterManager):
    """
    Verifies recovery scenario involving marking the node as excluded using excludenode.

    1. Create a cluster with 3 racks, 1 node in rack1, 2 nodes in rack2, and 1 in rack3.
    2. The keyspace is initially replicated to rack1 and rack2.
    3. We down one node in rack2, which should cause unavailability.
    4. We mark the node as excluded using excludenode. This unblocks the next ALTER
    5. We add rack3 to RF of the keyspace. This wouldn't succeed without marking the node as excluded.
    6. We verify that downed node can be removed successfully, while there are still tablets on it. That's
       why we need two nodes in rack2.
    """
    servers = await manager.servers_add(servers_num=3, auto_rack_dc='dc1')
    await manager.server_add(property_file={'dc': 'dc1', 'rack': 'rack2'})

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = { 'class': 'NetworkTopologyStrategy', "
                                          "'dc1': ['rack1', 'rack2']} AND tablets = { 'initial': 8 }") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        live_node = servers[0]
        node_to_remove = servers[1]
        with pytest.raises(Exception, match="Cannot mark host .* as excluded because it's alive"):
            await manager.api.exclude_node(live_node.ip_addr, hosts=[await manager.get_host_id(node_to_remove.server_id)])

        with pytest.raises(Exception, match=".* does not belong to this cluster"):
            await manager.api.exclude_node(live_node.ip_addr, hosts=[str(uuid.uuid4())])

        await manager.server_stop(node_to_remove.server_id, convict=True)
        await manager.others_not_see_server(node_to_remove.ip_addr)
        await manager.api.exclude_node(live_node.ip_addr, hosts=[await manager.get_host_id(node_to_remove.server_id)])

        # Check that tablets can be rebuilt in a new rack with rack2 down.
        await cql.run_async(f"ALTER KEYSPACE {ks} WITH REPLICATION = {{ 'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2', 'rack3']}}")

        # Check that removenode succeeds on the node which is excluded
        await manager.remove_node(live_node.server_id, server_id=node_to_remove.server_id)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_excludenode_shrink_rf(manager: ScyllaClusterManager):
    """
    Verifies that ALTER keyspace removing replicas from a DC succeeds when the only
    node in that DC is down and marked as excluded.

    1. Create a 2-DC cluster: dc1 with 2 nodes, dc2 with 1 node.
    2. Create keyspace replicated to both DCs.
    3. Stop the dc2 node (the only node in dc2).
    4. Mark the dc2 node as excluded.
    5. ALTER keyspace to remove dc2 from replication.
    6. Verify the ALTER succeeds without timing out.
    """
    config = {"tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ['--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']
    dc1_servers = await manager.servers_add(servers_num=2, config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1'})
    dc2_server = await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2'})

    # Force incomplete load_stats for the down node on every potential topology
    # coordinator, so the shrink plan deterministically hits the excluded-node
    # path instead of relying on stale cached stats.
    await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, "force_down_node_load_stats_invalid", one_shot=False) for s in dc1_servers))

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = { 'class': 'NetworkTopologyStrategy', "
                                          "'dc1': 1, 'dc2': 1} AND tablets = { 'initial': 4 }") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        # Stop the only node in dc2
        await manager.server_stop(dc2_server.server_id, convict=True)
        await manager.others_not_see_server(dc2_server.ip_addr)

        # Mark the dc2 node as excluded
        live_node = dc1_servers[0]
        await manager.api.exclude_node(live_node.ip_addr, hosts=[await manager.get_host_id(dc2_server.server_id)])

        # ALTER keyspace to remove dc2 from replication.
        # This should succeed without timing out, even though the excluded node
        # has tablet replicas that need to be shrunk away.
        await asyncio.wait_for(cql.run_async(f"ALTER KEYSPACE {ks} WITH REPLICATION = {{ 'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 0}}"), timeout=120)

        await asyncio.gather(*(read_barrier(manager.api, s.ip_addr) for s in dc1_servers))

        # Verify dc2 is no longer in the replication settings
        repl = get_replication(cql, ks)
        assert 'dc2' not in repl or get_replica_count(repl.get('dc2', '0')) == 0

@pytest.mark.parametrize("with_zero_token_node", [False, True])
async def test_remove_failure_then_replace(manager: ScyllaClusterManager, with_zero_token_node: bool):
    """
    Verify that a node cannot be removed with tablets when
    there are not enough nodes in a datacenter to satisfy the configured replication factor,
    even when there is a zero-token node in the same datacenter and in another datacenter.
    And then verify that that node can be replaced successfully.
    """
    servers: dict[str, list[ServerInfo]] = dict()
    servers['dc1'] = await manager.servers_add(servers_num=2, property_file=[
        {'dc': 'dc1', 'rack': 'rack1_1'},
        {'dc': 'dc1', 'rack': 'rack1_2'}])
    servers['dc2'] = await manager.servers_add(servers_num=2, property_file={'dc': 'dc2', 'rack': 'rack2'})
    if with_zero_token_node:
        servers['dc1'].append(await manager.server_add(config={'join_ring': False}, property_file={'dc': 'dc1', 'rack': 'rack1_1'}))
        servers['dc3'] = [await manager.server_add(config={'join_ring': False}, property_file={'dc': 'dc3', 'rack': 'rack3'})]

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = { 'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1 } AND tablets = { 'initial': 1 }") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        node_to_remove = servers['dc1'][0]
        initiator_node = servers['dc2'][0]

        await manager.server_stop_gracefully(node_to_remove.server_id)

        logger.info("Attempting removenode - expected to fail")
        await manager.remove_node(initiator_node.server_id, server_id=node_to_remove.server_id,
                                expected_error="Removenode failed")

        logger.info(f"Replacing {node_to_remove} with a new node")
        replace_cfg = ReplaceConfig(replaced_id=node_to_remove.server_id, reuse_ip_addr = False, use_host_id=True, wait_dead=True)
        await manager.server_add(replace_cfg=replace_cfg, property_file=node_to_remove.property_file())

@pytest.mark.tier2
@pytest.mark.parametrize("with_zero_token_node", [False, True])
async def test_replace_with_no_normal_token_owners_in_dc(manager: ScyllaClusterManager, with_zero_token_node: bool):
    """
    Verify that nodes can be successfully replaced with tablets when
    even when there are not enough nodes in a datacenter to satisfy the configured replication factor,
    with and without zero-token nodes in the same datacenter and in another datacenter,
    and when there is another down node in the datacenter, leaving no normal token owners,
    but other datacenters can be used to rebuild the data.
    """
    servers: dict[str, list[ServerInfo]] = dict()
    servers['dc1'] = await manager.servers_add(servers_num=2, property_file=[
        {'dc': 'dc1', 'rack': 'rack1_1'},
        {'dc': 'dc1', 'rack': 'rack1_2'}])
    # if testing with no zero-token-node, add an additional node to dc2 to maintain raft quorum
    extra_node = 0 if with_zero_token_node else 1
    servers['dc2'] = await manager.servers_add(servers_num=2 + extra_node, property_file={'dc': 'dc2', 'rack': 'rack2'})
    if with_zero_token_node:
        servers['dc1'].append(await manager.server_add(config={'join_ring': False}, property_file={'dc': 'dc1', 'rack': 'rack1_1'}))
        servers['dc3'] = [await manager.server_add(config={'join_ring': False}, property_file={'dc': 'dc3', 'rack': 'rack3'})]

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = { 'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1 } AND tablets = { 'initial': 1 }") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        stmt.consistency_level = ConsistencyLevel.ALL
        keys = range(256)
        await asyncio.gather(*[cql.run_async(stmt, [k, k]) for k in keys])

        nodes_to_replace = servers['dc1'][0:2]
        replaced_host_id = await manager.get_host_id(nodes_to_replace[1].server_id)

        # Stop both token owners in dc1 to leave no token owners in the datacenter
        for node in nodes_to_replace:
            await manager.server_stop_gracefully(node.server_id)

        logger.info(f"Replacing {nodes_to_replace[0]} with a new node")
        replace_cfg = ReplaceConfig(replaced_id=nodes_to_replace[0].server_id, reuse_ip_addr = False, use_host_id=True, wait_dead=True,
                                    ignore_dead_nodes=[replaced_host_id])
        await manager.server_add(replace_cfg=replace_cfg, property_file=nodes_to_replace[0].property_file())

        logger.info(f"Replacing {nodes_to_replace[1]} with a new node")
        replace_cfg = ReplaceConfig(replaced_id=nodes_to_replace[1].server_id, reuse_ip_addr = False, use_host_id=True, wait_dead=True)
        await manager.server_add(replace_cfg=replace_cfg, property_file=nodes_to_replace[1].property_file())

        logger.info("Verifying data")
        for node in servers['dc2']:
            await manager.server_stop_gracefully(node.server_id)
        query = SimpleStatement(f"SELECT * FROM {ks}.test;", consistency_level=ConsistencyLevel.ONE)
        rows = await cql.run_async(query)
        assert len(rows) == len(keys)
        for r in rows:
            assert r.c == r.pk

        # For dropping the keyspace
        await asyncio.gather(*[manager.server_start(node.server_id) for node in servers['dc2']])

async def test_replace_after_losing_all_tablet_replicas(manager: ScyllaClusterManager):
    """
    Verify what happens when a node is replaced after all replicas of some
    tablet were lost.

    1. Start a 6-node cluster in one datacenter, with 3 racks, 2 nodes each,
       and create a tablets keyspace with RF=3, so that every tablet has
       exactly one replica in each rack. Populate it with data.
    2. Pick one tablet and kill its replicas in all racks but the last one,
       marking those nodes as excluded.
    3. Kill the replica of that tablet in the last rack and replace it. The
       replacing node has no live source to rebuild the tablet from, since all
       of its replicas are gone.
    4. Replace the excluded nodes as well, bringing the cluster back to its
       original size.

    The replaces are expected to complete. The tablets which lost all of their
    replicas get an empty replica in the replaced node's rack instead of the
    replaced one and only their data is lost - all other tablets keep their
    data - and the emptied tablets can be written to again.
    """
    racks = ['rack1', 'rack2', 'rack3']
    # The replaced node is taken from the last rack, the replicas in the other
    # racks are killed and excluded before it.
    replaced_rack = racks[-1]
    logger.info(f"Bootstrapping cluster with 2 nodes in each of {len(racks)} racks")
    # Add the nodes rack by rack rather than all at once, to keep the number of
    # concurrently starting nodes low. Starting many nodes at the same time makes
    # the test prone to scylladb/seastar#3583, a node startup race which is hit
    # when the machine is under memory pressure.
    servers = []
    for rack in racks:
        servers += await manager.servers_add(servers_num=2, property_file={'dc': 'dc1', 'rack': rack})
    host_ids = {s.server_id: await manager.get_host_id(s.server_id) for s in servers}
    server_by_host_id = {host_ids[s.server_id]: s for s in servers}

    cql = manager.get_cql()
    async with new_test_keyspace(manager, f"WITH replication = {{ 'class': 'NetworkTopologyStrategy', 'dc1': {len(racks)} }} "
                                          "AND tablets = { 'enabled': true }") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) "
                            "WITH tablets = { 'min_tablet_count': 8 };")

        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        stmt.consistency_level = ConsistencyLevel.ALL
        keys = range(256)
        await asyncio.gather(*[cql.run_async(stmt, [k, k]) for k in keys])

        # Freeze tablet placement, so that the replica set we pick below
        # remains valid while we take the nodes down.
        await manager.disable_tablet_balancing()

        # Group0 keeps 5 voters out of the 6 nodes. Pick the victim tablet among
        # those which have a replica on the node which is not a voter, so that one
        # of the nodes taken down below is not a voter and group0 keeps its quorum
        # regardless of when the voter set is refreshed.
        group0_config = await get_current_group0_config(manager, servers[0])
        non_voters = [member for member, voter in group0_config if not voter]
        assert len(non_voters) == 1, f"Expected a single group0 non-voter, got {group0_config}"

        # Pick a tablet and its replicas. With RF equal to the number of racks
        # each tablet has exactly one replica per rack.
        tablets = sorted(await get_all_tablet_replicas(manager, servers[0], ks, 'test'))
        assert len(tablets) >= 8
        victim_tablet = next((t for t in tablets if non_voters[0] in [host_id for host_id, _ in t.replicas]), None)
        assert victim_tablet, f"No tablet of {ks}.test has a replica on the group0 non-voter {non_voters[0]}"
        replicas = [server_by_host_id[host_id] for host_id, _ in victim_tablet.replicas]
        assert sorted(s.rack for s in replicas) == racks, f"Unexpected replica set {replicas} for tablet {victim_tablet}"

        nodes_to_exclude = [s for s in replicas if s.rack != replaced_rack]
        node_to_replace = next(s for s in replicas if s.rack == replaced_rack)
        live_servers = [s for s in servers if s not in replicas]

        # The victim tablet is not necessarily the only one which is about to lose
        # all of its replicas - another tablet may happen to have the same replica
        # set. Collect the keys of all such tablets, they are the ones expected to
        # be lost.
        doomed_host_ids = {host_ids[s.server_id] for s in replicas}
        doomed_tokens = [t.last_token for t in tablets
                         if all(host_id in doomed_host_ids for host_id, _ in t.replicas)]
        assert victim_tablet.last_token in doomed_tokens

        # Tablets are sorted by last_token and their ranges are contiguous, so the
        # first tablet whose last_token is not below the token is the owning one.
        def owning_tablet(token: int) -> int:
            return next(t.last_token for t in tablets if token <= t.last_token)

        rows = await cql.run_async(f"SELECT pk, token(pk) AS t FROM {ks}.test")
        doomed_keys = {r.pk for r in rows if owning_tablet(r.t) in doomed_tokens}
        assert doomed_keys, f"No key of {ks}.test belongs to tablet {victim_tablet}"
        logger.info(f"Tablets {doomed_tokens} own {len(doomed_keys)} of {len(keys)} keys")

        for node in nodes_to_exclude:
            logger.info(f"Killing and excluding {node}")
            await manager.server_stop(node.server_id, convict=True)
            await manager.others_not_see_server(node.ip_addr)
            await manager.api.exclude_node(live_servers[0].ip_addr, hosts=[host_ids[node.server_id]])
            # Verify that group0 still has a quorum.
            await read_barrier(manager.api, live_servers[0].ip_addr)

        logger.info(f"Killing {node_to_replace}, the last replica of tablet {victim_tablet}")
        await manager.server_stop(node_to_replace.server_id, convict=True)
        await manager.others_not_see_server(node_to_replace.ip_addr)

        # The victim tablet must still have all of its replicas on the down nodes,
        # otherwise the scenario under test isn't exercised.
        tablet_now = next(t for t in await get_all_tablet_replicas(manager, live_servers[0], ks, 'test')
                          if t.last_token == victim_tablet.last_token)
        assert sorted(tablet_now.replicas) == sorted(victim_tablet.replicas), \
                f"Tablet {victim_tablet} was migrated to {tablet_now.replicas}"

        # Let the load balancer run again, so that the replace has to make progress
        # while regular tablet balancing is going on, like in a real cluster. Note
        # that the excluded nodes keep their replicas - those are only moved away by
        # removenode - so the tablets which lost all of their replicas still have no
        # live source to rebuild from.
        await manager.enable_tablet_balancing()

        logger.info(f"Replacing {node_to_replace} with a new node")
        replace_cfg = ReplaceConfig(replaced_id=node_to_replace.server_id, reuse_ip_addr=False, use_host_id=True,
                                    wait_dead=True)
        new_server = await manager.server_add(replace_cfg=replace_cfg, property_file=node_to_replace.property_file())

        # The replicas of the replaced node were rebuilt on the nodes which are
        # still up in its rack - either on the replacing node or on the other
        # node in that rack. The rebuild of the victim tablet had no live source,
        # so it completed without transferring any data.
        new_host_id = await manager.get_host_id(new_server.server_id)
        live_host_ids = {new_host_id} | {host_ids[s.server_id] for s in live_servers if s.rack == replaced_rack}
        tablet_now = next(t for t in await get_all_tablet_replicas(manager, live_servers[0], ks, 'test')
                          if t.last_token == victim_tablet.last_token)
        assert len([host_id for host_id, _ in tablet_now.replicas if host_id in live_host_ids]) == 1, \
                f"Tablet {victim_tablet} has no live replica in {replaced_rack}: {tablet_now.replicas}"

        # The tablets which lost all of their replicas lost their data, while the
        # tablets which still had a live replica are intact.
        query = SimpleStatement(f"SELECT pk FROM {ks}.test;", consistency_level=ConsistencyLevel.ONE)
        surviving_keys = {r.pk for r in await cql.run_async(query)}
        assert surviving_keys == set(keys) - doomed_keys

        # Replace the excluded nodes too, bringing the cluster back to its
        # original size.
        for node in nodes_to_exclude:
            logger.info(f"Replacing excluded {node} with a new node")
            replace_cfg = ReplaceConfig(replaced_id=node.server_id, reuse_ip_addr=False, use_host_id=True,
                                        wait_dead=True)
            await manager.server_add(replace_cfg=replace_cfg, property_file=node.property_file())

        servers = await manager.running_servers()
        assert len(servers) == 2 * len(racks)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        # With the whole cluster up again, the data of the tablets which kept a live
        # replica is readable at CL=ALL, while the data of the tablets which lost all
        # of their replicas is gone for good.
        query = SimpleStatement(f"SELECT pk FROM {ks}.test;", consistency_level=ConsistencyLevel.ALL)
        surviving_keys = {r.pk for r in await cql.run_async(query)}
        assert surviving_keys == set(keys) - doomed_keys

        # The tablets which lost their data are otherwise functional - the lost keys
        # can be written again.
        await asyncio.gather(*[cql.run_async(stmt, [k, k]) for k in doomed_keys])
        assert {r.pk for r in await cql.run_async(query)} == set(keys)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_keyspace_while_split(manager: ScyllaClusterManager):

    # Reproducer for: https://github.com/scylladb/scylladb/issues/22431
    # This tests if the split ready compaction groups are correctly created
    # on a shard with several storage groups for the same table

    logger.info("Bootstrapping cluster")
    cmdline = [ '--target-tablet-size-in-bytes', '8192',
                '--smp', '2' ]
    config = { 'tablet_load_stats_refresh_interval_in_seconds': 1 }
    servers = [await manager.server_add(config=config, cmdline=cmdline)]

    s0_log = await manager.server_open_log(servers[0].server_id)

    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 60)

    await manager.disable_tablet_balancing()

    # create a table so that it has at least 2 tablets (and storage groups) per shard
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 4};")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

    await manager.api.disable_autocompaction(servers[0].ip_addr, ks)

    keys = range(2048)
    await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});') for k in keys])
    await manager.api.flush_keyspace(servers[0].ip_addr, ks)

    await manager.api.enable_injection(servers[0].ip_addr, 'truncate_compaction_disabled_wait', one_shot=False)
    await manager.api.enable_injection(servers[0].ip_addr, 'split_storage_groups_wait', one_shot=False)

    # enable the load balancer which should emmit a tablet split
    await manager.enable_tablet_balancing()

    # wait for compaction groups to be created and split to begin
    await s0_log.wait_for('split_storage_groups_wait: wait')

    # start a DROP and wait for it to disable compaction
    drop_ks_task = cql.run_async(f'DROP KEYSPACE {ks};')
    await s0_log.wait_for('truncate_compaction_disabled_wait: waiting for message')

    # release split
    await manager.api.message_injection(servers[0].ip_addr, "split_storage_groups_wait")

    # release drop and wait for it to complete
    await manager.api.message_injection(servers[0].ip_addr, "truncate_compaction_disabled_wait")
    await drop_ks_task

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_with_tablet_migration_cleanup(manager: ScyllaClusterManager):

    # Reproducer for https://github.com/scylladb/scylladb/issues/25706

    logger.info('Bootstrapping cluster')
    cfg = { 'enable_tablets': True }
    cmdline = ['--smp', '2' ]
    server = await manager.server_add(cmdline=cmdline, config=cfg)

    cql = manager.get_cql()

    # We don't want the load balancer to migrate tablets during the test
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        # Create the table, insert data and flush
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': 1}};")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in range(100)])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # Get the current location of the tablet
        token = 0
        replica = await get_tablet_replica(manager, server, ks, "test", token)

        await manager.api.enable_injection(server.ip_addr, "wait_before_stop_compaction_groups", one_shot=True)
        await manager.api.enable_injection(server.ip_addr, "truncate_compaction_disabled_wait", one_shot=True)

        slog = await manager.server_open_log(server.server_id)
        smark = await slog.mark()

        # Start migrating the tablet
        dst_shard = 1 if replica[0] == 0 else 1
        migration_task = asyncio.create_task(
            manager.api.move_tablet(server.ip_addr, ks, "test", replica[0], replica[1], replica[0], dst_shard, token))

        # Wait until the leaving replica is about to be cleaned up.
        # storage_group's gate has been closed, but the compaction groups have not yet been stopped and disabled
        await slog.wait_for("wait_before_stop_compaction_groups: waiting for message", from_mark=smark)

        # Start dropping the table
        drop_future = cql.run_async(f"DROP TABLE {ks}.test;")

        # Wait for truncate to complete disabling compaction
        await slog.wait_for("truncate_compaction_disabled_wait: waiting for message", from_mark=smark)

        # Release the migration's tablet cleanup
        await manager.api.message_injection(server.ip_addr, "wait_before_stop_compaction_groups")

        # Release drop/truncate
        await manager.api.message_injection(server.ip_addr, "truncate_compaction_disabled_wait")
        await drop_future


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_two_tablets_concurrent_repair_and_migration(manager: ScyllaClusterManager):
    injection = "repair_shard_repair_task_impl_do_repair_ranges"
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair(manager)
    await manager.disable_tablet_balancing()

    all_replicas = await get_all_tablet_replicas(manager, servers[0], ks, "test")
    all_replicas.sort(key=lambda x: x.last_token)
    assert len(all_replicas) >= 3
    repair_replicas = all_replicas[1]
    migration_replicas = all_replicas[0]

    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]

    async def repair_task():
        [await manager.api.enable_injection(s.ip_addr, injection, one_shot=True) for s in servers]
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", repair_replicas.last_token)

    async def migration_task():
        await wait_for_first_completed([log.wait_for('Started to repair', from_mark=mark) for log, mark in zip(logs, marks)])
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", migration_replicas.replicas[0][0], migration_replicas.replicas[0][1], migration_replicas.replicas[0][0], 0 if migration_replicas.replicas[0][1] != 0 else 1, migration_replicas.last_token)
        [await manager.api.message_injection(s.ip_addr, injection) for s in servers]
        [await manager.api.disable_injection(s.ip_addr, injection) for s in servers]

    await asyncio.gather(repair_task(), migration_task())

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_split_finalization_with_migrations(manager: ScyllaClusterManager):
    """
    Reproducer for https://github.com/scylladb/scylladb/issues/21762
        1) Start a cluster with two nodes with error injected to prevent resize finalisatio
        2) Create and populate `test` table
        3) Trigger a split in the table by increasing `min_tablet_count`
        4) Wait for the table `test` to reach split finalization stage
        5) Create and populate another table `blocker`
        6) Stop balancer migrations and move all tablets of `test` and `blocker` table from node 2 to node 1
        7) Let the balancer schedule migrations and disable error injection to allow migration and finalisation to proceed.
        8) Expect finalization in `test` to be preferred over migrations in both tables
    """
    logger.info("Starting Cluster")
    cfg = {
        'enable_user_defined_functions': False, 'enable_tablets': True,
        'error_injections_at_startup': [
            # intially disable transitioning into tablet_resize_finalization topology state
            'tablet_split_finalization_postpone',
            ],
        'tablet_load_stats_refresh_interval_in_seconds': 1
        }
    cmdline = [
        '--logger-log-level', 'raft_topology=debug',
        '--logger-log-level', 'load_balancer=debug',
    ]
    servers = await manager.servers_add(2, cmdline=cmdline, config=cfg)

    logger.info("Create and populate test table")
    cql = manager.get_cql()
    await cql.run_async("CREATE KEYSPACE test WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 4};")
    await cql.run_async("CREATE TABLE test.test (pk int PRIMARY KEY, c int);")
    await manager.api.disable_autocompaction(servers[0].ip_addr, "test")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO test.test (pk, c) VALUES ({k}, {k%3});") for k in range(64)])
    await manager.api.keyspace_flush(servers[0].ip_addr, "test", "test")
    test_table_id = (await cql.run_async("SELECT id FROM system_schema.tables WHERE keyspace_name = 'test' AND table_name = 'test'"))[0].id

    logger.info("Trigger split in table")
    await cql.run_async("ALTER TABLE test.test WITH tablets = {'min_tablet_count': 8};")

    # Wait for splits to finalise; they don't execute yet as they are prevented by the error injection
    logger.info("Wait for tablets to split")
    log = await manager.server_open_log(servers[0].server_id)
    await log.wait_for(f"Finalizing resize decision for table {test_table_id} as all replicas agree on sequence number 1")

    logger.info("Create and populate `blocker` table")
    await cql.run_async("CREATE TABLE test.blocker (pk int PRIMARY KEY, c int);")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO test.blocker (pk, c) VALUES ({k}, {k%3});") for k in range(128)])
    await manager.api.keyspace_flush(servers[0].ip_addr, "test", "blocker")
    blocker_table_id = (await cql.run_async("SELECT id FROM system_schema.tables WHERE keyspace_name = 'test' AND table_name = 'blocker'"))[0].id

    s0_host_id = await manager.get_host_id(servers[0].server_id)
    # Keeps the load balancer from undoing the moves below, while the split stays pending.
    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, "tablet_migration_bypass", one_shot=False) for s in servers])
    for cf in ["test", "blocker"]:
        logger.info(f"Move all tablets of test.{cf} from Node 2 to Node 1")
        s1_replicas = await get_all_tablet_replicas(manager, servers[1], "test", cf)
        migration_tasks = [
            manager.api.move_tablet(servers[0].ip_addr, "test", cf,
                                    tablet.replicas[0][0], tablet.replicas[0][1],
                                    s0_host_id, 0, tablet.last_token)
            for tablet in s1_replicas
        ]
        await asyncio.gather(*migration_tasks)

    logger.info("Let the balancer schedule migrations; it should be blocked by pending split finalization")
    mark = await log.mark()
    await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, "tablet_migration_bypass") for s in servers])

    logger.info("Unblock resize finalisation and verify that the finalisation is preferred over migrations")
    await manager.api.disable_injection(servers[0].ip_addr, "tablet_split_finalization_postpone")
    split_finalization_mark, _ = await log.wait_for("Finished tablet resize finalization", from_mark=mark)
    for table_id in [test_table_id, blocker_table_id]:
        migration_mark, _ = await log.wait_for(f"Will set tablet {table_id}:\\d+ stage to write_both_read_old", from_mark=mark)
        assert split_finalization_mark < migration_mark, f"Tablet migration of {table_id} was scheduled before resize finalization"

    # ensure all migrations complete
    logger.info("Waiting for migrations to complete")
    await log.wait_for("Tablet load balancer did not make any plan", from_mark=migration_mark)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_two_tablets_concurrent_repair_and_migration_repair_writer_level(manager: ScyllaClusterManager):
    injection = "repair_writer_impl_create_writer_wait"
    cmdline = [
        '--logger-log-level', 'repair=debug',
        '--hinted-handoff-enabled', '0',
    ]
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair(manager, cmdline=cmdline)

    await cql.run_async(f"CREATE TABLE {ks}.test2 (pk int PRIMARY KEY, c int) WITH tombstone_gc = {{'mode':'repair'}};")

    await manager.disable_tablet_balancing()

    async def insert_with_down(down_server):
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k + 1});") for k in range(10)])
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test2 (pk, c) VALUES ({k}, {k + 1});") for k in range(10)])

    cql = await safe_rolling_restart(manager, [servers[0]], with_down=insert_with_down)

    await wait_for_cql_and_get_hosts(manager.get_cql(), servers, time.time() + 30)

    all_replicas = await get_all_tablet_replicas(manager, servers[1], ks, "test")
    migration_replicas = all_replicas[0]

    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]

    async def repair_task():
        [await manager.api.enable_injection(s.ip_addr, injection, one_shot=True) for s in servers]
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test2", token="all")

    async def migration_task():
        await wait_for_first_completed([log.wait_for(f'repair_writer: keyspace={ks}', from_mark=mark) for log, mark in zip(logs, marks)])
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", migration_replicas.replicas[0][0], migration_replicas.replicas[0][1], migration_replicas.replicas[0][0], 0 if migration_replicas.replicas[0][1] != 0 else 1, migration_replicas.last_token)
        [await manager.api.message_injection(s.ip_addr, injection) for s in servers]
        [await manager.api.disable_injection(s.ip_addr, injection) for s in servers]

    await asyncio.gather(repair_task(), migration_task())

async def check_tablet_rebuild_with_repair(manager: ScyllaClusterManager, fail: bool):
    logger.info("Bootstrapping cluster")
    cfg = {'enable_user_defined_functions': False, 'enable_tablets': True}
    if fail:
        cfg['error_injections_at_startup'] = ['rebuild_repair_stage_fail']
    host_ids = []
    servers = []

    async def make_server(rack: str):
        s = await manager.server_add(config=cfg, property_file={"dc": "dc1", "rack": rack})
        servers.append(s)
        host_ids.append(await manager.get_host_id(s.server_id))

    await make_server("r1")
    await make_server("r1")
    await make_server("r2")

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        keys = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'test')
        logger.info(f"Tablet is on [{replicas}]")
        assert len(replicas) == 1 and len(replicas[0].replicas) == 2
        replicas = [ r[0] for r in replicas[0].replicas ]
        for h in host_ids:
            if h not in replicas:
                new_replica = (h, 0)
                break
        else:
            assert False, "Cannot find node without replica"

        logs = []
        for s in servers:
            logs.append(await manager.server_open_log(s.server_id))

        logger.info(f"Adding replica to tablet, host {new_replica[0]}")
        # Adding a third replica breaks the replication constraints of an RF-rack-valid
        # keyspace, hence force=True.
        await manager.api.add_tablet_replica(servers[0].ip_addr, ks, "test", new_replica[0], new_replica[1], 0, force=True)

        assert sum([len(await log.grep(rf'.*Will set tablet .* stage to rebuild_repair.*')) for log in logs]) == 1

        replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'test')
        logger.info(f"Tablet is now on [{replicas}]")
        assert len(replicas) == 1
        replicas = [ r[0] for r in replicas[0].replicas ]

        assert len(replicas) == 2 if fail else len(replicas) == 3

        for h, s in zip(host_ids, servers):
            host = await wait_for_cql_and_get_hosts(cql, [s], time.time() + 30)
            if h != host_ids[0]:
                await read_barrier(manager.api, host[0].address)  # host-0 did the barrier in get_all_tablet_replicas above
            res = await cql.run_async(f"SELECT COUNT(*) FROM MUTATION_FRAGMENTS({ks}.test)", host=host[0])
            logger.info(f"Host {h} reports {res} as mutation fragments count")
            if h in replicas:
                assert res[0].count != 0
            else:
                assert res[0].count == 0

async def test_tablet_rebuild(manager: ScyllaClusterManager):
    await check_tablet_rebuild_with_repair(manager, False)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_rebuild_failure(manager: ScyllaClusterManager):
    await check_tablet_rebuild_with_repair(manager, True)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_with_invalid_session_id(manager: ScyllaClusterManager):
    injection = "handle_tablet_migration_repair_random_session"
    token = -1
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair(manager)

    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]

    [await manager.api.enable_injection(s.ip_addr, injection, one_shot=True) for s in servers]
    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token)

    matches = [await log.grep(r"std::runtime_error: Session not found", from_mark=mark) for log, mark in zip(logs, marks)]
    assert sum(len(x) for x in matches) > 0

async def test_moving_replica_to_replica(manager: ScyllaClusterManager):
    """
    Verify that trying to move a tablet replica to a node that is already
    a replica is prevented with an appropriate error message.
    """

    ks = "ks"
    table = "my_table"

    # For convenience when moving tablets.
    cmdline = ["--smp=1"]
    s1, s2 = await manager.servers_add(2, cmdline=cmdline, auto_rack_dc="dc1")
    await manager.disable_tablet_balancing()

    host_id1 = await manager.get_host_id(s1.server_id)
    host_id2 = await manager.get_host_id(s2.server_id)

    cql, _ = await manager.get_ready_cql([s1, s2])

    await cql.run_async(f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 2}} "
                        f"AND tablets = {{'enabled': true, 'initial': 1}}")
    await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int, ck int, v int, PRIMARY KEY (pk, ck))")
    await cql.run_async(f"INSERT INTO {ks}.{table} (pk, ck, v) VALUES (1, 1, 1)")

    # Doesn't matter. There's only one tablet.
    tablet_token = 0

    with pytest.raises(Exception, match=rf"Tablet .* has replica on {host_id2}"):
        await manager.api.move_tablet(
            node_ip=s1.ip_addr,
            ks=ks,
            table=table,
            src_host=host_id1,
            src_shard=0,
            dst_host=host_id2,
            dst_shard=0,
            token=tablet_token)

async def test_moving_replica_within_single_rack(manager: ScyllaClusterManager):
    """
    Verify that it's possible to move a tablet from a replica node to a node
    that's not a replica.
    """

    ks = "ks"
    table = "my_table"

    # For convenience when moving tablets.
    cmdline = ["--smp=1"]
    s1, s2 = await manager.servers_add(2, cmdline=cmdline, property_file={"dc": "dc1", "rack": "r1"})
    await manager.disable_tablet_balancing()

    host_id1 = await manager.get_host_id(s1.server_id)
    host_id2 = await manager.get_host_id(s2.server_id)

    cql, _ = await manager.get_ready_cql([s1, s2])

    await cql.run_async(f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 1}} "
                        f"AND tablets = {{'enabled': true, 'initial': 1}}")
    await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int, ck int, v int, PRIMARY KEY (pk, ck))")
    await cql.run_async(f"INSERT INTO {ks}.{table} (pk, ck, v) VALUES (1, 1, 1)")

    # Doesn't matter. There's only one tablet.
    tablet_token = 0
    host_id, _ = await get_tablet_replica(manager, s1, ks, table, tablet_token)

    if host_id != host_id1:
        s1, s2 = s2, s1
        host_id1, host_id2 = host_id2, host_id1

    await manager.api.move_tablet(
        node_ip=s1.ip_addr,
        ks=ks,
        table=table,
        src_host=host_id1,
        src_shard=0,
        dst_host=host_id2,
        dst_shard=0,
        token=tablet_token)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_disabling_balancing_preempts_balancer(manager: ScyllaClusterManager):
    servers = await manager.servers_add(2, auto_rack_dc="dc1")
    coord_srv = servers[0]
    await manager.api.enable_injection(coord_srv.ip_addr, "tablet_allocator_shuffle", one_shot=False)
    await manager.api.enable_injection(coord_srv.ip_addr, "tablet_keep_repairing", one_shot=False)

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy'}}") as ks:
        cql = manager.get_cql()
        log = await manager.server_open_log(coord_srv.server_id)
        mark = await log.mark()

        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        await log.wait_for('Initiating tablet', from_mark=mark)

        # Should preempt balancing
        await manager.disable_tablet_balancing()


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_table_creation_wakes_up_balancer(manager: ScyllaClusterManager):
    """
    Reproduces both https://github.com/scylladb/scylladb/issues/25163 and https://github.com/scylladb/scylladb/issues/27958

    Scenario:
    1. Start a cluster
    2. Block the topology coordinator right before it goes to sleep
    3. Create a table, which should wake up the coordinator
    4. Verify that the coordinator didn't go to sleep
    """
    server = await manager.server_add()
    log = await manager.server_open_log(server.server_id)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 8}") as ks:
        # Block coordinator right before going to sleep
        # We use node bootstrap as an operation which is going to be trapped on exit, but it's arbitrary.
        mark = await log.mark()
        await manager.api.enable_injection(server.ip_addr, 'wait-before-topology-coordinator-goes-to-sleep', one_shot=True)
        await manager.server_add()
        await log.wait_for('wait-before-topology-coordinator-goes-to-sleep: wait', from_mark=mark)

        # Create a table, which should prevent the coordinator from sleeping
        await manager.api.enable_injection(server.ip_addr, 'wait-after-topology-coordinator-gets-event', one_shot=True)
        mark = await log.mark()
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        # Verify it didn't go to sleep. If it did, the wait for wakeup would be 30s on average,
        # up to stats refresh period, which is 60s. So use a small timeout.
        await manager.api.message_injection(server.ip_addr, 'wait-before-topology-coordinator-goes-to-sleep')
        await log.wait_for('wait-after-topology-coordinator-gets-event: wait', from_mark=mark, timeout=5)

async def test_multi_rf_increase_auto_abort_excluded_node(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> None:
    """Test that an RF change is automatically aborted when a required rack has no available nodes.

    Setup:
    - dc1 has 1 node in rack1 (holds the initial replica)
    - dc2 has 2 racks: rack1 (1 node) and rack2 (1 node)

    Steps:
    1. Create a keyspace with replication in dc1 only.
    2. Stop the node in dc2/rack1 and mark it as excluded.
    3. ALTER KEYSPACE to add replicas in dc2: ['rack1', 'rack2'].
       This requires extending to dc2/rack1 which has no available node.
    4. Verify that the RF change is rolled back automatically by the load balancer.
    """
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": "false", "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ["--enforce-rack-list", "true", "--smp", "2", '--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']

    dc1_server = await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1'})
    dc2_rack1_server = await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack1'})
    dc2_rack2_server = await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2'})

    servers = [dc1_server, dc2_rack1_server, dc2_rack2_server]
    dc1_host_id = await manager.get_host_id(dc1_server.server_id)

    cql = manager.get_cql()
    dc1_host = (await wait_for_cql_and_get_hosts(cql, [dc1_server], time.time() + 30))[0]

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1']} AND tablets = {'initial': 4}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int);")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.t (pk, v) VALUES ({k}, {k});", host=dc1_host) for k in range(10)])

        # Verify initial state: all replicas in dc1
        replicas = await get_all_tablet_replicas(manager, dc1_server, ks, "t")
        assert len(replicas) > 0
        for t in replicas:
            assert len(t.replicas) == 1
            assert t.replicas[0][0] == dc1_host_id

        # Stop dc2/rack1 node and mark it as excluded
        await manager.server_stop(dc2_rack1_server.server_id, convict=True)
        await manager.others_not_see_server(dc2_rack1_server.ip_addr)
        await manager.api.exclude_node(dc1_server.ip_addr, hosts=[await manager.get_host_id(dc2_rack1_server.server_id)])

        # ALTER KEYSPACE to add replicas in dc2 (rack1 and rack2).
        # dc2/rack1 has no available node, so the RF change should be auto-aborted.
        failed = False
        try:
            await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1'], 'dc2': ['rack1', 'rack2']}};")
        except Exception:
            failed = True
        assert failed

        # Verify the replication was rolled back: next_replication should be cleared
        await check_system_schema_keyspaces(manager, ks, {'dc1': ['rack1']}, None)

        # Verify tablet replicas are unchanged — still only in dc1
        replicas = await get_all_tablet_replicas(manager, dc1_server, ks, "t")
        assert len(replicas) > 0
        for t in replicas:
            assert len(t.replicas) == 1
            assert t.replicas[0][0] == dc1_host_id

async def test_rf_extend_abort_with_down_node(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> None:
    """Test that an RF extend is aborted when a required rack has a down (not excluded) node.

    Setup:
    - dc1 has 1 node in rack1
    - dc2 has 2 racks: rack1 (1 node) and rack2 (1 node)

    Steps:
    1. Create a keyspace with replication in dc1 only.
    2. Stop the node in dc2/rack1 (do NOT exclude it).
    3. ALTER KEYSPACE to add replicas in dc2: ['rack1', 'rack2'].
    4. Verify that the RF change is aborted because of the down node.
    """
    config = {"tablets_mode_for_new_keyspaces": "enabled", "rf_rack_valid_keyspaces": "false", "tablet_load_stats_refresh_interval_in_seconds": 1}
    cmdline = ["--enforce-rack-list", "true", "--smp", "2", '--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'load_balancer=debug']

    dc1_server = await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'rack1'})
    dc2_rack1_server = await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack1'})
    dc2_rack2_server = await manager.server_add(config=config, cmdline=cmdline, property_file={'dc': 'dc2', 'rack': 'rack2'})

    dc1_host_id = await manager.get_host_id(dc1_server.server_id)

    cql = manager.get_cql()
    dc1_host = (await wait_for_cql_and_get_hosts(cql, [dc1_server], time.time() + 30))[0]

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1']} AND tablets = {'initial': 4}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int);")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.t (pk, v) VALUES ({k}, {k});", host=dc1_host) for k in range(10)])

        # Stop dc2/rack1 node but do NOT exclude it
        await manager.server_stop(dc2_rack1_server.server_id, convict=True)
        await manager.others_not_see_server(dc2_rack1_server.ip_addr)

        # ALTER KEYSPACE to add replicas in dc2 (rack1 and rack2).
        # dc2/rack1 has a down node, so the RF change should be auto-aborted.
        failed = False
        try:
            await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1'], 'dc2': ['rack1', 'rack2']}};")
        except Exception:
            failed = True
        assert failed

        # Verify the replication was rolled back: next_replication should be cleared
        await check_system_schema_keyspaces(manager, ks, {'dc1': ['rack1']}, None)

        # Verify tablet replicas are unchanged — still only in dc1
        replicas = await get_all_tablet_replicas(manager, dc1_server, ks, "t")
        assert len(replicas) > 0
        for t in replicas:
            assert len(t.replicas) == 1
            assert t.replicas[0][0] == dc1_host_id


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_split_completion_with_data_in_main_cg(manager: ScyllaClusterManager):
    """Verifies that set_split_mode() is called on storage groups when a node
    catches up on a resize decision it missed while down (SCYLLADB-1867).

    The production scenario:

    A tablet split goes through three Raft entries:
      Entry A (schema_change) — table/view creation.
      Entry B (topology_change) — resize decision added; tablet count stays
          the same (e.g. 1) but needs_split() becomes true.
      Entry C (topology_change) — new tablet count committed (e.g. 1 → 2).

    When a node that was down during entries A and B restarts:
      - Schema loaded from system tables without resize decision →
        allocate_storage_group() sees needs_split()=false → no set_split_mode().
      - topology_state_load() applies the resize decision from Raft log →
        update_effective_replication_map() fires with old_tmap (no resize)
        and new_tmap (resize, same tablet count).
      - The fix's else-if branch detects needs_split() becoming true and
        calls set_split_mode() on existing storage groups.

    Without the fix, subsequent writes would land in _main_cg and when
    entry C arrives, handle_tablet_split_completion() would crash because
    _main_cg is non-empty.

    This test verifies the fix by checking that the log message from the
    else-if branch is emitted when the node restarts and catches up.
    """
    logger.info("Bootstrapping cluster")
    config = {'tablet_load_stats_refresh_interval_in_seconds': 1}
    cmdline = ['--smp', '2']
    servers = await manager.servers_add(3, config=config, cmdline=cmdline, auto_rack_dc="dc1")

    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    target = servers[2]

    # Stop the target BEFORE creating the table.  Its local system.tablets
    # will not have any info for the table, forcing Raft log replay to
    # apply entries A and B from scratch on restart.
    await manager.server_stop(target.server_id, convict=True)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        # Create the table (entry A) and trigger a split (entry B) while
        # the target is down.
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': 1}};")
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}};")

        # All the log messages below are matched against this table only.  Other tables
        # (in particular system keyspaces once they are migrated from vnodes to tablets)
        # can be split concurrently and emit the very same messages.
        table = re.escape(f"{ks}.test")
        table_id = (await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = 'test'"))[0].id

        # Configure the target to hold the split monitor at startup.
        await manager.server_update_config(target.server_id, "error_injections_at_startup", ['tablet_split_monitor_wait'])

        # Start the target.  On startup, Raft log replay applies:
        #   - Entry A: table created with stale tmap (no resize decision)
        #   - Entry B: resize decision added → update_effective_replication_map()
        #     detects needs_split() becoming true → calls set_split_mode().
        await manager.server_start(target.server_id)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        log_target = await manager.server_open_log(target.server_id)

        # The node starts serving CQL before it finishes replaying the group0
        # entries it missed while down: the replay only starts once the failure
        # detector marks the peers alive, so entries A and B are applied some
        # time after server_start() returns.  Issue a group0 read barrier to
        # make sure the target has caught up before looking at its log.
        await read_barrier(manager.api, target.ip_addr)

        # Verify the fix code path was hit: the log message from the else-if
        # branch in update_effective_replication_map().
        try:
            await log_target.wait_for(f'Detected new split decision for table {table} at tablet count .*, '
                                      'setting split mode on existing storage groups', timeout=60)
        except TimeoutError:
            pytest.fail("Fix code path not hit: set_split_mode() was not called via update_effective_replication_map()")

        # Insert data to confirm writes land in split-ready groups (not _main_cg).
        keys = range(100)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])
        await manager.api.flush_keyspace(target.ip_addr, ks)

        mark_target = await log_target.mark()

        # Release the split monitor — it will ACK the split (set seq number),
        # the coordinator will see all replicas agree and commit entry C.
        await manager.api.message_injection(target.ip_addr, "tablet_split_monitor_wait")

        # Wait for the split to complete on the target node.
        await log_target.wait_for(f'Detected tablet split for table {table}, increasing from ', from_mark=mark_target, timeout=60)

        # The bug manifests as on_internal_error logged at ERR level.
        # With the fix, _main_cg is empty because set_split_mode() was called
        # during Raft log replay, so writes landed in split-ready groups.
        errors = await log_target.grep(f"Found that storage of group .* for table {table_id} wasn't split correctly", from_mark=mark_target)
        assert not errors, f"Crash reproduced — storage group wasn't split correctly: {errors}"

        # Release the split monitor hold for clean shutdown.
        await manager.api.message_injection(target.ip_addr, "tablet_split_monitor_wait")
        await manager.server_update_config(target.server_id, "error_injections_at_startup", [])

@pytest.mark.asyncio
async def test_rf_reduction_preserves_quorum_writes(manager: ScyllaClusterManager) -> None:
    """RF reduction must preserve QUORUM-acknowledged writes even when surviving replicas missed them.

    With RF=5 on 5 nodes (5 racks), write pk=2 at QUORUM while r1/r2 are down, so only r3/r4/r5
    have it. After restart, reduce RF to 2 keeping only r1/r2. The RF reduction must stream/repair
    data from removed replicas to surviving ones so that pk=2 remains readable.
    """
    # Disable hinted handoff so hints don't replay the writes to r1/r2 after restart,
    # which would mask the bug by delivering the data before ALTER KEYSPACE runs.
    cfg = {'hinted_handoff_enabled': False}
    servers = await manager.servers_add(5, config=cfg, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
        {"dc": "dc1", "rack": "r4"},
        {"dc": "dc1", "rack": "r5"},
    ])

    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2', 'r3', 'r4', 'r5']} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")

        # Verify all 5 nodes are replicas for the single tablet.
        replicas = await get_all_tablet_replicas(manager, servers[0], ks, 't')
        assert len(replicas) == 1, f"Expected 1 tablet, got {len(replicas)}"
        assert len(replicas[0].replicas) == 5, f"Expected 5 replicas, got {len(replicas[0].replicas)}"

        # Insert baseline row visible to all nodes.
        logger.info("Inserting pk=1 at CL=ALL")
        await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk, v) VALUES (1, 100)", consistency_level=ConsistencyLevel.ALL))
        rows = await cql.run_async(SimpleStatement(f"SELECT v FROM {ks}.t WHERE pk = 1", consistency_level=ConsistencyLevel.ALL))
        assert len(rows) == 1 and rows[0].v == 100

        # Stop r1 and r2 so they miss the next write.
        logger.info("Stopping r1 and r2")
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_stop_gracefully(servers[1].server_id)

        # Write pk=2 at QUORUM. With 3 live nodes, all 3 (r3/r4/r5) respond. r1/r2 never see it.
        logger.info("Inserting pk=2 at CL=QUORUM (only r3, r4, r5 have it)")
        await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk, v) VALUES (2, 200)", consistency_level=ConsistencyLevel.QUORUM))
        rows = await cql.run_async(SimpleStatement(f"SELECT v FROM {ks}.t WHERE pk = 2", consistency_level=ConsistencyLevel.QUORUM))
        assert len(rows) == 1 and rows[0].v == 200

        # Restart the stopped nodes.
        logger.info("Restarting r1 and r2")
        await manager.server_start(servers[0].server_id)
        await manager.server_start(servers[1].server_id)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        # Reduce RF from 5 to 2, each step removing one rack that had pk=2.
        logger.info("Reducing RF: 5 -> 4 -> 3 -> 2, keeping only r1 and r2")
        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2', 'r4', 'r5']}}")
        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2', 'r5']}}")
        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2']}}")

        for s in servers:
            await read_barrier(manager.api, s.ip_addr)

        # Verify only r1 and r2 remain as replicas.
        replicas_after = await get_all_tablet_replicas(manager, servers[0], ks, 't')
        assert len(replicas_after) == 1
        assert len(replicas_after[0].replicas) == 2, f"Expected 2 replicas after RF reduction, got {len(replicas_after[0].replicas)}"

        remaining_host_ids = {host_id for host_id, _ in replicas_after[0].replicas}
        r1_host_id = await manager.get_host_id(servers[0].server_id)
        r2_host_id = await manager.get_host_id(servers[1].server_id)
        assert remaining_host_ids == {r1_host_id, r2_host_id}, f"Expected replicas on r1 and r2, got {remaining_host_ids}"

        # Read directly from r1 and r2 to avoid driver routing to former replicas.
        logger.info("Verifying data on surviving replicas r1 and r2")
        cql_r1 = await manager.get_cql_exclusive(servers[0])
        cql_r2 = await manager.get_cql_exclusive(servers[1])

        for label, excl_cql in [("r1", cql_r1), ("r2", cql_r2)]:
            # pk=1 (written at ALL) should still be present.
            rows = await excl_cql.run_async(SimpleStatement(f"SELECT v FROM {ks}.t WHERE pk = 1", consistency_level=ConsistencyLevel.ONE))
            assert len(rows) == 1 and rows[0].v == 100, f"pk=1 should be present on {label}, got {rows}"

            # pk=2 (written at QUORUM while r1/r2 were down) must still be present.
            # RF reduction should stream data from removed replicas to surviving ones.
            rows = await excl_cql.run_async(SimpleStatement(f"SELECT v FROM {ks}.t WHERE pk = 2", consistency_level=ConsistencyLevel.ONE))
            assert len(rows) == 1 and rows[0].v == 200, f"pk=2 should be present on {label}, got {rows}"
            logger.info(f"Confirmed: pk=2 is present on {label}")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_shutdown_during_tablet_stream_seal(manager: ScyllaClusterManager, storage_config: FeatureConfig):
    """
    A node receiving a tablet migration seals the streamed sstable from a
    fiber that nothing in shutdown waits for. Hold that seal before it updates
    the sstables registry, stop the receiver, and release the seal once
    system_keyspace shutdown has unplugged the registry. On object storage the
    seal then needs the registry, so the node aborts unless drain waits for
    in-flight streams.
    """
    if not storage_config.on_object_storage:
        skip_env('the seal injection sits in the object-storage seal path')
    cfg = storage_config.get_cluster_cfg()
    servers = await manager.servers_add(2, config=cfg, property_file=[
        {'dc': 'dc1', 'rack': 'r1'},
        {'dc': 'dc1', 'rack': 'r2'}
    ])
    await manager.disable_tablet_balancing()
    cql, _ = await manager.get_ready_cql(servers)
    keyspace_opts = storage_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}")
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int)")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({k}, {k})") for k in range(10)])

        tablet_token = 0
        src_host, src_shard = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
        host_ids = [await manager.get_host_id(s.server_id) for s in servers]
        dst = servers[1] if str(src_host) == host_ids[0] else servers[0]
        dst_host = await manager.get_host_id(dst.server_id)
        other = servers[0] if dst is servers[1] else servers[1]

        injection = 'object_storage_seal_before_sealed_status'
        await manager.api.enable_injection(dst.ip_addr, injection, one_shot=True)
        migration_task = asyncio.create_task(
            manager.api.move_tablet(other.ip_addr, ks, 'test', src_host, src_shard, dst_host, 0, tablet_token))
        await manager.api.wait_for_injection_enter(dst.ip_addr, injection)

        # Release the held seal once drain waits for the stream, or, if drain
        # does not wait, once drain is over and the registry is unplugged.
        dst_log = await manager.server_open_log(dst.server_id)
        stop_mark = await dst_log.mark()
        stop_task = asyncio.create_task(manager.server_stop_gracefully(dst.server_id))
        await dst_log.wait_for('Waiting for .* in-flight streams|Shutting down local storage was successful',
                               from_mark=stop_mark)
        await manager.api.message_injection(dst.ip_addr, injection)
        await stop_task

        await manager.server_start(dst.server_id)
        await asyncio.gather(migration_task, return_exceptions=True)
        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
        assert sorted((r.pk, r.v) for r in rows) == [(k, k) for k in range(10)]


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_shutdown_during_counter_update_on_pending_shard(manager: ScyllaClusterManager, storage_config: FeatureConfig):
    """
    During an intranode tablet migration a counter update is applied to the
    pending shard too, while its counter locks are taken only on the read
    shard. Hold the apply on the pending shard and release it after drain has
    flushed the user tables. On object storage the late write is flushed
    again at close with no sstables registry, and the node aborts, unless the
    apply enters the pending shard's write phaser.
    """
    if not storage_config.on_object_storage:
        skip_env('the late flush needs the sstables registry only on object storage')
    cfg = storage_config.get_cluster_cfg()
    servers = await manager.servers_add(2, config=cfg, property_file=[
        {'dc': 'dc1', 'rack': 'r1'},
        {'dc': 'dc1', 'rack': 'r2'}
    ])
    await manager.disable_tablet_balancing()
    cql, hosts = await manager.get_ready_cql(servers)
    keyspace_opts = storage_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}")
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c counter)")
        await cql.run_async(f"UPDATE {ks}.test SET c = c + 1 WHERE pk = 0")

        tablet_token = 0
        replica_host, src_shard = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
        host_ids = [await manager.get_host_id(s.server_id) for s in servers]
        replica_idx = host_ids.index(str(replica_host))
        replica, coordinator = servers[replica_idx], hosts[1 - replica_idx]
        dst_shard = 1 - src_shard

        await manager.api.enable_injection(replica.ip_addr, 'intranode_migration_streaming_wait', one_shot=True)
        migration_task = asyncio.create_task(
            manager.api.move_tablet(replica.ip_addr, ks, 'test', replica_host, src_shard, replica_host, dst_shard, tablet_token))
        await manager.api.wait_for_injection_enter(replica.ip_addr, 'intranode_migration_streaming_wait')

        # The update reaches the replica by RPC from the other node: shutdown
        # waits for a CQL request served by the stopping node itself.
        await manager.api.enable_injection(replica.ip_addr, 'apply_counter_update_wait', one_shot=True,
                                           parameters={'shard': str(dst_shard)})
        update_task = asyncio.ensure_future(cql.run_async(
            SimpleStatement(f"UPDATE {ks}.test SET c = c + 1 WHERE pk = 0", consistency_level=ConsistencyLevel.ONE),
            host=coordinator))
        await manager.api.wait_for_injection_enter(replica.ip_addr, 'apply_counter_update_wait')

        # The counter guard keeps the read shard's drain waiting for this
        # update, so drain as a whole cannot pass its flush; release the apply
        # once the pending shard alone has flushed.
        replica_log = await manager.server_open_log(replica.server_id)
        stop_mark = await replica_log.mark()
        stop_task = asyncio.create_task(manager.server_stop_gracefully(replica.server_id))
        await replica_log.wait_for(rf'\[shard {dst_shard}:[^]]*\] database - Flushed non-system tables', from_mark=stop_mark)
        await manager.api.message_injection(replica.ip_addr, 'apply_counter_update_wait')
        await manager.api.message_injection(replica.ip_addr, 'intranode_migration_streaming_wait')
        await stop_task
        # The update fails one way or another once its replica is gone.
        await asyncio.gather(update_task, return_exceptions=True)

        await manager.server_start(replica.server_id)
        await asyncio.gather(migration_task, return_exceptions=True)
        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        rows = await cql.run_async(f"SELECT c FROM {ks}.test WHERE pk = 0")
        assert len(rows) == 1 and rows[0].c in (1, 2), f"unexpected counter value: {rows}"

