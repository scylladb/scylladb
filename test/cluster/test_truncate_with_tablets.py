#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
from cassandra.query import SimpleStatement, ConsistencyLevel
from cassandra.cluster import TruncateError
from cassandra.policies import FallthroughRetryPolicy
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.util import get_topology_coordinator, new_test_keyspace, FeatureConfig, feature_configs, \
    FeatureConfigurations, count_rows, trigger_stepdown, ensure_raft_group_leader_on
from test.pylib.rest_client import read_barrier
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_count, get_tablet_info, get_tablet_replicas
from test.pylib.util import wait_for_cql_and_get_hosts, wait_for
import time
import pytest
import logging
import asyncio

logger = logging.getLogger(__name__)

LOGSTOR_TRUNCATE_NOT_IMPLEMENTED = pytest.mark.skip_bug(
    link="https://scylladb.atlassian.net/browse/SCYLLADB-5484",
    reason="logstor truncate is not implemented yet")


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
                                                           FeatureConfigurations.LOGSTOR_EVENTUAL_CONSISTENCY.with_marks(LOGSTOR_TRUNCATE_NOT_IMPLEMENTED)))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_while_migration(manager: ScyllaClusterManager, feature_config: FeatureConfig,
                                        storage_config: FeatureConfig):

    logger.info('Bootstrapping cluster')
    cfg = { 'tablets_mode_for_new_keyspaces': 'enabled',
            'error_injections_at_startup': ['migration_streaming_wait']
            }
    cfg = storage_config.get_cluster_cfg(feature_config.get_cluster_cfg(cfg))
    keyspace_opts = storage_config.get_keyspace_opts(feature_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}"))

    servers = []
    servers.append(await manager.server_add(config=cfg))

    cql = manager.get_cql()

    # Create a keyspace with tablets and initial_tablets == 2, then insert data
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(f'CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);'))

        keys = range(1024)
        await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});') for k in keys])

        # Add a node to the cluster. This will cause the tablet load balancer to migrate one tablet to the new node
        servers.append(await manager.server_add(config=cfg))

        # Wait for tablet streaming to start
        pending_node = servers[1]
        pending_log = await manager.server_open_log(pending_node.server_id)

        await pending_log.wait_for('migration_streaming_wait: waiting for message')
        await manager.api.message_injection(pending_node.ip_addr, 'migration_streaming_wait')

        # Do a TRUNCATE TABLE while the tablet is being streamed
        await cql.run_async(f'TRUNCATE TABLE {ks}.test')

        # Wait for streaming to complete
        await pending_log.wait_for('raft_topology - Streaming for tablet migration of.*successful')

        # Check if we have any data
        assert await count_rows(cql, feature_config,
                                query_template="SELECT COUNT(*) FROM {ks}.{table}", ks=ks, table='test', keys=keys, partition_key='pk') == 0


async def get_raft_leader_and_log(manager: ScyllaClusterManager, servers):
    raft_leader_host_id = await get_topology_coordinator(manager)
    for s in servers:
        if raft_leader_host_id == await manager.get_host_id(s.server_id):
            raft_leader = s
            break
    raft_leader_log = await manager.server_open_log(raft_leader.server_id)
    return (raft_leader, raft_leader_log)


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
                                                           FeatureConfigurations.STRONG_CONSISTENCY))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_with_concurrent_drop(manager: ScyllaClusterManager, feature_config: FeatureConfig,
                                             storage_config: FeatureConfig):

    logger.info('Bootstrapping cluster')
    cfg = { 'tablets_mode_for_new_keyspaces': 'enabled',
            'error_injections_at_startup': ['truncate_table_wait']
            }
    cfg = storage_config.get_cluster_cfg(feature_config.get_cluster_cfg(cfg))
    keyspace_opts = storage_config.get_keyspace_opts(feature_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}"))

    servers = []
    servers.append(await manager.server_add(config=cfg))
    servers.append(await manager.server_add(config=cfg))
    servers.append(await manager.server_add(config=cfg))

    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    # Create a keyspace with tablets and initial_tablets == 2, then insert data
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(f'CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);'))

        keys = range(1024)
        await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});') for k in keys])

        (raft_leader, raft_leader_log) = await get_raft_leader_and_log(manager, servers)

        if raft_leader == servers[0]:
            trunc_host = hosts[1]
            drop_host = hosts[2]
        elif raft_leader == servers[1]:
            trunc_host = hosts[0]
            drop_host = hosts[2]
        elif raft_leader == servers[2]:
            trunc_host = hosts[0]
            drop_host = hosts[1]
        else:
            assert False, 'Unable to determine raft leader'

        # Start a TRUNCATE in the background
        trunc_future = cql.run_async(
            SimpleStatement(f'TRUNCATE TABLE {ks}.test', retry_policy=FallthroughRetryPolicy()),
            host=trunc_host)
        # Wait for the topology coordinator to reach a point wher it is about to start sending the truncate RPCs
        await manager.api.wait_for_injection_enter(raft_leader.ip_addr, "truncate_table_wait")
        # Execute DROP TABLE
        await cql.run_async(f'DROP TABLE {ks}.test', host=drop_host)
        # Release TRUNCATE table in topology coordinator
        await manager.api.message_injection(raft_leader.ip_addr, 'truncate_table_wait')
        # Check we received an error
        with pytest.raises(TruncateError, match=r'Cannot TRUNCATE table with UUID .* because it does not exist'):
            await trunc_future


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
                                                           FeatureConfigurations.LOGSTOR_EVENTUAL_CONSISTENCY.with_marks(LOGSTOR_TRUNCATE_NOT_IMPLEMENTED),
                                                           FeatureConfigurations.STRONG_CONSISTENCY))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_while_node_restart(manager: ScyllaClusterManager, feature_config: FeatureConfig,
                                           storage_config: FeatureConfig):

    logger.info('Bootstrapping cluster')
    cfg = { 'tablets_mode_for_new_keyspaces': 'enabled' }
    cfg = storage_config.get_cluster_cfg(feature_config.get_cluster_cfg(cfg))
    keyspace_opts = storage_config.get_keyspace_opts(feature_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}"))

    servers = []
    servers.append(await manager.server_add(config=cfg))
    servers.append(await manager.server_add(config=cfg))
    servers.append(await manager.server_add(config=cfg))

    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    # Create a keyspace with tablets and initial_tablets == 2, then insert data
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(f'CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);'))

        keys = range(1024)
        await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});') for k in keys])

        (raft_leader, raft_leader_log) = await get_raft_leader_and_log(manager, servers)

        # Decide which node to restart; select a node with a replica but not the raft leader
        tablet_replicas = await get_all_tablet_replicas(manager, raft_leader, ks, 'test')
        replica_hosts = [tr.replicas[0][0] for tr in tablet_replicas]
        for s in servers:
            if s != raft_leader:
                host_id = await manager.get_host_id(s.server_id)
                if host_id in replica_hosts:
                    restart_node = s
                    break

        # Shutdown the node containing a replica
        await manager.server_stop_gracefully(restart_node.server_id)
        # Start truncating in the background
        trunc_future = cql.run_async(f'TRUNCATE TABLE {ks}.test', host=hosts[0])
        # Restart the node
        await manager.server_start(restart_node.server_id)
        # Wait for truncate to complete
        await trunc_future

        # Check if truncate was successful
        assert await count_rows(cql, feature_config,
                                query_template="SELECT COUNT(*) FROM {ks}.{table}", ks=ks, table='test', keys=keys, partition_key='pk') == 0


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
                                                           FeatureConfigurations.STRONG_CONSISTENCY))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_with_coordinator_crash(manager: ScyllaClusterManager, feature_config: FeatureConfig,
                                               storage_config: FeatureConfig):

    logger.info('Bootstrapping cluster')
    cfg = { 'tablets_mode_for_new_keyspaces': 'enabled' }
    cfg = storage_config.get_cluster_cfg(feature_config.get_cluster_cfg(cfg))
    keyspace_opts = storage_config.get_keyspace_opts(feature_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}"))

    servers = []
    servers.append(await manager.server_add(config=cfg))
    servers.append(await manager.server_add(config=cfg))

    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    # Create a keyspace with tablets and initial_tablets == 2, then insert data
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(f'CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);'))

        keys = range(1024)
        await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});') for k in keys])

        (raft_leader, raft_leader_log) = await get_raft_leader_and_log(manager, servers)

        if raft_leader == servers[0]:
            trunc_host = hosts[1]
        else:
            trunc_host = hosts[0]

        # Enable injection to crash the raft leader after truncate cleared the session ID
        await manager.api.enable_injection(raft_leader.ip_addr, 'truncate_crash_after_session_clear', one_shot=False)

        # Start a TRUNCATE in the background
        trunc_future = cql.run_async(f'TRUNCATE TABLE {ks}.test', host=trunc_host)
        # Wait for the topology coordinator to crash
        await raft_leader_log.wait_for('truncate_crash_after_session_clear hit, killing the node')
        await manager.server_stop(raft_leader.server_id, convict=False)
        # Restart the crashed node
        await manager.server_start(raft_leader.server_id)
        # Wait for truncate to complete
        await trunc_future

        # Check if we have any data
        assert await count_rows(cql, feature_config,
                                query_template="SELECT COUNT(*) FROM {ks}.{table}", ks=ks, table='test', keys=keys, partition_key='pk') == 0


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
                                                           FeatureConfigurations.LOGSTOR_EVENTUAL_CONSISTENCY.with_marks(LOGSTOR_TRUNCATE_NOT_IMPLEMENTED)))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_while_truncate_already_waiting(manager: ScyllaClusterManager, feature_config: FeatureConfig,
                                                       storage_config: FeatureConfig):

    logger.info('Bootstrapping cluster')
    cfg = { 'tablets_mode_for_new_keyspaces': 'enabled',
            'error_injections_at_startup': ['migration_streaming_wait']
            }
    cfg = storage_config.get_cluster_cfg(feature_config.get_cluster_cfg(cfg))
    keyspace_opts = storage_config.get_keyspace_opts(feature_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}"))

    servers = []
    servers.append(await manager.server_add(config=cfg))

    cql = manager.get_cql()

    # Create a keyspace with tablets and initial_tablets == 2, then insert data
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(f'CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);'))

        keys = range(1024)
        await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});') for k in keys])

        # Add a node to the cluster. This will cause the load balancer to migrate one tablet to the new node
        servers.append(await manager.server_add(config=cfg))

        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        s1_log = await manager.server_open_log(servers[1].server_id)

        # Wait for tablet streaming to start
        await s1_log.wait_for('migration_streaming_wait: waiting for message')

        # Run a truncate which will quickly time out, but the truncate fiber remains alive
        # Do not attempt to retry automatically (hense the FallthroughRetryPolicy)
        with pytest.raises((TruncateError), match=f'Timeout during TRUNCATE TABLE of {ks}.test'):
            await cql.run_async(SimpleStatement(f'TRUNCATE TABLE {ks}.test USING TIMEOUT 100ms', retry_policy=FallthroughRetryPolicy()))

        # Run another truncate on the same table while the timedout one is still waiting
        truncate_future = cql.run_async(f'TRUNCATE TABLE {ks}.test', host=hosts[1])

        # Release streaming
        await manager.api.message_injection(servers[1].ip_addr, 'migration_streaming_wait')

        # Wait for the joined truncate to complete
        await truncate_future

        # Check if we have any data
        assert await count_rows(cql, feature_config,
                                query_template="SELECT COUNT(*) FROM {ks}.{table}", ks=ks, table='test', keys=keys, partition_key='pk') == 0

# Reproduces https://github.com/scylladb/scylladb/issues/23771.
@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
                                                           FeatureConfigurations.LOGSTOR_EVENTUAL_CONSISTENCY.with_marks(LOGSTOR_TRUNCATE_NOT_IMPLEMENTED)))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_replay_position_check_during_truncate(manager, feature_config: FeatureConfig,
                                                     storage_config: FeatureConfig):
    logger.info("Bootstrapping cluster")
    cfg = storage_config.get_cluster_cfg(feature_config.get_cluster_cfg({'auto_snapshot': True}))
    keyspace_opts = storage_config.get_keyspace_opts(feature_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}"))
    cmdline = ['--smp=1']
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    server = servers[0]

    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);"))

        keys = range(10)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        #await manager.api.flush_keyspace(server.ip_addr, ks)

        await manager.api.enable_injection(server.ip_addr, "database_truncate_wait", True)

        s1_log = await manager.server_open_log(server.server_id)
        s1_mark = await s1_log.mark()

        truncate_task = cql.run_async(f"TRUNCATE {ks}.test")

        await manager.api.wait_for_injection_enter(server.ip_addr, "database_truncate_wait")

        keys = range(10)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        await manager.api.message_injection(server.ip_addr, "database_truncate_wait")
        await s1_log.wait_for(f"database_truncate_wait: message received", from_mark=s1_mark)
        await truncate_task


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
                                                           FeatureConfigurations.LOGSTOR_EVENTUAL_CONSISTENCY.with_marks(LOGSTOR_TRUNCATE_NOT_IMPLEMENTED)))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_parallel_truncate(manager: ScyllaClusterManager, feature_config: FeatureConfig,
                                 storage_config: FeatureConfig):

    logger.info('Bootstrapping cluster')
    cfg = storage_config.get_cluster_cfg(feature_config.get_cluster_cfg(
        {'tablets_mode_for_new_keyspaces': 'enabled', 'error_injections_at_startup': ['migration_streaming_wait']}))
    keyspace_opts = storage_config.get_keyspace_opts(feature_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}"))

    servers = []
    servers.append(await manager.server_add(config=cfg))

    cql = manager.get_cql()

    # Create a keyspace with tablets and initial_tablets == 2, then insert data
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(f'CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);'))
        await cql.run_async(feature_config.get_table_opts(f'CREATE TABLE {ks}.test1 (pk int PRIMARY KEY, c int);'))

        keys = range(1024)
        await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});') for k in keys])
        await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.test1 (pk, c) VALUES ({k}, {k});') for k in keys])

        # Add a node to the cluster. This will cause the load balancer to migrate one tablet to the new node
        servers.append(await manager.server_add(config=cfg))

        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        s1_log = await manager.server_open_log(servers[1].server_id)

        # Wait for tablet streaming to start
        await s1_log.wait_for('migration_streaming_wait: waiting for message')

        tf1 = cql.run_async(SimpleStatement(f'TRUNCATE TABLE {ks}.test', retry_policy=FallthroughRetryPolicy()))
        tf2 = cql.run_async(SimpleStatement(f'TRUNCATE TABLE {ks}.test1', retry_policy=FallthroughRetryPolicy()))

        # Release streaming
        await manager.api.message_injection(servers[1].ip_addr, 'migration_streaming_wait')

        # Wait for the joined truncate to complete
        await tf1
        await tf2

        # Check if we have any data
        assert await count_rows(cql, feature_config,
                                query_template="SELECT COUNT(*) FROM {ks}.{table}", ks=ks, table='test', keys=keys, partition_key='pk') == 0
        assert await count_rows(cql, feature_config,
                                query_template="SELECT COUNT(*) FROM {ks}.{table}", ks=ks, table='test1', keys=keys, partition_key='pk') == 0

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_split_emitted_during_truncate(manager: ScyllaClusterManager, storage_config: FeatureConfig):
    """Tests that truncation handles new compaction groups introduced by tablet
    split after compaction was already disabled on existing groups.

    The scenario:
    1. Truncation disables compaction on all existing compaction groups, then pauses.
    2. While paused, tablet split creates new (split-ready) compaction groups.
    3. Truncation resumes and runs discard_sstables(), which encounters groups
       that don't have compaction disabled.

    Without the fix, discard_sstables() would fire on_internal_error because the
    new groups don't have compaction disabled. With the fix, it tolerates them as
    long as they contain no sstables older than the truncation time.
    """
    logger.info("Bootstrapping cluster")
    cfg = { 'tablets_mode_for_new_keyspaces': 'enabled',
            'tablet_load_stats_refresh_interval_in_seconds': 1,
          }
    cfg = storage_config.get_cluster_cfg(cfg)
    cmdline = [
        '--logger-log-level', 'table=debug',
        '--logger-log-level', 'load_balancer=debug',
        '--logger-log-level', 'debug_error_injection=debug',
    ]
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    server = servers[0]

    cql = manager.get_cql()
    keyspace_opts = storage_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': 1}};")

        keys = range(10)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        # Flush so sstables exist on disk, exercising the discard logic more thoroughly
        await manager.api.flush_keyspace(server.ip_addr, ks)

        await manager.api.enable_injection(server.ip_addr, "database_truncate_wait", True)
        await manager.api.enable_injection(server.ip_addr, "tablet_split_monitor_wait", True)

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        expected_tablet_count = 2
        # Force split on the test table
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {expected_tablet_count}}}")
        await manager.api.wait_for_injection_enter(server.ip_addr, "tablet_split_monitor_wait")

        truncate_task = cql.run_async(f"TRUNCATE {ks}.test")

        # Wait for truncation to disable compaction on existing groups and pause
        await manager.api.wait_for_injection_enter(server.ip_addr, "database_truncate_wait")

        # Release split monitor so it calls set_split_mode(), creating new compaction groups
        await manager.api.message_injection(server.ip_addr, "tablet_split_monitor_wait")

        # Wait for set_split_mode to create the new groups before releasing truncation
        await log.wait_for('storage_group::set_split_mode', from_mark=mark)

        # Now release truncation - discard_sstables() will see the new groups
        await manager.api.message_injection(server.ip_addr, "database_truncate_wait")

        await truncate_task

        # Verify truncation actually removed the data
        row = await cql.run_async(SimpleStatement(f'SELECT COUNT(*) FROM {ks}.test', consistency_level=ConsistencyLevel.ALL))
        assert row[0].count == 0

        async def finished_splitting():
            tablet_count = await get_tablet_count(manager, server, ks, 'test')
            return tablet_count >= expected_tablet_count or None
        # Give enough time for split to happen in debug mode
        await wait_for(finished_splitting, time.time() + 120)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_split_does_not_capture_sstables_during_truncate(manager: ScyllaClusterManager, storage_config: FeatureConfig):
    """Tests that a split doesn't capture the sstables that a truncate removes.

    Reproduces SCYLLADB-6095:
    1. Truncation stops and disables compaction on all compaction groups, then pauses.
    2. While paused, the split monitor runs a split compaction, which captures the
       sstables and waits for the maintenance permit.
    3. Truncation resumes, removes the sstables and enables compaction.
    4. The split gets the permit and rewrites the removed sstables, failing with
       "Unable to remove input SSTable" on completion.

    With the fix, truncation fences compaction, and the split captures nothing
    until the truncation is done.
    """
    cfg = { 'tablets_mode_for_new_keyspaces': 'enabled',
            'tablet_load_stats_refresh_interval_in_seconds': 1,
          }
    cfg = storage_config.get_cluster_cfg(cfg)
    cmdline = [
        '--logger-log-level', 'compaction_manager=debug',
        '--logger-log-level', 'debug_error_injection=debug',
    ]
    server = (await manager.servers_add(1, cmdline=cmdline, config=cfg))[0]

    cql = manager.get_cql()
    keyspace_opts = storage_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': 1}};")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in range(10)])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        await manager.api.enable_injection(server.ip_addr, "database_truncate_wait", True)
        await manager.api.enable_injection(server.ip_addr, "tablet_split_monitor_wait", True)
        await manager.api.enable_injection(server.ip_addr, "split_compaction_wait_for_permit", False)

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        expected_tablet_count = 2
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {expected_tablet_count}}}")
        await manager.api.wait_for_injection_enter(server.ip_addr, "tablet_split_monitor_wait")

        truncate_task = cql.run_async(f"TRUNCATE {ks}.test")
        await manager.api.wait_for_injection_enter(server.ip_addr, "database_truncate_wait")

        await manager.api.message_injection(server.ip_addr, "tablet_split_monitor_wait")

        # Either the split captured the sstables and waits for the permit (the bug), or it was fenced.
        fenced = "skipped: its sstables are being removed"
        _, matches = await log.wait_for(f"split_compaction_wait_for_permit: waiting|{fenced}", from_mark=mark, timeout=120)
        captured = fenced not in matches[0][0]

        await manager.api.message_injection(server.ip_addr, "database_truncate_wait")
        await truncate_task

        if captured:
            await manager.api.message_injection(server.ip_addr, "split_compaction_wait_for_permit")
        await manager.api.disable_injection(server.ip_addr, "split_compaction_wait_for_permit")

        async def finished_splitting():
            tablet_count = await get_tablet_count(manager, server, ks, 'test')
            return tablet_count >= expected_tablet_count or None
        await wait_for(finished_splitting, time.time() + 120)

        assert not await log.grep("Unable to remove input SSTable", from_mark=mark)
        assert not captured, "split captured the sstables of the table being truncated"

        row = await cql.run_async(SimpleStatement(f'SELECT COUNT(*) FROM {ks}.test', consistency_level=ConsistencyLevel.ALL))
        assert row[0].count == 0


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_by_stale_coordinator_with_foreign_session(manager: ScyllaClusterManager):
    """A coordinator which loses leadership while parked in handle_topology_ordered_op()
    must not truncate under a session it does not own.

    handle_topology_ordered_op() reads _topology.session after releasing the group0 guard,
    so a deposed coordinator can pick up the session of an unrelated operation which is in
    flight. Replicas accept the RPC and truncate the table a second time, after the user's
    TRUNCATE already returned.
    """
    logger.info('Bootstrapping cluster')
    cfg = { 'tablets_mode_for_new_keyspaces': 'enabled' }

    servers = []
    servers.append(await manager.server_add(config=cfg))
    servers.append(await manager.server_add(config=cfg))
    servers.append(await manager.server_add(config=cfg))

    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    # Keep the load balancer out of the picture, it would set sessions of its own
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}") as ks:
        await cql.run_async(f'CREATE TABLE {ks}.ta (pk int PRIMARY KEY, c int);')
        await cql.run_async(f'CREATE TABLE {ks}.tb (pk int PRIMARY KEY, c int);')

        keys = range(128)
        await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.ta (pk, c) VALUES ({k}, {k});') for k in keys])

        (stale_coord, stale_coord_log) = await get_raft_leader_and_log(manager, servers)
        stale_coord_host_id = await manager.get_host_id(stale_coord.server_id)
        # Drive CQL through a node unaffected by the leadership change below
        client_host = next(h for (s, h) in zip(servers, hosts) if s != stale_coord)

        # Park the coordinator between release_guard() and the session read
        await manager.api.enable_injection(stale_coord.ip_addr, 'truncate_table_wait', one_shot=True)
        trunc_a = cql.run_async(f'TRUNCATE TABLE {ks}.ta', host=client_host)
        await manager.api.wait_for_injection_enter(stale_coord.ip_addr, 'truncate_table_wait')

        # Make it lose leadership while parked. The new coordinator re-runs the truncate
        # from scratch and finalizes the request, so the client's TRUNCATE completes.
        await trigger_stepdown(manager, stale_coord)

        async def coordinator_moved():
            return await get_topology_coordinator(manager) != stale_coord_host_id or None
        await wait_for(coordinator_moved, time.time() + 60)
        await trunc_a

        # Data written after TRUNCATE ta completed must survive
        await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.ta (pk, c) VALUES ({k}, {k});') for k in keys])

        # Hold an unrelated operation's session open by parking the current coordinator
        (coord, _) = await get_raft_leader_and_log(manager, servers)
        await manager.api.enable_injection(coord.ip_addr, 'truncate_table_wait', one_shot=True)
        trunc_b = cql.run_async(f'TRUNCATE TABLE {ks}.tb', host=client_host)
        await manager.api.wait_for_injection_enter(coord.ip_addr, 'truncate_table_wait')

        # Release the stale coordinator. It must notice that it is not the coordinator of
        # this truncate anymore instead of sending the ta RPCs under tb's session.
        mark = await stale_coord_log.mark()
        await manager.api.message_injection(stale_coord.ip_addr, 'truncate_table_wait')
        await stale_coord_log.wait_for('is no longer the current operation', from_mark=mark, timeout=60)

        # tb's finalization barrier drains tb's session, joining with any RPC admitted
        # under it, so once trunc_b returns the stale ta truncate has completed too.
        await manager.api.message_injection(coord.ip_addr, 'truncate_table_wait')
        await trunc_b

        row = await cql.run_async(SimpleStatement(f'SELECT COUNT(*) FROM {ks}.ta', consistency_level=ConsistencyLevel.ALL))
        assert row[0].count == len(keys)

        row = await cql.run_async(SimpleStatement(f'SELECT COUNT(*) FROM {ks}.tb', consistency_level=ConsistencyLevel.ALL))
        assert row[0].count == 0


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.STRONG_CONSISTENCY))
async def test_truncated_rows_stay_gone_after_replica_crash(manager: ScyllaClusterManager, feature_config: FeatureConfig):
    """Idea: TRUNCATE removes the rows on every replica, but the Raft entries that wrote them
    stay in the commitlog until the group's snapshot covers them. A replica that is killed and
    restarted replays those entries, and the replay must not bring the truncated rows back, the
    way the eventually consistent replay honours the truncation record.

    Setup: 3 nodes in 3 racks, strongly consistent keyspace with RF 3 and 2 tablets. The rows
    are written at QUORUM, applied on every replica (a raft read barrier per tablet group) and
    all read back, the table is truncated and a per-partition QUORUM count confirms it is empty.
    One replica applies the truncation (another read barrier), is killed with SIGKILL, started
    again and made the leader of both tablet groups, so that the count is served from its data.
    The assertion is that the count is still 0.
    """
    cfg = feature_config.get_cluster_cfg({'tablets_mode_for_new_keyspaces': 'enabled'})
    keyspace_opts = feature_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 2}")
    servers = await manager.servers_add(3, config=cfg, property_file=[{'dc': 'dc1', 'rack': f'rack{i}'} for i in range(3)])
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(f'CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);'))
        keys = range(256)
        insert = cql.prepare(f'INSERT INTO {ks}.test (pk, c) VALUES (?, ?)')
        insert.consistency_level = ConsistencyLevel.QUORUM
        await asyncio.gather(*(cql.run_async(insert, (k, k)) for k in keys))

        # A write is acked once committed; wait until every replica has applied all of them.
        table_id = await manager.get_table_id(ks, 'test')
        group_ids = [str(r.raft_group_id) for r in
                     await cql.run_async(f"SELECT raft_group_id FROM system.tablets WHERE table_id = {table_id}")]
        assert len(group_ids) == 2
        await asyncio.gather(*(read_barrier(manager.api, s.ip_addr, group_id=gid, timeout=60) for s in servers for gid in group_ids))

        assert await count_rows(cql, feature_config, query_template="SELECT COUNT(*) FROM {ks}.{table}",
                                ks=ks, table='test', keys=keys, partition_key='pk') == len(keys)
        await cql.run_async(f'TRUNCATE TABLE {ks}.test')
        assert await count_rows(cql, feature_config, query_template="SELECT COUNT(*) FROM {ks}.{table}",
                                ks=ks, table='test', keys=keys, partition_key='pk') == 0

        # Crash and restart one replica; its commitlog replay re-applies the raft entries.
        # TRUNCATE is acked by a quorum, so first make sure this replica has applied it:
        # otherwise the rows would be removed by catch-up from the leader, not by the replay.
        crashed = servers[2]
        await asyncio.gather(*(read_barrier(manager.api, crashed.ip_addr, group_id=gid, timeout=60) for gid in group_ids))
        await manager.server_stop(crashed.server_id, convict=False)
        await manager.server_start(crashed.server_id, wait_others=2)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        for gid in group_ids:
            await ensure_raft_group_leader_on(manager, crashed, gid)

        back = await count_rows(cql, feature_config, query_template="SELECT COUNT(*) FROM {ks}.{table}",
                                ks=ks, table='test', keys=keys, partition_key='pk')
        assert back == 0, f'{back} of {len(keys)} truncated rows came back on the replica restarted after a crash'


async def move_tablets_to(manager: ScyllaClusterManager, server, ks: str, table: str, dst_host) -> None:
    """Moves every replica of every tablet of `table` (RF=1) to `dst_host`."""
    for t in await get_all_tablet_replicas(manager, server, ks, table):
        for (host, shard) in t.replicas:
            if host != dst_host:
                await manager.api.move_tablet(server.ip_addr, ks, table, host, shard, dst_host, 0, t.last_token)


async def populate_view_apart_from_base(manager: ScyllaClusterManager, server, ks: str, view_kind: str,
                                        base_host, view_host, keys) -> str:
    """Creates table `test` and a view of it which is not co-located with it, a materialized view
    or the backing view of a global secondary index, places the table's tablets on `base_host`
    and the view's on `view_host`, writes `keys` and waits until the view has all of them.
    Returns the name of the view."""
    cql = manager.get_cql()
    await cql.run_async(f'CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)')
    # The view's partition key, c, differs from the table's, so the view has a tablet map of its own
    if view_kind == 'mv':
        view = 'mv'
        await cql.run_async(f'CREATE MATERIALIZED VIEW {ks}.{view} AS SELECT * FROM {ks}.test'
                            ' WHERE c IS NOT NULL AND pk IS NOT NULL PRIMARY KEY (c, pk)')
    else:
        view = 'idx_index'
        await cql.run_async(f'CREATE INDEX idx ON {ks}.test (c)')

    await move_tablets_to(manager, server, ks, 'test', base_host)
    await move_tablets_to(manager, server, ks, view, view_host)

    await asyncio.gather(*[cql.run_async(SimpleStatement(f'INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})',
                                                         consistency_level=ConsistencyLevel.ALL)) for k in keys])

    async def view_populated():
        return await view_keys(cql, ks, view) == set(keys) or None
    await wait_for(view_populated, time.time() + 60)
    return view


async def view_keys(cql, ks: str, view: str) -> set[int]:
    rows = await cql.run_async(SimpleStatement(f'SELECT pk FROM {ks}.{view}', consistency_level=ConsistencyLevel.ALL))
    return {row.pk for row in rows}


@pytest.mark.parametrize("view_kind", ["mv", "index"])
async def test_truncate_view_replica_on_node_without_base_replica(manager: ScyllaClusterManager, view_kind: str):
    """TRUNCATE must truncate the views of the table on the nodes which hold view replicas
    but no replica of the table itself.

    Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-6540: the truncate was sent
    only to the replica hosts of the table, so a view which is not co-located with its table
    kept the truncated rows on the other nodes.
    """
    cfg = { 'tablets_mode_for_new_keyspaces': 'enabled' }
    servers = await manager.servers_add(2, config=cfg)
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()
    base_host, view_host = [await manager.get_host_id(s.server_id) for s in servers]

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        keys = range(10)
        view = await populate_view_apart_from_base(manager, servers[0], ks, view_kind, base_host, view_host, keys)
        # Truncate sstables, not only memtables (auto_snapshot is off in tests, so nothing flushes them)
        for s in servers:
            await manager.api.keyspace_flush(s.ip_addr, ks)

        await cql.run_async(f'TRUNCATE TABLE {ks}.test')

        row = await cql.run_async(SimpleStatement(f'SELECT COUNT(*) FROM {ks}.test', consistency_level=ConsistencyLevel.ALL))
        assert row[0].count == 0
        assert await view_keys(cql, ks, view) == set()


async def test_truncate_waits_for_down_view_replica_host(manager: ScyllaClusterManager):
    """TRUNCATE must not complete without a down node which holds view replicas only,
    the view on it must be truncated once it is back.

    Today the coordinator's global barrier, which goes to every node, fails first, and the
    truncate is retried until the node is back. The test guards against narrowing that
    barrier, or the hosts which must be alive, to the replicas of the table alone.

    Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-6540.
    """
    # The TRUNCATE has to outlast a node restart, which can be slow in debug mode
    cfg = { 'tablets_mode_for_new_keyspaces': 'enabled', 'truncate_request_timeout_in_ms': 180000 }
    # The third node keeps the group0 majority while the view replica's node is down
    servers = await manager.servers_add(3, config=cfg)
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()

    (coord, coord_log) = await get_raft_leader_and_log(manager, servers)
    view_server = next(s for s in servers if s != coord)
    base_host = await manager.get_host_id(coord.server_id)
    view_host = await manager.get_host_id(view_server.server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        keys = range(10)
        view = await populate_view_apart_from_base(manager, coord, ks, 'mv', base_host, view_host, keys)

        coord_cql_host = (await wait_for_cql_and_get_hosts(cql, [coord], time.time() + 60))[0]
        await manager.server_stop_gracefully(view_server.server_id)
        mark = await coord_log.mark()
        trunc_future = cql.run_async(f'TRUNCATE TABLE {ks}.test', host=coord_cql_host)
        # The coordinator attempts the truncate while the node is down and has to give up and retry
        await coord_log.wait_for(r'exec_global_command\(barrier_and_drain\) failed|Cannot perform TRUNCATE', from_mark=mark, timeout=60)
        assert not trunc_future.done()
        await manager.server_start(view_server.server_id)
        await trunc_future

        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        row = await cql.run_async(SimpleStatement(f'SELECT COUNT(*) FROM {ks}.test', consistency_level=ConsistencyLevel.ALL))
        assert row[0].count == 0
        assert await view_keys(cql, ks, view) == set()


@pytest.mark.parametrize("join_exit", ["zero_token_node", "join_not_accepted"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_waits_for_migration_preempted_by_join(manager: ScyllaClusterManager, join_exit: str,
                                                             scale_timeout: callable):
    """
    Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-6621.

    A join request preempts the tablet_migration transition state. If the join ends in its
    zero-token exit, or is not accepted, the coordinator must go back to tablet migration.
    Otherwise it is idle while a tablet is still migrating, and starts a queued TRUNCATE. TRUNCATE
    goes to the tablet's current replicas only, so the pending replica, which already holds the
    data and serves reads, keeps the rows. The idle path resumes the migration before it handles
    global requests as a safety net, so the test also checks that the join itself goes back to
    tablet migration, without that safety net.
    """
    cfg = {'tablets_mode_for_new_keyspaces': 'enabled',
           # Wakes the coordinator up promptly once the migration is released.
           'tablet_load_stats_refresh_interval_in_seconds': 1,
           # The TRUNCATE waits for a node join and the migration.
           'truncate_request_timeout_in_ms': 300000}
    servers = await manager.servers_add(2, config=cfg)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                                          " AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        keys = range(100)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})") for k in keys])

        # Move the tablet to the other node and park the migration in the cleanup stage: the
        # pending replica holds all the data, but is not among the tablet's replicas yet.
        token = 0
        src_host_id, src_shard = (await get_tablet_replicas(manager, servers[0], ks, 'test', token))[0]
        host_ids = [await manager.get_host_id(s.server_id) for s in servers]
        dst_host_id = host_ids[1] if host_ids[0] == src_host_id else host_ids[0]
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, 'cleanup_tablet_wait', one_shot=False) for s in servers])
        move_task = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, 'test', src_host_id, src_shard, dst_host_id, 0, token))

        async def tablet_in_cleanup():
            tinfo = await get_tablet_info(manager, servers[0], ks, 'test', token)
            return True if tinfo.stage == 'cleanup' else None
        await wait_for(tablet_in_cleanup, time.time() + scale_timeout(60))

        coordinator = await manager.find_server_by_host_id(servers, await get_topology_coordinator(manager))
        coordinator_host = (await wait_for_cql_and_get_hosts(cql, [coordinator], time.time() + scale_timeout(60)))[0]
        coordinator_log = await manager.server_open_log(coordinator.server_id)

        # Queue a TRUNCATE behind the migration.
        truncate_future = cql.run_async(f"TRUNCATE TABLE {ks}.test", host=coordinator_host, timeout=300)

        async def truncate_queued():
            rows = await cql.run_async("SELECT global_requests FROM system.topology", host=coordinator_host)
            return True if rows and rows[0].global_requests else None
        await wait_for(truncate_queued, time.time() + scale_timeout(60))

        # A join preempts the migration and leaves through the exit under test.
        mark = await coordinator_log.mark()
        if join_exit == "zero_token_node":
            await manager.server_add(config=cfg | {'join_ring': False})
        else:
            # Kill the joining node after the coordinator accepted it, so that sending it the
            # acceptance fails and the join is not accepted.
            injection = 'topology_coordinator_pause_after_accept_node'
            await manager.api.enable_injection(coordinator.ip_addr, injection, one_shot=True)
            joining = await manager.server_add(start=False, config=cfg)
            start_task = asyncio.create_task(manager.server_start(joining.server_id))
            await manager.api.wait_for_injection_enter(coordinator.ip_addr, injection, deadline=time.time() + scale_timeout(60))
            await manager.server_stop(joining.server_id, convict=False)
            await manager.api.message_injection(coordinator.ip_addr, injection)
            await coordinator_log.wait_for("node .* moved to left state", from_mark=mark, timeout=scale_timeout(60))
            await asyncio.gather(start_task, return_exceptions=True)

        # Right after the join the coordinator must resume the migration, not start the TRUNCATE,
        # and the join must go back to it itself, not leave it to the safety net of the idle path.
        mark, _ = await coordinator_log.wait_for("entered `join group0` transition state", from_mark=mark, timeout=scale_timeout(60))
        _, matches = await coordinator_log.wait_for(
            "TRUNCATE TABLE requested|Resuming tablet migration|entered `tablet migration` transition state",
            from_mark=mark, timeout=scale_timeout(60))
        assert "TRUNCATE TABLE requested" not in matches[0][0], "TRUNCATE started while a tablet was still migrating"
        assert "Resuming tablet migration" not in matches[0][0], "the join did not go back to tablet migration"

        await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, 'cleanup_tablet_wait') for s in servers])
        await move_task
        await truncate_future

        row = await cql.run_async(SimpleStatement(f"SELECT COUNT(*) FROM {ks}.test", consistency_level=ConsistencyLevel.ALL))
        assert row[0].count == 0
