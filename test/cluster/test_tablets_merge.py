#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from test import DEBUG_MODES
from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import inject_error_one_shot, read_barrier
from test.pylib.tablets import get_tablet_replica, get_all_tablet_replicas, get_tablet_count
from test.pylib.util import wait_for
from test.cluster.util import new_test_keyspace, create_new_test_keyspace, feature_configs, FeatureConfigurations, \
    FeatureConfig, count_rows, reconnect_driver

import pytest
import asyncio
import logging
import time
import random

logger = logging.getLogger(__name__)

async def inject_error_one_shot_on(manager, error_name, servers):
    errs = [inject_error_one_shot(manager.api, s.ip_addr, error_name) for s in servers]
    await asyncio.gather(*errs)


async def inject_error_on(manager, error_name, servers):
    errs = [manager.api.enable_injection(s.ip_addr, error_name, False) for s in servers]
    await asyncio.gather(*errs)

async def disable_injection_on(manager, error_name, servers):
    errs = [manager.api.disable_injection(s.ip_addr, error_name) for s in servers]
    await asyncio.gather(*errs)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_merge_simple(manager: ScyllaClusterManager, storage_config: FeatureConfig):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'table=debug',
        '--logger-log-level', 'load_balancer=debug',
        '--target-tablet-size-in-bytes', '30000',
    ]
    config = storage_config.get_cluster_cfg({
        'tablet_load_stats_refresh_interval_in_seconds': 1
    })
    servers = [await manager.server_add(config=config, cmdline=cmdline)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    keyspace_opts = storage_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}")
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c blob) WITH gc_grace_seconds=0 AND bloom_filter_fp_chance=1 AND tablets = {{'max_tablet_count': 8}};")

        # Initial average table size of 400k (1 tablet), so triggers some splits.
        total_keys = 200
        keys = range(total_keys)
        async def populate(keys):
            insert = cql.prepare(f"INSERT INTO {ks}.test(pk, c) VALUES(?, ?)")
            await asyncio.gather(*[cql.run_async(insert, [pk, random.randbytes(2000)]) for pk in keys])
        await populate(keys)

        async def check():
            logger.info("Checking table")
            cql = manager.get_cql()
            rows = await cql.run_async(f"SELECT * FROM {ks}.test BYPASS CACHE;")
            assert len(rows) == len(keys)

        await check()

        await manager.api.flush_keyspace(servers[0].ip_addr, ks)

        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        assert tablet_count == 1

        logger.info("Adding new server")
        servers.append(await manager.server_add(config=config, cmdline=cmdline))
        s1_host_id = await manager.get_host_id(servers[1].server_id)

        # Increases the chance of tablet migration concurrent with split
        await inject_error_one_shot_on(manager, "tablet_allocator_shuffle", servers)
        await inject_error_on(manager, "tablet_load_stats_refresh_before_rebalancing", servers)

        s1_log = await manager.server_open_log(servers[0].server_id)
        s1_mark = await s1_log.mark()

        # Now there's a split and migration need, so they'll potentially run concurrently.
        await manager.enable_tablet_balancing()

        await check()
        time.sleep(2) # Give load balancer some time to do work

        await s1_log.wait_for('Detected tablet split for table', from_mark=s1_mark)

        # The table is capped at 8 tablets, so this is its last split. Without the cap, the average size
        # of its 8 tablets could exceed twice the 30000 target, and the table could split again after this
        # wait. A major compaction of a tablet which is still being split cannot drop the rows deleted
        # below, see SCYLLADB-6679.
        logger.info("Waiting for the last split")
        await s1_log.wait_for(f'Detected tablet split for table {ks}.test, increasing from 4 to 8 tablets', from_mark=s1_mark)

        await check()

        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        assert tablet_count > 1

        # Allow shuffling of tablet replicas to make co-location work harder
        async def shuffle():
            await inject_error_on(manager, "tablet_allocator_shuffle", servers)
            time.sleep(2)
            await disable_injection_on(manager, "tablet_allocator_shuffle", servers)

        await shuffle()

        # This will allow us to simulate some balancing after co-location with shuffling, to make sure that
        # balancer won't break co-location.
        await inject_error_on(manager, "tablet_merge_completion_bypass", servers)

        # Shrinks table significantly, forcing merge.
        delete_keys = range(total_keys - 1)
        await asyncio.gather(*[cql.run_async(f"DELETE FROM {ks}.test WHERE pk={k};") for k in delete_keys])
        keys = range(total_keys - 1, total_keys)

        # To avoid race of major with migration
        await manager.disable_tablet_balancing()

        for server in servers:
            await manager.api.flush_keyspace(server.ip_addr, ks)
            await manager.api.keyspace_compaction(server.ip_addr, ks)
        await manager.enable_tablet_balancing()

        await s1_log.wait_for("Emitting resize decision of type merge", from_mark=s1_mark)
        # Waits for balancer to co-locate sibling tablets
        await s1_log.wait_for("All sibling tablets are co-located")
        # Do some shuffling to make sure balancer works with co-located tablets
        await shuffle()

        old_tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        s1_mark = await s1_log.mark()

        await inject_error_on(manager, "replica_merge_completion_wait", servers)
        await disable_injection_on(manager, "tablet_merge_completion_bypass", servers)

        await s1_log.wait_for('Detected tablet merge for table', from_mark=s1_mark)

        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        assert tablet_count < old_tablet_count
        await check()

        # Reproduces https://github.com/scylladb/scylladb/issues/21867 that could cause compaction group
        # to be destroyed without being stopped first.
        # That's done by:
        #   1) Migrating a tablet to another node, and putting an artificial delay in cleanup stage when stopping groups
        #   2) Force tablet split, causing new groups to be added in a tablet being cleaned up
        # Without the fix, new groups are added to tablet being migrated away and never closed, potentially
        # resulting in an use-after-free.
        keys = range(total_keys)
        await populate(keys)
        # Migrates a tablet to another node and put artificial delay on cleanup stage
        await manager.api.enable_injection(servers[0].ip_addr, "delay_tablet_compaction_groups_cleanup", one_shot=True)
        tablet_replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'test')
        assert len(tablet_replicas) > 0
        t = tablet_replicas[0]
        migration_task = asyncio.create_task(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", *t.replicas[0], *(s1_host_id, 0), t.last_token))
        # Trigger split
        for server in servers:
            await manager.api.flush_keyspace(server.ip_addr, ks)
        try:
            await migration_task
        except:
            # move_tablet() fails if tablet is already in transit.
            # forgive if balancer decided to migrate the target tablet post split.
            pass

        await s1_log.wait_for('Merge completion fiber finished', from_mark=s1_mark)

        for server in servers:
            await manager.api.flush_keyspace(server.ip_addr, ks)
            await manager.api.keyspace_compaction(server.ip_addr, ks)
        await check()

# Multiple cycles of split and merge, with topology changes in parallel and RF > 1.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_split_and_merge_with_concurrent_topology_changes(manager: ScyllaClusterManager,
                                                                       storage_config: FeatureConfig):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_service=info',
        '--logger-log-level', 'table=info',
        '--logger-log-level', 'raft_topology=info',
        '--logger-log-level', 'group0_raft_sm=info',
        '--logger-log-level', 'load_balancer=info',
        '--target-tablet-size-in-bytes', '30000',
    ]
    config = {
        'tablet_load_stats_refresh_interval_in_seconds': 1
    }
    config = storage_config.get_cluster_cfg(config)
    servers = [await manager.server_add(config=config, cmdline=cmdline),
               await manager.server_add(config=config, cmdline=cmdline),
               await manager.server_add(config=config, cmdline=cmdline)]

    cql = manager.get_cql()
    keyspace_opts = storage_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}")
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c blob) WITH gc_grace_seconds=0 AND bloom_filter_fp_chance=1 AND tablets = {{'max_tablet_count': 8}};")

        async def perform_topology_ops():
            logger.info("Topology ops in background")
            server_id_to_decommission = servers[-1].server_id
            logger.info("Decommissioning old server with id {}".format(server_id_to_decommission))
            await manager.decommission_node(server_id_to_decommission)
            servers.pop()
            logger.info("Adding new server")
            servers.append(await manager.server_add(config=config, cmdline=cmdline))
            logger.info("Completed topology ops")

        for cycle in range(2):
            logger.info("Running split-merge cycle #{}".format(cycle))

            await manager.disable_tablet_balancing()

            logger.info("Inserting data")
            # Initial average table size of (400k + metadata_overhead). Enough to trigger a few splits.
            total_keys = 200
            keys = range(total_keys)
            insert = cql.prepare(f"INSERT INTO {ks}.test(pk, c) VALUES(?, ?)")
            await asyncio.gather(*[cql.run_async(insert, [pk, random.randbytes(2000)]) for pk in keys])

            async def check():
                logger.info("Checking table")
                cql = manager.get_cql()
                rows = await cql.run_async(f"SELECT * FROM {ks}.test BYPASS CACHE;")
                assert len(rows) == len(keys)

            await check()

            logger.info("Flushing keyspace")
            for server in servers:
                await manager.api.flush_keyspace(server.ip_addr, ks)

            tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')

            # Increases the chance of tablet migration concurrent with split
            await inject_error_on(manager, "tablet_allocator_shuffle", servers)
            await inject_error_on(manager, "tablet_load_stats_refresh_before_rebalancing", servers)

            s1_log = await manager.server_open_log(servers[0].server_id)
            s1_mark = await s1_log.mark()

            logger.info("Enabling balancing")
            # Now there's a split and migration need, so they'll potentially run concurrently.
            await manager.enable_tablet_balancing()

            topology_ops_task = asyncio.create_task(perform_topology_ops())

            await check()

            logger.info("Waiting for split")
            await disable_injection_on(manager, "tablet_allocator_shuffle", servers)
            await s1_log.wait_for('Detected tablet split for table', from_mark=s1_mark)

            logger.info("Waiting for topology ops")
            await topology_ops_task

            # The table is capped at 8 tablets, so this is its last split. Without the cap, the average size
            # of its 8 tablets could exceed twice the 30000 target, and the table could split again after this
            # wait. A major compaction of a tablet which is still being split cannot drop the rows deleted
            # below, see SCYLLADB-6203.
            logger.info("Waiting for the last split")
            await s1_log.wait_for(f'Detected tablet split for table {ks}.test, increasing from 4 to 8 tablets', from_mark=s1_mark)

            await check()

            old_tablet_count = tablet_count
            tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
            assert tablet_count > old_tablet_count
            logger.info("Split increased number of tablets from {} to {}".format(old_tablet_count, tablet_count))

            # Allow shuffling of tablet replicas to make co-location work harder
            await inject_error_on(manager, "tablet_allocator_shuffle", servers)
            # This will allow us to simulate some balancing after co-location with shuffling, to make sure that
            # balancer won't break co-location.
            await inject_error_on(manager, "tablet_merge_completion_bypass", servers)

            logger.info("Deleting data")
            # Delete almost all keys, enough to trigger a few merges.
            delete_keys = range(total_keys - 1)
            await asyncio.gather(*[cql.run_async(f"DELETE FROM {ks}.test WHERE pk={k};") for k in delete_keys])
            keys = range(total_keys - 1, total_keys)

            await disable_injection_on(manager, "tablet_allocator_shuffle", servers)

            # To avoid race of major with migration
            await manager.disable_tablet_balancing()

            logger.info("Flushing keyspace and performing major")
            for server in servers:
                await manager.api.flush_keyspace(server.ip_addr, ks)
                await manager.api.keyspace_compaction(server.ip_addr, ks)
            await manager.enable_tablet_balancing()

            logger.info("Waiting for merge decision")
            await s1_log.wait_for("Emitting resize decision of type merge", from_mark=s1_mark)
            # Waits for balancer to co-locate sibling tablets
            await s1_log.wait_for("All sibling tablets are co-located")
            # Do some shuffling to make sure balancer works with co-located tablets
            await inject_error_on(manager, "tablet_allocator_shuffle", servers)

            old_tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')

            topology_ops_task = asyncio.create_task(perform_topology_ops())

            await inject_error_on(manager, "replica_merge_completion_wait", servers)
            await disable_injection_on(manager, "tablet_merge_completion_bypass", servers)
            await disable_injection_on(manager, "tablet_allocator_shuffle", servers)

            await s1_log.wait_for('Detected tablet merge for table', from_mark=s1_mark)
            await s1_log.wait_for('Merge completion fiber finished', from_mark=s1_mark)

            logger.info("Waiting for topology ops")
            await topology_ops_task

            tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
            assert tablet_count < old_tablet_count
            logger.info("Merge decreased number of tablets from {} to {}".format(old_tablet_count, tablet_count))
            await check()

            logger.info("Flushing keyspace and performing major")
            for server in servers:
                await manager.api.flush_keyspace(server.ip_addr, ks)
                await manager.api.keyspace_compaction(server.ip_addr, ks)
            await check()

@pytest.mark.parametrize("racks", [2, 3])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_merge_cross_rack_migrations(manager: ScyllaClusterManager, racks, storage_config: FeatureConfig, scale_timeout):
    cmdline = ['--target-tablet-size-in-bytes', '30000',]
    config = {'tablet_load_stats_refresh_interval_in_seconds': 1}
    config = storage_config.get_cluster_cfg(config)
    servers = []
    rf = racks
    for rack_id in range(0, racks):
        rack = f'rack{rack_id+1}'
        servers.extend(await manager.servers_add(3, config=config, cmdline=cmdline, property_file={'dc': 'mydc', 'rack': rack}))

    cql, _ = await manager.get_ready_cql(servers)
    ks = await create_new_test_keyspace(cql, storage_config.get_keyspace_opts(
        f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} AND tablets = {{'initial': 1}}"))
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c blob) WITH compression = {{'sstable_compression': ''}} AND tablets = {{'max_tablet_count': 16}};")

    await inject_error_on(manager, "forbid_cross_rack_migration_attempt", servers)

    total_keys = 400
    keys = range(total_keys)
    insert = cql.prepare(f"INSERT INTO {ks}.test(pk, c) VALUES(?, ?)")
    await asyncio.gather(*[cql.run_async(insert, [pk, random.randbytes(2000)]) for pk in keys])

    for server in servers:
        await manager.api.flush_keyspace(server.ip_addr, ks)

    async def finished_splitting():
        # The table splits from 8 to 16 tablets when it is larger than 8 * 60000 = 480 KB on disk per replica,
        # and its rows alone are 800 KB (compression is disabled). The table is capped at 16 tablets. Without
        # the cap, its average tablet size at 16 tablets is close to twice the 30000 target, so it sometimes
        # split again after this wait, and a major compaction of a tablet which is still being split cannot
        # drop the rows deleted below.
        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        return tablet_count >= 16 or None
    # Give enough time for split to happen in debug mode
    await wait_for(finished_splitting, time.time() + scale_timeout(120))

    delete_keys = range(total_keys - 1)
    await asyncio.gather(*[cql.run_async(f"DELETE FROM {ks}.test WHERE pk={k};") for k in delete_keys])
    keys = range(total_keys - 1, total_keys)

    old_tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')

    for server in servers:
        await manager.api.flush_keyspace(server.ip_addr, ks)
        await manager.api.keyspace_compaction(server.ip_addr, ks)

    async def finished_merging():
        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        return tablet_count < old_tablet_count or None
    await wait_for(finished_merging, time.time() + scale_timeout(120))

# Reproduces #23284
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_split_merge_with_many_tables(build_mode: str, manager: ScyllaClusterManager, scale_timeout,
                                                   storage_config: FeatureConfig, racks = 2):
    cmdline = ['--smp', '4', '-m', '2G', '--target-tablet-size-in-bytes', '30000', '--max-task-backlog', '200', '--logger-log-level', 'load_balancer=debug']
    config = {'tablet_load_stats_refresh_interval_in_seconds': 1}
    config = storage_config.get_cluster_cfg(config)

    servers = []
    rf = racks
    for rack_id in range(0, racks):
        rack = f'rack{rack_id+1}'
        servers.extend(await manager.servers_add(3, config=config, cmdline=cmdline, property_file={'dc': 'mydc', 'rack': rack}))

    cql = manager.get_cql()
    ks = await create_new_test_keyspace(cql, storage_config.get_keyspace_opts(
        f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} AND tablets = {{'initial': 1}}"))
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c blob) WITH compression = {{'sstable_compression': ''}} AND tablets = {{'max_tablet_count': 16}};")
    num_tables = 200 if build_mode not in DEBUG_MODES else 5
    # The driver waits for schema agreement after each CREATE TABLE, one statement at a time, and the
    # nodes rarely agree while other tables are still being created. With all the statements sent at
    # once, these waits can pile up past the request timeout on a slow machine, so send them in batches.
    batch_size = 20
    for first in range(1, num_tables, batch_size):
        await asyncio.gather(*[cql.run_async(f"CREATE TABLE {ks}.test{i} (pk int PRIMARY KEY, c blob);")
                               for i in range(first, min(first + batch_size, num_tables))])

    async def check_logs(when):
        for server in servers:
            log = await manager.server_open_log(server.server_id)
            matches = await log.grep("Too long queue accumulated for gossip")
            if matches:
                pytest.fail(f"Server {server.server_id} has too long queue accumulated for gossip {when}: {matches=}")

    await check_logs("after creating tables")

    total_keys = 400
    keys = range(total_keys)
    insert = cql.prepare(f"INSERT INTO {ks}.test(pk, c) VALUES(?, ?)")
    await asyncio.gather(*[cql.run_async(insert, [pk, random.randbytes(2000)]) for pk in keys])

    for server in servers:
        await manager.api.flush_keyspace(server.ip_addr, ks)

    async def finished_splitting():
        # The table splits from 8 to 16 tablets when it is larger than 8 * 60000 = 480 KB on disk per replica,
        # and its rows alone are 800 KB (compression is disabled). The table is capped at 16 tablets. Without
        # the cap, its average tablet size at 16 tablets is close to twice the 30000 target, so it sometimes
        # split again after this wait, and a major compaction of a tablet which is still being split cannot
        # drop the rows deleted below.
        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        return tablet_count >= 16 or None
    # Give enough time for split to happen in debug mode
    await wait_for(finished_splitting, time.time() + scale_timeout(120))

    await check_logs("after split completion")

    delete_keys = range(total_keys - 1)
    await asyncio.gather(*[cql.run_async(f"DELETE FROM {ks}.test WHERE pk={k};") for k in delete_keys])
    keys = range(total_keys - 1, total_keys)

    old_tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')

    for server in servers:
        await manager.api.flush_keyspace(server.ip_addr, ks)
        await manager.api.keyspace_compaction(server.ip_addr, ks)

    async def finished_merging():
        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        return tablet_count < old_tablet_count or None
    await wait_for(finished_merging, time.time() + scale_timeout(120))

    await check_logs("after merge completion")


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
    FeatureConfigurations.LOGSTOR_EVENTUAL_CONSISTENCY))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_missing_data(manager: ScyllaClusterManager, feature_config: FeatureConfig,
                            storage_config: FeatureConfig):

    # This is a test and reproducer for issue:
    # https://github.com/scylladb/scylladb/issues/23313

    logger.info('Bootstrapping cluster')
    cfg = { 'enable_tablets': True,
            'tablet_load_stats_refresh_interval_in_seconds': 1
    }
    cfg = storage_config.get_cluster_cfg(feature_config.get_cluster_cfg(cfg))
    cmdline = [
        '--logger-log-level', 'load_balancer=debug',
        '--logger-log-level', 'debug_error_injection=debug',
    ]
    server = await manager.server_add(cmdline=cmdline, config=cfg)

    logger.info(f'server_id = {server.server_id}')

    cql = manager.get_cql()

    await manager.disable_tablet_balancing()

    inital_tablets = 32
    keyspace_opts = storage_config.get_keyspace_opts(feature_config.get_keyspace_opts(
        f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': {inital_tablets}}}"))

    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(f'CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);'))

        await manager.api.disable_autocompaction(server.ip_addr, ks, 'test')

        # insert data
        pks = range(inital_tablets)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in pks])

        # flush the table
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # force merge on the test table
        expected_tablet_count = inital_tablets // 2
        # The storage clause has to be repeated: a keyspace on object storage
        # reads its absence from an ALTER as a switch back to local storage,
        # which is rejected.
        await cql.run_async(storage_config.get_keyspace_opts(
            f"ALTER KEYSPACE {ks} WITH tablets = {{'initial': {expected_tablet_count}}}"))

        await manager.enable_tablet_balancing()

        # wait for merge to complete
        actual_tablet_count = 0
        started = time.time()
        while expected_tablet_count != actual_tablet_count:
            actual_tablet_count = await get_tablet_count(manager, server, ks, 'test')
            logger.debug(f'actual/expected tablet count: {actual_tablet_count}/{expected_tablet_count}')

            assert time.time() - started < 60, 'Timeout while waiting for tablet merge'

            await asyncio.sleep(.1)

        logger.info(f'Merged test table; new number of tablets: {expected_tablet_count}')

        # assert that the number of records has not changed
        rec_count = await count_rows(cql, feature_config,
                                     query_template="SELECT COUNT(*) FROM {ks}.{table}", ks=ks, table='test', keys=pks, partition_key='pk')
        assert rec_count == len(
            pks), f"received {rec_count} records instead of {len(pks)} while querying server {server.server_id}"


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
    FeatureConfigurations.LOGSTOR_EVENTUAL_CONSISTENCY))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_merge_with_drop(manager: ScyllaClusterManager, feature_config: FeatureConfig,
                               storage_config: FeatureConfig):

    # This is a test and reproducer for issue:
    # https://github.com/scylladb/scylladb/issues/23313

    logger.info('Bootstrapping cluster')
    cfg = { 'enable_tablets': True,
            'tablet_load_stats_refresh_interval_in_seconds': 1
            }
    cfg = storage_config.get_cluster_cfg(feature_config.get_cluster_cfg(cfg))
    cmdline = [
        '--logger-log-level', 'load_balancer=debug',
        '--logger-log-level', 'debug_error_injection=debug',
    ]
    server = await manager.server_add(cmdline=cmdline, config=cfg)
    keyspace_opts = storage_config.get_keyspace_opts(feature_config.get_keyspace_opts(
        f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"))

    logger.info(f'server_id = {server.server_id}')

    cql = manager.get_cql()

    await manager.disable_tablet_balancing()

    initial_tablets = 32

    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(
            f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': {initial_tablets}}};"))

        await manager.api.disable_autocompaction(server.ip_addr, ks, 'test')

        # insert data
        pks = range(initial_tablets)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in pks])

        # flush the table
        await manager.api.flush_keyspace(server.ip_addr, ks)

        await manager.api.enable_injection(server.ip_addr, "merge_completion_fiber", one_shot=True)

        # force merge on the test table
        expected_tablet_count = initial_tablets // 2
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {expected_tablet_count}}}")

        await manager.enable_tablet_balancing()

        # wait for merge to complete
        actual_tablet_count = 0
        started = time.time()
        while expected_tablet_count != actual_tablet_count:
            actual_tablet_count = await get_tablet_count(manager, server, ks, 'test')
            logger.debug(f'actual/expected tablet count: {actual_tablet_count}/{expected_tablet_count}')

            assert time.time() - started < 120, 'Timeout while waiting for tablet merge'

            await asyncio.sleep(.1)

        await manager.api.wait_for_injection_enter(server.ip_addr, "merge_completion_fiber")
        await manager.api.enable_injection(server.ip_addr, "compaction_group_stop_wait", one_shot=True)
        await manager.api.message_injection(server.ip_addr, "merge_completion_fiber")
        await manager.api.wait_for_injection_enter(server.ip_addr, "compaction_group_stop_wait")

        drop_table_fut = cql.run_async(f"drop table {ks}.test")
        await asyncio.sleep(0.1)
        await manager.api.message_injection(server.ip_addr, "compaction_group_stop_wait")
        await drop_table_fut


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
    FeatureConfigurations.LOGSTOR_EVENTUAL_CONSISTENCY))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_background_merge_deadlock(manager: ScyllaClusterManager, feature_config: FeatureConfig,
                                         storage_config: FeatureConfig):
    """
    Reproducer for https://scylladb.atlassian.net/browse/SCYLLADB-928

    Reproduces a deadlock in the background merge completion handler that can happen when multiple merges accumulate.
    If we accumulate more than 1 merge cycle for the fiber, deadlock occurs due to compaction lock taken
    on the main group (post-merge). The lock is held until compaction groups are precessed by the background merge
    fiber

    Example:

    Initial state:

      cg0: main,
      cg1: main
      cg2: main
      cg3: main

    After 1st merge:

      cg0': main [locked], merging_groups=[cg0.main, cg1.main]
      cg1': main [locked], merging_groups=[cg2.main, cg3.main]

    After 2nd merge:

      cg0'': main [locked], merging_groups=[cg0'.main [locked], cg0.main, cg1.main, cg1'.main [locked], cg2.main, cg3.main]

    The test reproduces this by doing a tablet merge from 8 tablets to 1 (8 -> 4 -> 2 -> 1). The background merge fiber
    is blocked until after the first merge (to 4), so that there is a higher chance of two merges queueing in the fiber.

    If deadlock occurs, node shutdown will hang waiting for the background merge fiber. That's why the test
    tries to stop the node at the end.
    """

    cmdline = [
        '--logger-log-level', 'load_balancer=debug',
        '--logger-log-level', 'raft_topology=debug',
    ]

    servers = [await manager.server_add(cmdline=cmdline,
                                        config=storage_config.get_cluster_cfg(
                                            feature_config.get_cluster_cfg()))]
    cql, _ = await manager.get_ready_cql(servers)

    ks = await create_new_test_keyspace(cql, storage_config.get_keyspace_opts(
        feature_config.get_keyspace_opts(
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")))

    # Create a table which will go through 3 merge cycles.
    await cql.run_async(feature_config.get_table_opts(
        f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) with tablets = {{'min_tablet_count': 8}};"))

    await manager.api.enable_injection(servers[0].ip_addr, "merge_completion_fiber", one_shot=True)
    log = await manager.server_open_log(servers[0].server_id)
    mark = await log.mark()

    # Trigger tablet merging
    await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 1}};")

    async def produced_one_merge():
        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        return tablet_count == 4 or None
    await wait_for(produced_one_merge, time.time() + 120)

    await manager.api.wait_for_injection_enter(servers[0].ip_addr, "merge_completion_fiber")
    await manager.api.message_injection(servers[0].ip_addr, "merge_completion_fiber")
    mark, _ = await log.wait_for(f"merge_completion_fiber: message received", from_mark=mark)

    async def finished_merge():
        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        return tablet_count == 1 or None

    await wait_for(finished_merge, time.time() + 120)

    await manager.server_stop(servers[0].server_id, convict=False)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_gc_sstable_release_during_tablet_merge(manager: ScyllaClusterManager, storage_config: FeatureConfig):
    """
    Reproducer for the "Unable to remove input SSTable ... origin=garbage_collection"
    crash during tablet merge.

    The bug: sstable_list_updater::prepare() routes new sstables via the live
    tablet map (compaction_group_for_sstable) but pins old sstables to _cg.
    During merge the tablet map is swapped synchronously, so a GC sstable
    produced AFTER the merge is routed to the new main CG, but on release
    the code tries to remove it from _cg (the merging group) — crash.

    Strategy:
      1. Create multi-fragment run + tombstones (2 tablets)
      2. Block merge_completion_fiber (prevents stopping compactions)
      3. Trigger merge (tablet map swaps, groups become merging)
      4. Start major compaction (runs on the merging group)
      5. Compaction produces GC sstable → routed to new main CG
      6. GC release → tries to remove from merging group → crash
    """

    logger.info('Bootstrapping cluster')
    cfg = {'enable_tablets': True, 'tablet_load_stats_refresh_interval_in_seconds': 1}
    cfg = storage_config.get_cluster_cfg(cfg)
    cmdline = [
        '--logger-log-level', 'compaction_manager=info',
        '--logger-log-level', 'compaction=info',
    ]
    server = await manager.server_add(cmdline=cmdline, config=cfg)

    cql = manager.get_cql()
    await manager.disable_tablet_balancing()

    initial_tablets = 2

    keyspace_opts = storage_config.get_keyspace_opts(
        f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}")
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        # sstable_size_in_mb=1 forces writer rotation → multi-fragment runs.
        # No compression so data sizes are predictable.
        await cql.run_async(f"""CREATE TABLE {ks}.test (pk int PRIMARY KEY, c text)
                               WITH compaction = {{'class': 'IncrementalCompactionStrategy',
                                                   'sstable_size_in_mb': 1}}
                               AND compression = {{}}
                               AND tablets = {{'min_tablet_count': {initial_tablets}}}""")

        # Disable auto-compaction via API (not via strategy 'enabled=false'
        # which replaces ICS with NullCompactionStrategy).
        await manager.api.disable_autocompaction(server.ip_addr, ks, 'test')

        n_keys = 5000
        blob_value = 'x' * 4096

        # Step 1: Write live data, flush.
        batch_size = n_keys // 10
        for i in range(0, n_keys, batch_size):
            await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, '{blob_value}')")
                                   for k in range(i, min(i + batch_size, n_keys))])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # Step 2: First major → produces multi-fragment run.
        await manager.api.keyspace_compaction(server.ip_addr, ks)

        # Step 3: Delete keys in batches (multiple tombstone sstables).
        batch_size = n_keys // 10
        for i in range(0, n_keys, batch_size):
            await asyncio.gather(*[cql.run_async(f"DELETE FROM {ks}.test WHERE pk = {k}")
                                   for k in range(i, min(i + batch_size, n_keys)) if k % 2 == 0])
            await manager.api.flush_keyspace(server.ip_addr, ks)

        # Step 4: Set gc_grace_seconds=0 + immediate mode so tombstones
        # are purgeable (bypasses repair-time and commitlog checks).
        await cql.run_async(f"""ALTER TABLE {ks}.test
                               WITH gc_grace_seconds = 0
                               AND tombstone_gc = {{'mode': 'immediate'}}""")
        # Extra flush to advance commitlog
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # Step 5: Block the merge_completion_fiber. This prevents it from
        # stopping compactions on the merging groups after the merge fires.
        await manager.api.enable_injection(server.ip_addr, "merge_completion_fiber", one_shot=True)

        # Step 6: Trigger merge (2 → 1 tablet). The topology coordinator
        # will swap the tablet map synchronously. The old groups become
        # merging groups, but their compactions are NOT stopped (fiber is blocked).
        target_tablets = 1
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {target_tablets}}}")
        await manager.enable_tablet_balancing()

        # Wait for merge to be finalized (tablet count changes)
        started = time.time()
        while True:
            tablet_count = await get_tablet_count(manager, server, ks, 'test')
            if tablet_count == target_tablets:
                break
            assert time.time() - started < 120, f'Timeout waiting for merge (current={tablet_count}, target={target_tablets})'
            await asyncio.sleep(0.5)

        logger.info(f"Merge done, tablet count = {tablet_count}")

        # Step 7: Now run major compaction with consider_only_existing_data=True
        # (disables commitlog check so tombstones can actually be GC'd).
        # The compaction will run on the merging group, produce GC sstables
        # routed to the new main CG, and crash on GC release.
        await manager.api.keyspace_compaction(server.ip_addr, ks, consider_only_existing_data=True)
        logger.info("Compaction completed successfully (bug is fixed)")

        # Unblock the merge fiber to let cleanup proceed
        await manager.api.message_injection(server.ip_addr, "merge_completion_fiber")


async def create_table_with_two_ics_runs(manager: ScyllaClusterManager, server: ServerInfo, ks: str):
    """
    Creates the table `test` with two tablets on `server`, each holding a single ICS run of
    similar size, and disables auto-compaction for it, so that pending compactions stay pending.
    """
    cql = manager.get_cql()
    # min_threshold=2 makes ICS compact any two runs of similar size.
    await cql.run_async(f"""CREATE TABLE {ks}.test (pk int PRIMARY KEY, c text)
                           WITH compaction = {{'class': 'IncrementalCompactionStrategy', 'min_threshold': 2}}
                           AND tablets = {{'min_tablet_count': 2}}""")
    # Not done with the 'enabled' compaction option, which replaces ICS with NullCompactionStrategy.
    # The REST API disables it only in memory, so only until the restart.
    await manager.api.disable_autocompaction(server.ip_addr, ks, 'test')
    value = 'x' * 1024
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, '{value}')") for k in range(1000)])
    await manager.api.flush_keyspace(server.ip_addr, ks)
    # Leaves each tablet with a single run.
    await manager.api.keyspace_compaction(server.ip_addr, ks)


async def get_pending_compactions(manager: ScyllaClusterManager, server: ServerInfo, ks: str):
    return await manager.api.client.get_json(f"/column_family/metrics/pending_compactions/{ks}:test", host=server.ip_addr)


async def get_data_sizes(manager: ScyllaClusterManager, server: ServerInfo, ks: str) -> list[int]:
    """Returns the sizes of the Data components of the sstables of the table `test`, sorted."""
    info = await manager.api.get_sstable_info(server.ip_addr, ks, 'test')
    return sorted(sst['data_size'] for shard in info for sst in shard['sstables'])


async def get_sstable_generations(manager: ScyllaClusterManager, server: ServerInfo, ks: str) -> list[str]:
    """Returns the generations of the sstables of the table `test`, sorted."""
    info = await manager.api.get_sstable_info(server.ip_addr, ks, 'test')
    return sorted(str(sst['generation']) for shard in info for sst in shard['sstables'])


async def merge_tablets(manager: ScyllaClusterManager, server: ServerInfo, ks: str):
    """Merges the two tablets of the table `test` into one, and waits for the merge completion fiber."""
    log = await manager.server_open_log(server.server_id)
    mark = await log.mark()
    # Makes the merge completion fiber log once it's done.
    await inject_error_on(manager, "replica_merge_completion_wait", [server])
    await manager.get_cql().run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 1}}")
    await manager.enable_tablet_balancing()
    await log.wait_for('Merge completion fiber finished', from_mark=mark)
    await manager.disable_tablet_balancing()
    assert await get_tablet_count(manager, server, ks, 'test') == 1


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_ics_splices_runs_after_merge(manager: ScyllaClusterManager, storage_config: FeatureConfig):
    """
    Each of two sibling tablets holds a single ICS run, so after they're merged, the merged
    tablet holds two disjoint runs of similar size. ICS would compact them together, which
    would just rewrite their data. Instead, the compaction it picks splices them: their
    sstables get one run identifier in memory, and nothing is read or written. The identifier
    isn't stored on disk, so the runs are spliced again after a restart.
    Reproduces SCYLLADB-3584.
    """
    cfg = storage_config.get_cluster_cfg({'enable_tablets': True, 'tablet_load_stats_refresh_interval_in_seconds': 1})
    cmdline = ['--smp', '1', '--logger-log-level', 'compaction=debug:compaction_manager=debug']
    server = await manager.server_add(cmdline=cmdline, config=cfg)
    await manager.disable_tablet_balancing()

    keyspace_opts = storage_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await create_table_with_two_ics_runs(manager, server, ks)
        assert await get_pending_compactions(manager, server, ks) == 0
        data_sizes = await get_data_sizes(manager, server, ks)
        generations = await get_sstable_generations(manager, server, ks)

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        await merge_tablets(manager, server, ks)
        # The two runs of the merged tablet fall into one bucket, so ICS has a job for them.
        assert await get_pending_compactions(manager, server, ks) == 1

        await manager.api.enable_autocompaction(server.ip_addr, ks, 'test')
        await log.wait_for(f'Spliced 2 runs of {ks}.test', from_mark=mark)
        assert await get_pending_compactions(manager, server, ks) == 0
        # The runs were spliced, not compacted, so the sstables are as they were.
        assert await log.grep(f'\\[Compact {ks}.test', from_mark=mark) == []
        assert await get_data_sizes(manager, server, ks) == data_sizes
        assert await get_sstable_generations(manager, server, ks) == generations
        cql = manager.get_cql()
        history = await cql.run_async(f"SELECT compaction_type FROM system.compaction_history "
                                      f"WHERE keyspace_name = '{ks}' AND columnfamily_name = 'test' ALLOW FILTERING")
        assert [r.compaction_type for r in history if r.compaction_type != 'Major'] == []
        assert (await cql.run_async(f"SELECT COUNT(*) FROM {ks}.test"))[0].count == 1000

        # The splice isn't stored on disk, so the restarted node loads two runs, and splices
        # them again. Auto-compaction is enabled after a restart.
        mark = await log.mark()
        await manager.server_restart(server.server_id)
        cql = await reconnect_driver(manager)
        await log.wait_for(f'Spliced 2 runs of {ks}.test', from_mark=mark)
        assert await get_pending_compactions(manager, server, ks) == 0
        assert await log.grep(f'\\[Compact {ks}.test', from_mark=mark) == []
        assert await get_data_sizes(manager, server, ks) == data_sizes
        assert await get_sstable_generations(manager, server, ks) == generations
        assert (await cql.run_async(f"SELECT COUNT(*) FROM {ks}.test"))[0].count == 1000


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_twcs_splices_runs_after_merge(manager: ScyllaClusterManager):
    """
    Each of two sibling tablets holds one TWCS run per time window, so after they're merged,
    each window of the merged tablet holds two disjoint runs of similar size. A past window
    needs only two of them to be compacted, which would just rewrite their data. Instead, TWCS
    splices them, as ICS does, and nothing is read or written.
    """
    cfg = {'enable_tablets': True, 'tablet_load_stats_refresh_interval_in_seconds': 1}
    cmdline = ['--smp', '1', '--logger-log-level', 'compaction=debug:compaction_manager=debug']
    server = await manager.server_add(cmdline=cmdline, config=cfg)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        cql = manager.get_cql()
        # min_sstable_size=0 lets runs this small be spliced.
        await cql.run_async(f"""CREATE TABLE {ks}.test (pk int, ck int, c text, PRIMARY KEY (pk, ck))
                               WITH compaction = {{'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'HOURS',
                                                   'compaction_window_size': 1, 'min_sstable_size': 0}}
                               AND tablets = {{'min_tablet_count': 2}}""")
        await manager.api.disable_autocompaction(server.ip_addr, ks, 'test')
        # Three past windows. The flush splits each tablet's memtable into one sstable per window.
        windows = 3
        now = int(time.time()) * 1000000
        value = 'x' * 1024
        insert = cql.prepare(f"INSERT INTO {ks}.test (pk, ck, c) VALUES (?, ?, '{value}') USING TIMESTAMP ?")
        await asyncio.gather(*[cql.run_async(insert, [pk, w, now - (w + 2) * 3600 * 1000000])
                               for w in range(windows) for pk in range(300)])
        await manager.api.flush_keyspace(server.ip_addr, ks)
        data_sizes = await get_data_sizes(manager, server, ks)
        generations = await get_sstable_generations(manager, server, ks)
        assert len(generations) == 2 * windows

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        await merge_tablets(manager, server, ks)
        # The two older windows hold two runs each, and are past windows, so TWCS has jobs for them.
        assert await get_pending_compactions(manager, server, ks) > 0

        await manager.api.enable_autocompaction(server.ip_addr, ks, 'test')
        # Waits for a splice of each past window, or for any compaction, which fails the test below.
        async def done():
            spliced = await log.grep(f'Spliced 2 runs of {ks}.test', from_mark=mark)
            compacted = await log.grep(f'\\[Compact {ks}.test', from_mark=mark)
            return True if len(spliced) == windows - 1 or compacted else None
        await wait_for(done, time.time() + 60)
        async def no_pending():
            return True if await get_pending_compactions(manager, server, ks) == 0 else None
        await wait_for(no_pending, time.time() + 60)
        # The runs were spliced, not compacted, so the sstables are as they were.
        assert len(await log.grep(f'Spliced 2 runs of {ks}.test', from_mark=mark)) == windows - 1
        assert await log.grep(f'\\[Compact {ks}.test', from_mark=mark) == []
        assert await get_data_sizes(manager, server, ks) == data_sizes
        assert await get_sstable_generations(manager, server, ks) == generations
        assert (await cql.run_async(f"SELECT COUNT(*) FROM {ks}.test"))[0].count == windows * 300
