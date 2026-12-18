#
# Copyright (C) 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
from typing import Any
from cassandra.query import ConsistencyLevel, SimpleStatement
from cassandra.policies import FallthroughRetryPolicy

from test.pylib.internal_types import HostID, ServerInfo, ServerNum
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import inject_error_one_shot, HTTPError, read_barrier
from test.pylib.util import wait_for_cql_and_get_hosts, unique_name, wait_for
from test.pylib.tablets import get_tablet_replica, get_all_tablet_replicas, get_tablet_count, TabletReplicas
from test.cluster.util import reconnect_driver, create_new_test_keyspace, new_test_keyspace, get_topology_version, get_topology_coordinator
from test.cqlpy.cassandra_tests.validation.entities.secondary_index_test import dotestCreateAndDropIndex

import pytest
import asyncio
import logging
import time
import random
import os
import glob
from collections import defaultdict
from collections.abc import Iterable
from contextlib import asynccontextmanager
import itertools
import re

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

async def safe_server_stop_gracefully(manager, server_id, timeout: float = 60, reconnect: bool = False):
    # Explicitly close the driver to avoid reconnections if scylla fails to update gossiper state on shutdown.
    # It's a problem until https://github.com/scylladb/scylladb/issues/15356 is fixed.
    manager.driver_close()
    await manager.server_stop_gracefully(server_id, timeout)
    cql = None
    if reconnect:
        cql = await reconnect_driver(manager)
    return cql

async def safe_rolling_restart(manager, servers, with_down):
    # https://github.com/scylladb/python-driver/issues/230 is not fixed yet, so for sake of CI stability,
    # driver must be reconnected after rolling restart of servers.
    await manager.rolling_restart(servers, with_down)
    cql = await reconnect_driver(manager)
    return cql

async def wait_for_valid_load_stats(cql, table_id, timeout=120):
    started = time.time()
    # Wait until the given table has no missing tablet sizes
    while True:
        missing_cnt = 0
        found_cnt = 0
        for r in await cql.run_async(f"SELECT * FROM system.tablet_sizes WHERE table_id = {table_id};"):
            found_cnt += 1
            if len(r.missing_replicas) > 0:
                missing_cnt += 1

        if missing_cnt == 0 and found_cnt > 0:
            break

        assert time.time() - started < timeout, "Timed out while waiting for valid load_stats"

        await asyncio.sleep(0.2)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_metadata_propagates_with_schema_changes_in_snapshot_mode(manager: ScyllaClusterManager):
    """Test that you can create a table and insert and query data"""

    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_proxy=trace',
        '--logger-log-level', 'cql_server=trace',
        '--logger-log-level', 'query_processor=trace',
        '--logger-log-level', 'gossip=trace',
        '--logger-log-level', 'storage_service=trace',
        '--logger-log-level', 'raft_topology=trace',
        '--logger-log-level', 'messaging_service=trace',
        '--logger-log-level', 'rpc=trace',
        ]
    servers = await manager.servers_add(3, cmdline=cmdline, auto_rack_dc="dc1")

    s0 = servers[0].server_id
    not_s0 = servers[1:]

    # s0 should miss schema and tablet changes
    cql = await safe_server_stop_gracefully(manager, s0, reconnect=True)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 100}") as ks:
        # force s0 to catch up later from the snapshot and not the raft log
        await inject_error_one_shot_on(manager, 'raft_server_force_snapshot', not_s0)
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        keys = range(10)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, 1);") for k in keys])

        rows = await cql.run_async(f"SELECT * FROM {ks}.test;")
        assert len(list(rows)) == len(keys)
        for r in rows:
            assert r.c == 1

        manager.driver_close()
        await manager.server_start(s0, wait_others=2)
        await manager.driver_connect(server=servers[0])
        cql = manager.get_cql()
        await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 60)

        # Trigger a schema change to invoke schema agreement waiting to make sure that s0 has the latest schema
        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as test_dummy:
            await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, 2);", execution_profile='whitelist')
                                for k in keys])

            rows = await cql.run_async(f"SELECT * FROM {ks}.test;")
            assert len(rows) == len(keys)
            for r in rows:
                assert r.c == 2

            conn_logger = logging.getLogger("conn_messages")
            conn_logger.setLevel(logging.DEBUG)
            try:
                # Check that after rolling restart the tablet metadata is still there
                await manager.rolling_restart(servers)

                cql = await reconnect_driver(manager)

                await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 60)

                await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, 3);", execution_profile='whitelist')
                                    for k in keys])

                rows = await cql.run_async(f"SELECT * FROM {ks}.test;")
                assert len(rows) == len(keys)
                for r in rows:
                    assert r.c == 3
            finally:
                conn_logger.setLevel(logging.INFO)


async def test_scans(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    servers = await manager.servers_add(3)

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 8}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        keys = range(100)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        rows = await cql.run_async(f"SELECT count(*) FROM {ks}.test;")
        assert rows[0].count == len(keys)

        rows = await cql.run_async(f"SELECT * FROM {ks}.test;")
        assert len(rows) == len(keys)
        for r in rows:
            assert r.c == r.pk


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_table_drop_with_auto_snapshot(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    cfg = { 'auto_snapshot': True }
    servers = await manager.servers_add(3, config = cfg)

    cql = manager.get_cql()

    # Increases the chance of tablet migration concurrent with schema change
    await inject_error_on(manager, "tablet_allocator_shuffle", servers)

    for i in range(3):
        await cql.run_async("DROP KEYSPACE IF EXISTS test;")
        await cql.run_async("CREATE KEYSPACE IF NOT EXISTS test WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 8 };")
        await cql.run_async("CREATE TABLE IF NOT EXISTS test.tbl_sample_kv (id int, value text, PRIMARY KEY (id));")
        await cql.run_async("INSERT INTO test.tbl_sample_kv (id, value) VALUES (1, 'ala');")

    await cql.run_async("DROP KEYSPACE test;")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_topology_changes(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    servers = await manager.servers_add(3)

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 32}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        logger.info("Populating table")

        keys = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])
        expected_rows = await cql.run_async(f"SELECT * FROM {ks}.test;")

        async def check():
            logger.info("Checking table")
            rows = await cql.run_async(f"SELECT * FROM {ks}.test;")
            assert rows == expected_rows
            assert len(rows) == len(keys)
            for r in rows:
                assert r.c == r.pk

        await inject_error_on(manager, "tablet_allocator_shuffle", servers)

        logger.info("Adding new server")
        await manager.server_add()

        await check()

        logger.info("Adding new server")
        await manager.server_add()

        await check()
        time.sleep(5) # Give load balancer some time to do work
        await check()

        # Shuffle mode never converges, competing with decommission's own
        # migrations and blowing its timeout if left enabled.
        await disable_injection_on(manager, "tablet_allocator_shuffle", servers)

        await manager.decommission_node(servers[0].server_id)

        await check()

async def get_two_servers_to_move_tablet(manager: ScyllaClusterManager):
    """
    The first server in servers list is source node to move the tablet from. The second server is the dest node.
    """
    logger.info("Bootstrapping cluster")
    cmdline = ['--enable-file-stream', 'false']
    servers = [await manager.server_add(cmdline=cmdline)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1};")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

    servers.append(await manager.server_add(cmdline=cmdline))

    key = 7 # Whatever
    tablet_token = 0 # Doesn't matter since there is one tablet
    await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({key}, 0)")
    rows = await cql.run_async(f"SELECT pk from {ks}.test")
    assert len(list(rows)) == 1

    replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
    logger.info(f'{replica=}')

    s0_host_id = await manager.get_host_id(servers[0].server_id)
    s1_host_id = await manager.get_host_id(servers[1].server_id)

    # Make sure servers[0] is the source node to move the tablet from
    if replica[0] != s0_host_id:
        servers.reverse()
        s0_host_id, s1_host_id = s1_host_id, s0_host_id

    dst_shard = 0

    return (servers, cql, s0_host_id, s1_host_id, replica, tablet_token, dst_shard, ks)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_streaming_rx_error_no_failed_message_with_fail_stream_plan(manager: ScyllaClusterManager):
    servers, cql, s0_host_id, s1_host_id, replica, tablet_token, dst_shard, ks = await get_two_servers_to_move_tablet(manager)

    await manager.api.enable_injection(servers[0].ip_addr, "stream_session_ignore_failed_message", one_shot=True)
    await manager.api.enable_injection(servers[1].ip_addr, "stream_session_ignore_failed_message", one_shot=True)
    await manager.api.enable_injection(servers[1].ip_addr, "stream_mutation_fragments_rx_error", one_shot=True)

    s1_log = await manager.server_open_log(servers[1].server_id)
    s1_mark = await s1_log.mark()

    migration_task = asyncio.create_task(
        manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, dst_shard, tablet_token, timeout=30))

    await s1_log.wait_for('stream_manager: Failed stream_session for stream_plan', from_mark=s1_mark)
    s1_mark = await s1_log.mark()

    await manager.api.disable_injection(servers[1].ip_addr, "stream_mutation_fragments_rx_error")

    logger.info("Waiting for migration to finish")
    await migration_task
    logger.info("Migration done")

    # Sanity test
    rows = await cql.run_async(f"SELECT pk from {ks}.test")
    assert len(list(rows)) == 1

    await cql.run_async(f"TRUNCATE {ks}.test")
    rows = await cql.run_async(f"SELECT pk from {ks}.test")
    assert len(list(rows)) == 0

    # Verify that there is no data resurrection
    rows = await cql.run_async(f"SELECT pk from {ks}.test")
    assert len(list(rows)) == 0

    # Verify that moving the tablet back works
    await manager.api.move_tablet(servers[0].ip_addr, ks, "test", s1_host_id, dst_shard, replica[0], replica[1], tablet_token)
    rows = await cql.run_async(f"SELECT pk from {ks}.test")
    assert len(list(rows)) == 0

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_streaming_rx_error_no_failed_message_no_fail_stream_plan_hang(manager: ScyllaClusterManager):
    servers, cql, s0_host_id, s1_host_id, replica, tablet_token, dst_shard, ks = await get_two_servers_to_move_tablet(manager)

    await manager.api.enable_injection(servers[0].ip_addr, "stream_session_ignore_failed_message", one_shot=True)
    await manager.api.enable_injection(servers[1].ip_addr, "stream_session_ignore_failed_message", one_shot=True)
    await manager.api.enable_injection(servers[1].ip_addr, "stream_mutation_fragments_rx_error", one_shot=True)

    await manager.api.enable_injection(servers[0].ip_addr, "stream_mutation_fragments_skip_fail_stream_plan", one_shot=True)
    await manager.api.enable_injection(servers[1].ip_addr, "stream_mutation_fragments_skip_fail_stream_plan", one_shot=True)

    s1_log = await manager.server_open_log(servers[1].server_id)
    s1_mark = await s1_log.mark()

    migration_task = asyncio.create_task(
        manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, dst_shard, tablet_token, timeout=10))

    try:
        logger.info("Waiting for migration to finish")
        await migration_task
        assert False # The move tablet is not supposed to finish
    except TimeoutError:
        logger.info("Migration timeout as expected")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_streaming_rx_error_with_failed_table_check(manager: ScyllaClusterManager):
    """
    When receiving STREAM_MUTATION_FRAGMENTS fails, the receiver checks whether
    the table was dropped, which needs a group0 barrier. A failure of that check
    (the node is shutting down, for example) must not turn the stream failure
    into an error of the respond phase: the stream failure is logged at its own
    level and the stream plan is failed as usual. Reproduces SCYLLADB-6010.
    """
    servers, cql, s0_host_id, s1_host_id, replica, tablet_token, dst_shard, ks = await get_two_servers_to_move_tablet(manager)

    await manager.api.set_logger_level(servers[1].ip_addr, "stream_session", "debug")
    await manager.api.enable_injection(servers[1].ip_addr, "stream_mutation_fragments_rx_error", one_shot=True)
    await manager.api.enable_injection(servers[1].ip_addr, "table_sync_and_check_fail", one_shot=True)

    s1_log = await manager.server_open_log(servers[1].server_id)
    s1_mark = await s1_log.mark()

    migration_task = asyncio.create_task(
        manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, dst_shard, tablet_token, timeout=60))

    await s1_log.wait_for('Failed to handle STREAM_MUTATION_FRAGMENTS', from_mark=s1_mark)

    await manager.api.disable_injection(servers[1].ip_addr, "stream_mutation_fragments_rx_error")

    logger.info("Waiting for migration to finish")
    await migration_task
    logger.info("Migration done")

    # The failure of the check is reported together with the stream failure.
    assert await s1_log.grep(r"Failed to handle STREAM_MUTATION_FRAGMENTS \(receive and distribute phase\) .*table_sync_and_check_fail.*stream_mutation_fragments_rx_error", from_mark=s1_mark)
    assert not await s1_log.grep(r"ERROR.*Failed to handle STREAM_MUTATION_FRAGMENTS \(respond phase\)", from_mark=s1_mark)

    rows = await cql.run_async(f"SELECT pk from {ks}.test")
    assert len(list(rows)) == 1

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_streaming_is_guarded_by_topology_guard(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_service=trace',
        '--logger-log-level', 'raft_topology=trace',
        '--enable-file-stream', 'false',
    ]
    servers = [await manager.server_add(cmdline=cmdline)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        servers.append(await manager.server_add(cmdline=cmdline))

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

        migration_task = asyncio.create_task(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, dst_shard, tablet_token))

        # Wait for the replica-side writer of streaming to reach a place where it already
        # received writes from the leaving replica but haven't applied them yet.
        # Once the writer reaches this place, it will wait for the message_injection() call below before proceeding.
        # The place we block the writer in should not hold to erm or topology_guard because that will block the migration
        # below and prevent test from proceeding.
        await manager.api.wait_for_injection_enter(servers[1].ip_addr, "stream_mutation_fragments")
        s1_mark = await s1_log.mark()

        # Should cause streaming to fail and be retried while leaving behind the replica-side writer.
        await manager.api.inject_disconnect(servers[0].ip_addr, servers[1].ip_addr)

        logger.info("Waiting for migration to finish")
        await migration_task
        logger.info("Migration done")

        # Sanity test
        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == 1

        await cql.run_async(f"TRUNCATE {ks}.test")
        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == 0

        # Release abandoned streaming
        await manager.api.message_injection(servers[1].ip_addr, "stream_mutation_fragments")
        await s1_log.wait_for('stream_mutation_fragments: done', from_mark=s1_mark)

        # Verify that there is no data resurrection
        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == 0

        # Verify that moving the tablet back works
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", s1_host_id, dst_shard, replica[0], replica[1], tablet_token)
        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == 0


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_table_dropped_during_streaming(manager: ScyllaClusterManager):
    """
    Verifies that load balancing recovers when table is dropped during streaming phase of tablet migration.
    Recovering means that state machine is not stuck and later migrations can proceed.
    """

    logger.info("Bootstrapping cluster")
    servers = [await manager.server_add()]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        await cql.run_async(f"CREATE TABLE {ks}.test2 (pk int PRIMARY KEY, c int);")

        servers.append(await manager.server_add())

        logger.info("Populating tables")
        key = 7 # Whatever
        value = 3 # Whatever
        tablet_token = 0 # Doesn't matter since there is one tablet
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({key}, {value})")
        await cql.run_async(f"INSERT INTO {ks}.test2 (pk, c) VALUES ({key}, {value})")
        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == 1
        rows = await cql.run_async(f"SELECT pk from {ks}.test2")
        assert len(list(rows)) == 1

        replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)

        await manager.api.enable_injection(servers[1].ip_addr, "stream_mutation_fragments", one_shot=True)
        s1_log = await manager.server_open_log(servers[1].server_id)
        s1_mark = await s1_log.mark()

        logger.info("Starting tablet migration")
        s1_host_id = await manager.get_host_id(servers[1].server_id)
        migration_task = asyncio.create_task(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, 0, tablet_token))

        # Wait for the replica-side writer of streaming to reach a place where it already
        # received writes from the leaving replica but haven't applied them yet.
        # Once the writer reaches this place, it will wait for the message_injection() call below before proceeding.
        # We want to drop the table while streaming is deep in the process, where it will attempt to apply writes
        # to the dropped table.
        await manager.api.wait_for_injection_enter(servers[1].ip_addr, "stream_mutation_fragments")

        # Streaming blocks table drop, so we can't wait here.
        drop_task = cql.run_async(f"DROP TABLE {ks}.test")

        # Release streaming as late as possible to increase probability of drop causing problems.
        await s1_log.wait_for('Dropping', from_mark=s1_mark)

        # Unblock streaming
        await manager.api.message_injection(servers[1].ip_addr, "stream_mutation_fragments")
        await drop_task

        logger.info("Waiting for migration to finish")
        try:
            await migration_task
        except HTTPError as e:
            assert 'Tablet map not found' in e.message

        logger.info("Verifying that moving the other tablet works")
        replica = await get_tablet_replica(manager, servers[0], ks, 'test2', tablet_token)
        s0_host_id = await manager.get_host_id(servers[0].server_id)
        assert replica[0] == s0_host_id
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test2", replica[0], replica[1], s1_host_id, 0, tablet_token)

        logger.info("Verifying tablet replica")
        replica = await get_tablet_replica(manager, servers[0], ks, 'test2', tablet_token)
        assert replica == (s1_host_id, 0)

async def test_tablet_cleanup(manager: ScyllaClusterManager):
    cmdline = ['--smp=2', '--commitlog-sync=batch']

    logger.info("Start first node")
    servers = [await manager.server_add(cmdline=cmdline)]
    await manager.disable_tablet_balancing()

    logger.info("Populate table")
    cql = manager.get_cql()
    n_tablets = 32
    n_partitions = 1000
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    await manager.servers_see_each_other(servers)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': {n_tablets}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY);")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk) VALUES ({k});") for k in range(1000)])

        logger.info("Start second node")
        servers.append(await manager.server_add())

        s0_host_id = await manager.get_host_id(servers[0].server_id)
        s1_host_id = await manager.get_host_id(servers[1].server_id)

        logger.info("Read system.tablets")
        tablet_replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'test')
        assert len(tablet_replicas) == n_tablets

        # Randomly select half of all tablets.
        sample = random.sample(tablet_replicas, n_tablets // 2)
        moved_tokens = [x.last_token for x in sample]
        moved_src = [x.replicas[0] for x in sample]
        moved_dst = [(s1_host_id, random.choice([0, 1])) for _ in sample]

        # Migrate the selected tablets to second node.
        logger.info("Migrate half of all tablets to second node")
        for t, s, d in zip(moved_tokens, moved_src, moved_dst):
            await manager.api.move_tablet(servers[0].ip_addr, ks, "test", *s, *d, t)

        # Sanity check. All data we inserted should be still there.
        assert n_partitions == (await cql.run_async(f"SELECT COUNT(*) FROM {ks}.test"))[0].count

        # Wipe data on second node.
        logger.info("Wipe data on second node")
        await manager.server_stop_gracefully(servers[1].server_id)
        await manager.server_wipe_sstables(servers[1].server_id, ks, "test")
        await manager.server_start(servers[1].server_id)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        await manager.servers_see_each_other(servers)
        partitions_after_loss = (await cql.run_async(f"SELECT COUNT(*) FROM {ks}.test"))[0].count
        assert partitions_after_loss < n_partitions

        # Migrate all tablets back to their original position.
        # Check that this doesn't resurrect cleaned data.
        logger.info("Migrate the migrated tablets back")
        for t, s, d in zip(moved_tokens, moved_dst, moved_src):
            await manager.api.move_tablet(servers[0].ip_addr, ks, "test", *s, *d, t)
        assert partitions_after_loss == (await cql.run_async(f"SELECT COUNT(*) FROM {ks}.test"))[0].count

        # Kill and restart first node.
        # Check that this doesn't resurrect cleaned data.
        logger.info("Brutally restart first node")
        await manager.server_stop(servers[0].server_id, convict=False)
        await manager.server_start(servers[0].server_id)
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        await manager.servers_see_each_other(servers)
        assert partitions_after_loss == (await cql.run_async(f"SELECT COUNT(*) FROM {ks}.test"))[0].count

        # Bonus: check that commitlog_cleanups doesn't have any garbage after restart.
        assert 0 == (await cql.run_async("SELECT COUNT(*) FROM system.commitlog_cleanups", host=hosts[0]))[0].count

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_cleanup_failure(manager: ScyllaClusterManager):
    cmdline = ['--smp=1']

    servers = [await manager.server_add(cmdline=cmdline)]

    # Disable load balancing, so that after the move_tablet API the load balancer does
    # not attempt to migrate the tablet back to the first node.
    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    n_tablets = 1
    n_partitions = 1000
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    await manager.servers_see_each_other(servers)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': {n_tablets}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY);")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk) VALUES ({k});") for k in range(n_partitions)])

        await inject_error_one_shot_on(manager, "tablet_cleanup_failure", servers)

        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()

        servers.append(await manager.server_add())

        tablet_token = 0
        replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
        s1_host_id = await manager.get_host_id(servers[1].server_id)
        dst_shard = 0
        migration_task = asyncio.create_task(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, dst_shard, tablet_token))

        logger.info("Waiting for injected cleanup failure...")
        await s0_log.wait_for('Cleanup failed for tablet', from_mark=s0_mark)

        logger.info("Waiting for cleanup success on retry...")
        await s0_log.wait_for(f'Cleaned up tablet .* of table {ks}.test successfully.', from_mark=s0_mark)

        logger.info("Waiting for cleanup success on retry...")
        await s0_log.wait_for('updating topology state: Finished tablet migration', from_mark=s0_mark)

        logger.info("Waiting for migration task...")
        await migration_task

        assert n_partitions == (await cql.run_async(f"SELECT COUNT(*) FROM {ks}.test"))[0].count

        node_workdir = await manager.server_get_workdir(servers[0].server_id)
        table_dir = glob.glob(os.path.join(node_workdir, "data", ks, "test-*"))[0]
        logger.info(f"Table dir: {table_dir}")
        logger.info("Guarantee source node of migration left no sstables undeleted")
        # The cleanup deletes the sstables, but their files are removed in the
        # background, once the last reference to each sstable is dropped.
        async def no_sstables_left():
            ssts = glob.glob(os.path.join(table_dir, "*-Data.db"))
            logger.info(f"Sstables left: {ssts}")
            return True if not ssts else None
        await wait_for(no_sstables_left, time.time() + 60)

async def test_tablet_resharding(manager: ScyllaClusterManager):
    cmdline = ['--smp=3']
    config = {'tablets_mode_for_new_keyspaces': 'enabled'}
    servers = await manager.servers_add(1, cmdline=cmdline)
    server = servers[0]

    logger.info("Populate table")
    cql = manager.get_cql()
    n_tablets = 32
    n_partitions = 1000
    ks = await create_new_test_keyspace(cql, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': {n_tablets}}}")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY);")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk) VALUES ({k});") for k in range(n_partitions)])

    await manager.server_stop_gracefully(server.server_id)
    await manager.server_update_cmdline(server.server_id, ['--smp=2'])

    await manager.server_start(
        server.server_id,
        expected_error="Detected a tablet with invalid replica shard, reducing shard count with tablet-enabled tables is not yet supported. Replace the node instead.")

@pytest.mark.parametrize("injection_error", ["foreach_compaction_group_wait", "major_compaction_wait"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_split(manager: ScyllaClusterManager, injection_error: str):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'table=debug',
        '--target-tablet-size-in-bytes', '1024',
    ]
    servers = [await manager.server_add(config={
        'tablet_load_stats_refresh_interval_in_seconds': 1
    }, cmdline=cmdline)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        # enough to trigger multiple splits with max size of 1024 bytes.
        keys = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        async def check():
            logger.info("Checking table")
            cql = manager.get_cql()
            rows = await cql.run_async(f"SELECT * FROM {ks}.test;")
            assert len(rows) == len(keys)
            for r in rows:
                assert r.c == r.pk

        await check()

        await manager.api.flush_keyspace(servers[0].ip_addr, ks)

        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        assert tablet_count == 1

        logger.info("Adding new server")
        servers.append(await manager.server_add(cmdline=cmdline))

        # Increases the chance of tablet migration concurrent with split
        await inject_error_one_shot_on(manager, "tablet_allocator_shuffle", servers)
        await inject_error_on(manager, "tablet_load_stats_refresh_before_rebalancing", servers)

        s1_log = await manager.server_open_log(servers[0].server_id)
        s1_mark = await s1_log.mark()

        await manager.api.enable_injection(servers[0].ip_addr, injection_error, one_shot=True)
        compaction_task = asyncio.create_task(manager.api.keyspace_compaction(servers[0].ip_addr, ks))
        await manager.api.wait_for_injection_enter(servers[0].ip_addr, injection_error)

        # Now there's a split and migration need, so they'll potentially run concurrently.
        await manager.enable_tablet_balancing()

        await check()
        time.sleep(5) # Give load balancer some time to do work

        await s1_log.wait_for('Detected tablet split for table', from_mark=s1_mark)

        await check()

        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        assert tablet_count > 1

        await manager.api.message_injection(servers[0].ip_addr, injection_error)
        await s1_log.wait_for(f"{injection_error}: released", from_mark=s1_mark)
        await compaction_task

# A node which is down invalidates the whole load stats collection, so no table has an average
# tablet size and none of them is put in a resize plan. That is right for a node which will answer
# again, and wrong for one which has been excluded, since excluding declares it gone for good and
# bans it from rejoining.
#
# What hides the difference most of the time is the coordinator falling back on the answer it
# collected from that node earlier. So kill the coordinator, which leaves the cluster with one that
# has nothing cached for the dead node - the state an operator reaches excludenode in - and check
# that the split goes through once the exclusion lands.
#
# Both moments at which the node can be lost are covered, because they differ in what being stuck
# costs. Before the decision is emitted, nothing is planned and the table merely keeps tablets which
# are larger than they should be. After it, the replicas have put every storage group of the table
# in split mode - two extra compaction groups apiece, which only applying the split takes back down
# - so a split which can never be finalized leaves them carrying that for good.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("split_in_flight", [False, True])
async def test_tablet_split_with_excluded_node(manager: ScyllaClusterManager, split_in_flight: bool):
    logger.info("Bootstrapping cluster")
    cmdline = ['--logger-log-level', 'storage_service=debug']
    servers = await manager.servers_add(3, config={'tablet_load_stats_refresh_interval_in_seconds': 1},
                                        cmdline=cmdline, auto_rack_dc='dc1')
    cql = manager.get_cql()
    host_ids = await asyncio.gather(*[manager.get_host_id(s.server_id) for s in servers])
    injection = 'tablet_resize_finalization_postpone'

    async with new_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
            " AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        keys = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])
        for s in servers:
            await manager.api.flush_keyspace(s.ip_addr, ks)

        coordinator_host_id = await get_topology_coordinator(manager)
        victim = [s for s, hid in zip(servers, host_ids) if str(hid) == str(coordinator_host_id)][0]
        victim_host_id = [hid for s, hid in zip(servers, host_ids) if s.server_id == victim.server_id][0]
        survivors = [s for s in servers if s.server_id != victim.server_id]
        logs = [await manager.server_open_log(s.server_id) for s in survivors]
        marks = [await log.mark() for log in logs]

        if split_in_flight:
            # Holds the finalization alone, so the decision is emitted and the replicas do their
            # split work for it before the kill lands.
            for s in servers:
                await manager.api.enable_injection(s.ip_addr, injection, one_shot=False)
        else:
            # Holds the whole balancer, so its first look at the table is the one which already has
            # to plan around the excluded node.
            await manager.disable_tablet_balancing()

        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")

        if split_in_flight:
            for log, mark in zip(logs, marks):
                await log.wait_for("are split ready", from_mark=mark)

        logger.info(f"Killing the topology coordinator {victim.server_id}")
        await manager.server_stop(victim.server_id, convict=True)
        for s in survivors:
            await manager.server_not_sees_other_server(s.ip_addr, victim.ip_addr)

        async def surviving_coordinator():
            try:
                hid = await get_topology_coordinator(manager)
            except Exception as e:
                logger.info(f"Still no coordinator to ask: {e}")
                return None
            return hid if str(hid) != str(victim_host_id) else None
        await wait_for(surviving_coordinator, time.time() + 120)

        # Let the balancer run again. It still cannot get anywhere, since the node it is missing
        # stats for is only dead so far, not excluded.
        if split_in_flight:
            for s in survivors:
                await manager.api.disable_injection(s.ip_addr, injection)
        else:
            await manager.enable_tablet_balancing()
        assert await get_tablet_count(manager, survivors[0], ks, 'test') == 1

        logger.info(f"Excluding {victim.server_id}")
        await manager.api.exclude_node(survivors[0].ip_addr, [victim_host_id])

        async def split_done():
            return True if await get_tablet_count(manager, survivors[0], ks, 'test') == 2 else None
        await wait_for(split_done, time.time() + 300)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_correctness_of_tablet_split_finalization_after_restart(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'table=debug',
        '--target-tablet-size-in-bytes', '1024',
    ]
    servers = [await manager.server_add(config={
        'tablet_load_stats_refresh_interval_in_seconds': 1
    }, cmdline=cmdline)]

    await manager.disable_tablet_balancing()

    servers.append(await manager.server_add(config={
        'error_injections_at_startup': ['delay_split_compaction']
    }, cmdline=cmdline))

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH compaction = {{'class': 'NullCompactionStrategy'}};")

        # enough to trigger multiple splits with max size of 1024 bytes.
        keys = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        async def check():
            logger.info("Checking table")
            cql = manager.get_cql()
            rows = await cql.run_async(f"SELECT * FROM {ks}.test;")
            assert len(rows) == len(keys)
            for r in rows:
                assert r.c == r.pk

        await check()

        for server in servers:
            await manager.api.flush_keyspace(server.ip_addr, ks)

        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        assert tablet_count == 2

        await manager.api.enable_injection(servers[0].ip_addr, "tablet_load_stats_refresh_before_rebalancing", one_shot=False)

        s1_log = await manager.server_open_log(servers[0].server_id)
        s1_mark = await s1_log.mark()

        await manager.api.enable_injection(servers[0].ip_addr, "tablet_split_finalization_postpone", one_shot=False)
        await manager.enable_tablet_balancing()

        await s1_log.wait_for('Finalizing resize decision for table', from_mark=s1_mark)

        # Delays refresh of tablet stats, so balancer works with whichever it got last.
        await manager.api.disable_injection(servers[0].ip_addr, "tablet_load_stats_refresh_before_rebalancing")
        await manager.server_update_config(servers[0].server_id, 'tablet_load_stats_refresh_interval_in_seconds', 60)
        time.sleep(1)
        await manager.disable_tablet_balancing()

        await manager.server_stop_gracefully(servers[1].server_id)
        await manager.server_start(servers[1].server_id)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        await manager.servers_see_each_other(servers)

        await manager.api.disable_injection(servers[0].ip_addr, "tablet_split_finalization_postpone")
        await manager.enable_tablet_balancing()

        await s1_log.wait_for('Detected tablet split for table', from_mark=s1_mark)

        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        assert tablet_count > 2

        await check()

@pytest.mark.parametrize("injection_error", ["foreach_compaction_group_wait", "major_compaction_wait"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_concurrent_tablet_migration_and_major(manager: ScyllaClusterManager, injection_error):
    logger.info("Bootstrapping cluster")
    cmdline = []
    servers = [await manager.server_add(cmdline=cmdline)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        keys = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        async def check():
            logger.info("Checking table")
            cql = manager.get_cql()
            rows = await cql.run_async(f"SELECT * FROM {ks}.test;")
            assert len(rows) == len(keys)
            for r in rows:
                assert r.c == r.pk

        await check()

        await manager.api.flush_keyspace(servers[0].ip_addr, ks)

        logger.info("Adding new server")
        servers.append(await manager.server_add(cmdline=cmdline))
        s1_host_id = await manager.get_host_id(servers[1].server_id)

        s1_log = await manager.server_open_log(servers[0].server_id)
        s1_mark = await s1_log.mark()

        await manager.api.enable_injection(servers[0].ip_addr, injection_error, one_shot=True)
        logger.info("Started major compaction")
        compaction_task = asyncio.create_task(manager.api.keyspace_compaction(servers[0].ip_addr, ks))
        await manager.api.wait_for_injection_enter(servers[0].ip_addr, injection_error)

        tablet_replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'test')

        t = tablet_replicas[0]
        logger.info("Migrating tablet")
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", *t.replicas[0], *(s1_host_id, 0), t.last_token)

        await manager.api.message_injection(servers[0].ip_addr, injection_error)
        await s1_log.wait_for(f"{injection_error}: released", from_mark=s1_mark)
        await compaction_task

        if injection_error == "major_compaction_wait":
            logger.info("Check that major was successfully aborted on migration")
            await s1_log.wait_for(f"Compaction for {ks}/test was stopped due to: tablet cleanup", from_mark=s1_mark)

        await check()

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_concurrent_table_drop_and_major(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    injection_error = "major_compaction_wait"
    cmdline = ['--logger-log-level', 'compaction_manager=debug',]
    servers = [await manager.server_add(cmdline=cmdline)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        keys = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        await manager.api.flush_keyspace(servers[0].ip_addr, ks)

        s1_log = await manager.server_open_log(servers[0].server_id)
        s1_mark = await s1_log.mark()

        await manager.api.enable_injection(servers[0].ip_addr, injection_error, one_shot=True)
        logger.info("Started major compaction")
        compaction_task = asyncio.create_task(manager.api.keyspace_compaction(servers[0].ip_addr, ks))
        await manager.api.wait_for_injection_enter(servers[0].ip_addr, injection_error)

        logger.info("Dropping table")
        await cql.run_async(f"DROP TABLE {ks}.test")

        await manager.api.message_injection(servers[0].ip_addr, injection_error)
        await s1_log.wait_for(f"{injection_error}: released", from_mark=s1_mark)
        await compaction_task

        if injection_error == "major_compaction_wait":
            logger.info("Check that major was successfully aborted on migration")
            await s1_log.wait_for(f"ongoing compactions for table {ks}.test .* due to table removal", from_mark=s1_mark)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_leaves_cleanup_stage_during_major_compaction(manager: ScyllaClusterManager):
    """Reproducer for SCYLLADB-3758: tablet migration stuck in stage=cleanup.

    table::parallel_foreach_compaction_group_view() holds one
    compaction_group::_async_gate holder across a major compaction of each of
    compaction_group::all_views() (three of them), run sequentially. Tablet cleanup goes
    compaction_group::stop(), which aborts the tasks registered at that instant and only
    then waits on that gate. Since perform_major_compaction() passes
    throw_if_stopping::no, the abort surfaces as a successful return, so the iteration
    just advances to the next view and registers a fresh major compaction that the abort
    loop has already walked past -- the gate never drains and the tablet never leaves
    stage=cleanup.

    In production the wait is unbounded rather than infinite: each per-view major
    acquires the shard-wide single-unit _maintenance_ops_sem before checking
    can_proceed(), so it queues behind every other tablet's major on the shard. The
    injection below stands in for that queue.

    Unlike test_concurrent_tablet_migration_and_major above, the injection is *not*
    one-shot: with one_shot=True only the first view parks, views two and three finish
    immediately and the gate holder is released, which is why that test passes even
    without the fix.
    """
    src = await manager.server_add()
    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                                          " AND tablets = {'initial': 1}") as ks:
        # Created directly rather than with new_test_table(), whose finally-block DROPs the
        # table unconditionally. On the failing path this test deliberately leaves a tablet
        # stuck mid-migration, and that DROP then blocks behind it until the driver's client
        # timeout, masking the failure with cassandra.OperationTimedOut. new_test_keyspace()
        # is fine: it skips its DROP when the body raises.
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, t text);")

        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, t) VALUES ({k}, '{k}');") for k in range(256)])
        # Give the major compaction something to do, so it really reaches do_run().
        await manager.api.flush_keyspace(src.ip_addr, ks)

        dst = await manager.server_add()
        dst_host_id = await manager.get_host_id(dst.server_id)

        src_log = await manager.server_open_log(src.server_id)
        src_mark = await src_log.mark()

        await manager.api.enable_injection(src.ip_addr, "major_compaction_wait", one_shot=False)

        logger.info("Starting table-wide major compaction")
        compaction = asyncio.create_task(manager.api.keyspace_compaction(src.ip_addr, ks))
        await manager.api.wait_for_injection_enter(src.ip_addr, "major_compaction_wait")

        replicas = await get_all_tablet_replicas(manager, src, ks, 'test')
        assert len(replicas) == 1, f"expected a single tablet, got {len(replicas)}"
        tablet = replicas[0]

        logger.info("Migrating the tablet away, which puts it into stage=cleanup")
        migration = asyncio.create_task(manager.api.move_tablet(
            src.ip_addr, ks, 'test',
            *tablet.replicas[0], dst_host_id, 0, tablet.last_token))

        # Confirm the source really entered tablet cleanup, so that a timeout below can
        # only mean "stuck in cleanup" and not a stall in an earlier stage such as
        # streaming. This line is emitted by cleanup's own abort of the parked major.
        # Note the slash: compaction_stopped_exception formats "<ks>/<table>".
        await src_log.wait_for(f"Compaction for {ks}/test was stopped due to: tablet cleanup",
                               from_mark=src_mark)
        logger.info("Tablet reached stage=cleanup on the source")

        # move_tablet returns only once the migration has left stage=cleanup.
        await asyncio.wait_for(migration, timeout=30)
        await asyncio.wait_for(compaction, timeout=30)

async def assert_tablet_count_metric_value_for_shards(manager: ScyllaClusterManager, server: ServerInfo, expected_count_per_shard: list[int]):
    tablet_count_metric_name = "scylla_tablets_count"
    metrics = await manager.metrics.query(server.ip_addr)
    for shard_id in range(0, len(expected_count_per_shard)):
        expected_tablet_count = expected_count_per_shard[shard_id]
        tablet_count = metrics.get(tablet_count_metric_name, {'shard':str(shard_id)})
        assert int(tablet_count) == expected_tablet_count

async def get_tablet_tokens_from_host_on_shard(manager: ScyllaClusterManager, server: ServerInfo, keyspace_name: str, table_name: str, shard: int) -> list[int]:
    host = await manager.get_host_id(server.server_id)
    table_tablets = await get_all_tablet_replicas(manager, server, keyspace_name, table_name)
    tokens = []
    for tablet_replica in table_tablets:
        for host_id, shard_id in tablet_replica.replicas:
            if host_id == host and shard_id == shard:
                tokens.append(tablet_replica.last_token)
    return tokens

async def get_tablet_count_per_shard_for_host(manager: ScyllaClusterManager, server: ServerInfo, full_tables: dict[str, list[str]], shards_count: int = 2) -> list[int]:
    dict_result = await get_tablet_count_per_shard_for_hosts(manager, [server], full_tables, shards_count)
    return dict_result[server.server_id]

async def get_tablet_count_per_shard_for_hosts(manager: ScyllaClusterManager, servers: Iterable[ServerInfo], full_tables: dict[str, list[str]], shards_per_node: int = 2) -> dict[ServerNum, list[int]]:
    result = dict[ServerNum, list[int]]()
    hosts = dict[HostID, ServerNum]()
    server1 = None

    for server in servers:
        if not server1:
            server1 = server
        result[server.server_id] = [0] * shards_per_node
        hosts[await manager.get_host_id(server.server_id)] = server.server_id

    for keyspace, tables in full_tables.items():
        for table in tables:
            table_tablets = await get_all_tablet_replicas(manager, server1, keyspace, table)
            for tablet_replica in table_tablets:
                for host_id, shard_id in tablet_replica.replicas:
                    if host_id in hosts:
                        result[hosts[host_id]][shard_id] += 1

    return result

def get_shard_that_has_tablets(tablet_count_per_shard: list[int]) -> int:
    for shard_id in range(0, len(tablet_count_per_shard)):
        if tablet_count_per_shard[shard_id] > 0:
            return shard_id
    return -1

async def test_tablet_count_metric_per_shard(manager: ScyllaClusterManager):
    # Given two running servers
    shards_count = 4
    cmdline = ['--smp=4']
    servers = await manager.servers_add(2, cmdline=cmdline)

    # And given disabled load balancing
    await manager.disable_tablet_balancing()

    # When two tables are created
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.mytable1 (col1 timestamp, col2 text, col3 blob, PRIMARY KEY (col1));")
        await cql.run_async(f"CREATE TABLE {ks}.mytable2 (col1 timestamp, col2 text, col3 blob, PRIMARY KEY (col1));")

        # Then tablet count metric for each shard depicts the actual state
        tables = { ks: ["mytable1", "mytable2"] }
        expected_count_per_shard_for_host_0 = await get_tablet_count_per_shard_for_host(manager, servers[0], tables, shards_count)
        await assert_tablet_count_metric_value_for_shards(manager, servers[0], expected_count_per_shard_for_host_0)

        expected_count_per_shard_for_host_1 = await get_tablet_count_per_shard_for_host(manager, servers[1], tables, shards_count)
        await assert_tablet_count_metric_value_for_shards(manager, servers[1], expected_count_per_shard_for_host_1)

        # When third table is created
        await cql.run_async(f"CREATE TABLE {ks}.mytable3 (col1 timestamp, col2 text, col3 blob, PRIMARY KEY (col1));")

        # Then tablet count metric for each shard depicts the actual state
        tables = { ks: ["mytable1", "mytable2", "mytable3"] }
        expected_count_per_shard_for_host_0 = await get_tablet_count_per_shard_for_host(manager, servers[0], tables, shards_count)
        await assert_tablet_count_metric_value_for_shards(manager, servers[0], expected_count_per_shard_for_host_0)

        expected_count_per_shard_for_host_1 = await get_tablet_count_per_shard_for_host(manager, servers[1], tables, shards_count)
        await assert_tablet_count_metric_value_for_shards(manager, servers[1], expected_count_per_shard_for_host_1)

        # When one of tables is dropped
        await cql.run_async(f"DROP TABLE {ks}.mytable2;")

        # Then tablet count metric for each shard depicts the actual state
        tables = { ks: ["mytable1", "mytable3"] }
        expected_count_per_shard_for_host_0 = await get_tablet_count_per_shard_for_host(manager, servers[0], tables, shards_count)
        await assert_tablet_count_metric_value_for_shards(manager, servers[0], expected_count_per_shard_for_host_0)

        expected_count_per_shard_for_host_1 = await get_tablet_count_per_shard_for_host(manager, servers[1], tables, shards_count)
        await assert_tablet_count_metric_value_for_shards(manager, servers[1], expected_count_per_shard_for_host_1)

        # And when moving tablets from one shard of src_host to (dest_host, shard_3)
        shard_id_to_move = get_shard_that_has_tablets(expected_count_per_shard_for_host_0)
        if shard_id_to_move != -1:
            src_server = servers[0]
            dest_server = servers[1]
            src_expected_count_per_shard = expected_count_per_shard_for_host_0
            dest_expected_count_per_shard = expected_count_per_shard_for_host_1
        else:
            shard_id_to_move = get_shard_that_has_tablets(expected_count_per_shard_for_host_1)
            src_server = servers[1]
            dest_server = servers[0]
            src_expected_count_per_shard = expected_count_per_shard_for_host_1
            dest_expected_count_per_shard = expected_count_per_shard_for_host_0


        tokens_on_shard_to_move = {
            "mytable1" : await get_tablet_tokens_from_host_on_shard(manager, src_server, ks, "mytable1", shard_id_to_move),
            "mytable3" : await get_tablet_tokens_from_host_on_shard(manager, src_server, ks, "mytable3", shard_id_to_move)
        }

        count_of_tokens_on_src_shard_to_move = len(tokens_on_shard_to_move["mytable1"]) + len(tokens_on_shard_to_move["mytable3"])
        assert count_of_tokens_on_src_shard_to_move > 0

        src_host_id = await manager.get_host_id(src_server.server_id)
        dest_host_id = await manager.get_host_id(dest_server.server_id)
        for table_name, tokens in tokens_on_shard_to_move.items():
            for token in tokens:
                await manager.api.move_tablet(node_ip=src_server.ip_addr, ks=ks, table=table_name, src_host=src_host_id, src_shard=shard_id_to_move, dst_host=dest_host_id, dst_shard=3, token=token)

        # And when ensuring that local tablet metadata on the queried node reflects the finalized tablet movement
        await read_barrier(manager.api, servers[0].ip_addr)
        await read_barrier(manager.api, servers[1].ip_addr)

        # Then tablet count metric is adjusted to depict that situation on src_host - all tablets from selected shard have been moved
        src_expected_count_per_shard[shard_id_to_move] = 0
        await assert_tablet_count_metric_value_for_shards(manager, src_server, src_expected_count_per_shard)

        # And then tablet count metric is increased on dest_host - tablets have been moved to shard_3
        dest_expected_count_per_shard[3] += count_of_tokens_on_src_shard_to_move
        await assert_tablet_count_metric_value_for_shards(manager, dest_server, dest_expected_count_per_shard)

@pytest.mark.parametrize("primary_replica_only", [False, True])
async def test_tablet_load_and_stream(manager: ScyllaClusterManager, primary_replica_only):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'table=debug',
        '--smp', '1',
    ]
    servers = [await manager.server_add(cmdline=cmdline)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()

    async def create_table(tablet_count : int) -> str:
        # Creates multiple tablets in the same shard
        ks_name = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}" \
                            f" AND tablets = {{ 'initial': {tablet_count} }};")
        await cql.run_async(f"CREATE TABLE {ks_name}.test (pk int PRIMARY KEY, c int);")
        return ks_name

    ks = await create_table(5) # 5 is rounded up to next power-of-two

    # Populate tablets
    keys = range(256)
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

    async def check(ks_name: str):
        logger.info("Checking table")
        cql = manager.get_cql()
        rows = await cql.run_async(f"SELECT * FROM {ks_name}.test BYPASS CACHE;")
        assert len(rows) == len(keys)
        for r in rows:
            assert r.c == r.pk

    await manager.api.flush_keyspace(servers[0].ip_addr, ks)
    await check(ks)

    node_workdir = await manager.server_get_workdir(servers[0].server_id)

    ks2 = await create_table(16)

    cql = await safe_server_stop_gracefully(manager, servers[0].server_id)

    table_dir = glob.glob(os.path.join(node_workdir, "data", ks, "test-*"))[0]
    logger.info(f"Table dir: {table_dir}")

    dst_table_dir = glob.glob(os.path.join(node_workdir, "data", ks2, "test-*"))[0]
    logger.info(f"Dst table dir: {dst_table_dir}")

    def move_sstables_to_upload(table_dir: str, dst_table_dir: str):
        logger.info("Moving sstables to upload dir of destination table")
        table_upload_dir = os.path.join(dst_table_dir, "upload")
        moved_files = []
        for sst in glob.glob(os.path.join(table_dir, "*-Data.db")):
            for src_path in glob.glob(os.path.join(table_dir, sst.removesuffix("-Data.db") + "*")):
                dst_path = os.path.join(table_upload_dir, os.path.basename(src_path))
                logger.info(f"Moving sstable file {src_path} to {dst_path}")
                os.rename(src_path, dst_path)
                moved_files.append(dst_path)
        return moved_files

    moved_sstable_files = move_sstables_to_upload(table_dir, dst_table_dir)

    await manager.server_start(servers[0].server_id)
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    rows = await cql.run_async(f"SELECT * FROM {ks}.test BYPASS CACHE;")
    assert len(rows) == 0

    await manager.disable_tablet_balancing()

    logger.info("Adding new server")
    servers.append(await manager.server_add(cmdline=cmdline))

    # Trigger concurrent migration and load-and-stream

    await manager.enable_tablet_balancing()

    await manager.api.load_new_sstables(servers[0].ip_addr, ks2, "test", primary_replica_only)

    time.sleep(1)

    await check(ks2)

    logger.info("Checking that streamed SSTables are deleted from upload directory")
    remaining_files = []
    for file_path in moved_sstable_files:
        if os.path.exists(file_path):
            logger.info(f"SSTable file still exists: {file_path}")
            remaining_files.append(file_path)

    if remaining_files:
        raise AssertionError(f"SSTable files were not deleted after load_and_stream: {remaining_files}")

    logger.info("All SSTable files successfully deleted after streaming")

    await asyncio.gather(*[cql.run_async(f"drop keyspace {i}") for i in [ks, ks2]])

async def test_storage_service_api_uneven_ownership_keyspace_and_table_params_used(manager: ScyllaClusterManager):
    # Given two running servers
    shards_count = 4
    cmdline = ['--smp=4']
    servers = await manager.servers_add(2, cmdline=cmdline)

    # When table is created with initial tablets set to 1
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.mytable1 (col1 timestamp, col2 text, col3 blob, PRIMARY KEY (col1));")

        # And when ownership for this table is queried
        actual_ownerships = await manager.api.get_ownership(servers[0].ip_addr, ks, "mytable1")

        # Then ensure that returned ownerships is 0.0 and 1.0 (which node gets 0.0 and 1.0 is unspecified)
        expected_ips = {servers[0].ip_addr, servers[1].ip_addr}
        expected_ownerships = [0.0, 1.0]
        delta = 0.0001
        already_verified = set()

        sorted_actual_ownerships = sorted(actual_ownerships, key=lambda e: e["value"])
        assert len(sorted_actual_ownerships) == len(expected_ownerships)

        for i in range(0, len(sorted_actual_ownerships)):
            entry = sorted_actual_ownerships[i]
            actual_ip = entry["key"]
            actual_ownership = float(entry["value"])

            assert actual_ip in expected_ips
            assert actual_ip not in already_verified
            assert actual_ownership == pytest.approx(expected_ownerships[i], abs=delta)

            already_verified.add(actual_ip)

async def test_tablet_storage_freeing(manager: ScyllaClusterManager):
    logger.info("Start first node")
    servers = [await manager.server_add()]
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    logger.info("Create a table with two tablets and populate it with a moderate amount of data.")
    n_tablets = 2
    n_partitions = 1000
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': {n_tablets}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH compression = {{'sstable_compression': ''}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, v) VALUES (?, ?);")
        payload = "a"*10000

        max_concurrency = 100
        for batch in itertools.batched(range(n_partitions), max_concurrency):
            await asyncio.gather(*[cql.run_async(insert_stmt, [k, payload]) for k in batch])
        await manager.api.keyspace_flush(servers[0].ip_addr, ks)

        logger.info("Start second node.")
        servers.append(await manager.server_add())
        s1_host_id = await manager.get_host_id(servers[1].server_id)

        logger.info("Check the table's disk usage on first node.")
        size_before = await manager.server_get_sstables_disk_usage(servers[0].server_id, ks, "test")
        assert size_before > n_partitions * len(payload)

        logger.info("Read system.tablets.")
        tablet_replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'test')
        assert len(tablet_replicas) == n_tablets

        logger.info("Migrate one of the two tablets from the first node to the second node.")
        t = tablet_replicas[0]
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", *t.replicas[0], *(s1_host_id, 0), t.last_token)

        logger.info("Verify that the table's disk usage on first node shrunk by about half.")
        size_after = await manager.server_get_sstables_disk_usage(servers[0].server_id, ks, "test")
        assert size_before * 0.33 < size_after < size_before * 0.66

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_schema_change_during_cleanup(manager: ScyllaClusterManager):
    logger.info("Start first node")
    servers = [await manager.server_add()]
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        logger.info("Populating table")

        keys = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        s1_log = await manager.server_open_log(servers[0].server_id)
        s1_mark = await s1_log.mark()

        logger.info("Start second node.")
        servers.append(await manager.server_add())
        s1_host_id = await manager.get_host_id(servers[1].server_id)

        await inject_error_on(manager, "delay_tablet_compaction_groups_cleanup", servers)

        logger.info("Read system.tablets.")
        tablet_replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'test')
        assert len(tablet_replicas) == 1

        logger.info("Migrating one tablet to another node.")
        t = tablet_replicas[0]
        migration_task = asyncio.create_task(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", *t.replicas[0], *(s1_host_id, 0), t.last_token))

        logger.info("Waiting for log")
        await s1_log.wait_for('Initiating tablet cleanup of', from_mark=s1_mark, timeout=120)
        time.sleep(1)
        await cql.run_async(f"ALTER TABLE {ks}.test WITH gc_grace_seconds = 0;")
        await migration_task

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tombstone_gc_correctness_during_tablet_split(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'table=debug',
        '--target-tablet-size-in-bytes', '5000',
    ]
    servers = [await manager.server_add(config={
        'tablet_load_stats_refresh_interval_in_seconds': 1
    }, cmdline=cmdline)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH gc_grace_seconds=0;")

        await manager.api.disable_autocompaction(servers[0].ip_addr, ks)

        keys = range(100)

        logger.info("Generating sstable with shadowed data")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])
        await manager.api.flush_keyspace(servers[0].ip_addr, ks)

        logger.info("Generating another sstable with tombstones")
        await asyncio.gather(*[cql.run_async(f"DELETE FROM {ks}.test WHERE pk={k};") for k in keys])
        await manager.api.flush_keyspace(servers[0].ip_addr, ks)

        async def assert_empty_table():
            cql = manager.get_cql()
            rows = await cql.run_async(f"SELECT * FROM {ks}.test BYPASS CACHE;")
            assert len(rows) == 0

        await assert_empty_table()

        await manager.api.flush_keyspace(servers[0].ip_addr, ks)

        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        assert tablet_count == 1

        await manager.api.enable_injection(servers[0].ip_addr, "tablet_load_stats_refresh_before_rebalancing", one_shot=False)
        await manager.api.enable_injection(servers[0].ip_addr, "tablet_split_finalization_postpone", one_shot=False)

        s1_log = await manager.server_open_log(servers[0].server_id)
        s1_mark = await s1_log.mark()

        # Waits for tombstones to be expired.
        time.sleep(1)

        await manager.api.enable_injection(servers[0].ip_addr, "split_sstable_rewrite", one_shot=False)

        logger.info("Enable balancing so split will be emitted")
        await manager.enable_tablet_balancing()

        logger.info("Waits for split of sstable containing expired tombstones")
        await manager.api.wait_for_injection_enter(servers[0].ip_addr, "split_sstable_rewrite")
        s1_mark = await s1_log.mark()
        await manager.api.message_injection(servers[0].ip_addr, "split_sstable_rewrite")
        await s1_log.wait_for(f"split_sstable_rewrite: released", from_mark=s1_mark)

        logger.info("Pause split of sstable containing deleted data")
        await manager.api.wait_for_injection_enter(servers[0].ip_addr, "split_sstable_rewrite", threshold=2)
        s1_mark = await s1_log.mark()

        logger.info("Force compaction of split sstable containing expired tombstone")
        # The forced compaction can empty the tablet (gc_grace_seconds=0 purges the
        # co-located inserts and their tombstones) while the split is in flight. An empty
        # tablet drives avg_tablet_size to 0, which would otherwise make the load balancer
        # revoke the already split-ready split instead of finalizing it. Suppress that
        # cancellation so the split finalizes.
        await manager.api.enable_injection(servers[0].ip_addr, "resize_cancellation", one_shot=False, parameters={"value": "skip"})

        await manager.api.stop_compaction(servers[0].ip_addr, "SPLIT")
        compaction_task = asyncio.create_task(manager.api.keyspace_compaction(servers[0].ip_addr, ks))

        await manager.api.disable_injection(servers[0].ip_addr, "split_sstable_rewrite")
        await s1_log.wait_for(f"split_sstable_rewrite: released", from_mark=s1_mark)
        await compaction_task

        await manager.api.disable_injection(servers[0].ip_addr, "tablet_split_finalization_postpone")
        await s1_log.wait_for('Detected tablet split for table', from_mark=s1_mark)

        tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
        assert tablet_count > 1

        logger.info("Verify data is not resurrected")
        await assert_empty_table()

async def create_cluster(manager: ScyllaClusterManager, num_dcs: int, num_racks: int, nodes_per_rack: int, config: dict[str, Any] = None) -> dict[ServerNum, ServerInfo]:
    logger.debug(f"Creating cluster: num_dcs={num_dcs} num_racks={num_racks} nodes_per_rack={nodes_per_rack}")
    servers: dict[ServerNum, ServerInfo] = dict()
    for dc in range(1, num_dcs + 1):
        for rack in range(1, num_racks + 1):
            rack_servers = await manager.servers_add(nodes_per_rack, config=config, property_file={"dc": f"dc{dc}", "rack": f"rack{rack}"})
            for s in rack_servers:
                servers[s.server_id] = s
    logger.debug(f"Created servers={list(servers.values())}")
    return servers


class Context:
    def __init__(self, ks: str, table: str, rf: int, initial_tablets: int, num_keys: int):
        self.ks = ks
        self.table = table
        self.rf = rf
        self.initial_tablets = initial_tablets
        self.num_keys = num_keys


@asynccontextmanager
async def create_and_populate_table(manager: ScyllaClusterManager, rf: int = 3, initial_tablets: int = 64, num_keys: int = 0):
    ks = ""
    table = unique_name()
    if not num_keys:
        num_keys = initial_tablets * 4

    logger.info(f"Creating table and populating data {ks}.{table}: rf={rf} initial_tablets={initial_tablets} num_keys={num_keys}")

    cql = manager.get_cql()
    try:
        ks = await create_new_test_keyspace(cql, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} AND tablets = {{'initial': {initial_tablets}}}")
        await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int PRIMARY KEY, c int)")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.{table} (pk, c) VALUES ({k}, 1);") for k in range(num_keys)])
        yield Context(ks, table, rf, initial_tablets, num_keys)
    finally:
        await cql.run_async(f"DROP KEYSPACE {ks}")


def get_expected_replicas_per_server(live_servers: Iterable[ServerInfo], dead_servers: Iterable[ServerInfo], initial_tablets: int, rf: int) -> dict[ServerNum, float]:
    total_replicas = initial_tablets * rf
    nodes_per_rack: defaultdict[str, set[ServerNum]] = defaultdict(set)
    for s in live_servers:
        nodes_per_rack[s.rack].add(s.server_id)
    replicas_per_rack = total_replicas / len(nodes_per_rack.keys())
    result: dict[ServerNum, float] = dict()
    for rack_servers in nodes_per_rack.values():
        replicas_per_node = replicas_per_rack / len(rack_servers)
        for id in rack_servers:
            result[id] = replicas_per_node
    for s in dead_servers:
        result[s.server_id] = 0
    return result


def verify_replicas_per_server(desc: str, expected_replicas_per_server: dict[ServerNum, float], tablet_count: dict[ServerNum, list[int]], initial_tablets: int, rf: int, shards_per_node: int = 2):
    logger.debug(f"{desc}: expected_replicas_per_server={expected_replicas_per_server} tablet_count={tablet_count}")
    total = 0
    for server_id, host_replicas in tablet_count.items():
        expected_replicas_per_shard = expected_replicas_per_server[server_id] / shards_per_node
        for i in host_replicas:
            total += i
            assert abs(i - expected_replicas_per_shard) <= 1
    assert total == initial_tablets * rf


async def test_decommission_rack_basic(manager: ScyllaClusterManager):
    """
    Test decommissioning of all nodes in a rack
    when there are enough remaining racks to satisfy
    the replication factor.
    """
    logger.info("Bootstrapping multi-rack cluster")
    num_racks = 3
    nodes_per_rack = 2
    rf = num_racks - 1

    # We need to disable this option to be able to create a keyspace. This can be ditched
    # once we've implemented scylladb/scylladb#23426 and we can add new racks with the option enabled.
    # Then we can create `rf` nodes, create the keyspace, and add another node.
    config = {"rf_rack_valid_keyspaces": False}

    all_servers = await create_cluster(manager, 1, num_racks, nodes_per_rack, config)
    async with create_and_populate_table(manager, rf=rf) as ctx:
        logger.info("Verify tablet replicas distribution")
        tables = {ctx.ks: [ctx.table]}
        expected_replicas_per_server = get_expected_replicas_per_server(all_servers.values(), [], ctx.initial_tablets, ctx.rf)
        tablet_count = await get_tablet_count_per_shard_for_hosts(manager, all_servers.values(), tables)
        verify_replicas_per_server("Before decommission", expected_replicas_per_server, tablet_count, ctx.initial_tablets, ctx.rf)

        decommision_rack = f"rack{num_racks}"
        logger.debug(f"Decommissioning rack={decommision_rack}")
        live_servers: dict[ServerNum, ServerInfo] = dict()
        dead_servers: dict[ServerNum, ServerInfo] = dict()
        for id, s in all_servers.items():
            if s.rack == decommision_rack:
                logger.debug(f"Decommissioning server={s}")
                await manager.decommission_node(s.server_id)
                dead_servers[id] = s
            else:
                live_servers[id] = s

        logger.info("Verify tablet replicas distribution")
        expected_replicas_per_server = get_expected_replicas_per_server(live_servers.values(), dead_servers.values(), ctx.initial_tablets, ctx.rf)
        tablet_count = await get_tablet_count_per_shard_for_hosts(manager, live_servers.values(), tables)
        verify_replicas_per_server("After decommission", expected_replicas_per_server, tablet_count, ctx.initial_tablets, ctx.rf)

async def test_decommission_rack_after_adding_new_rack(manager: ScyllaClusterManager):
    """
    Test decommissioning a rack, after a rack with new nodes is added
    """
    logger.info("Bootstrapping multi-rack cluster")
    initial_num_racks = 3
    num_racks = initial_num_racks + 1
    nodes_per_rack = 2
    rf = initial_num_racks

    # We can't add a new rack if we create a keyspace.
    # Once scylladb/scylladb#23426 has been implemented, this can be ditched.
    config = {"rf_rack_valid_keyspaces": False}

    initial_servers = await create_cluster(manager, 1, initial_num_racks, nodes_per_rack, config)
    async with create_and_populate_table(manager, rf=rf) as ctx:
        logger.debug("Temporarily disable tablet load balancing")
        await manager.disable_tablet_balancing()

        logger.info("Add a new rack")
        new_rack = f"rack{num_racks}"
        # copy initial_servers into all_servers, don't just assign it (by reference)
        all_servers: list[ServerInfo] = list(initial_servers.values())
        new_rack_servers = await manager.servers_add(nodes_per_rack, config=config, property_file={"dc": "dc1", "rack": new_rack})
        all_servers.extend(new_rack_servers)

        logger.info("Verify tablet replicas distribution")
        tables = {ctx.ks: [ctx.table]}
        expected_replicas_per_server = get_expected_replicas_per_server(initial_servers.values(), new_rack_servers, ctx.initial_tablets, ctx.rf)
        tablet_count = await get_tablet_count_per_shard_for_hosts(manager, all_servers, tables)
        verify_replicas_per_server("Before decommission", expected_replicas_per_server, tablet_count, ctx.initial_tablets, ctx.rf)

        logger.debug("Reenable tablet load balancing")
        await manager.enable_tablet_balancing()

        live_servers: dict[ServerNum, ServerInfo] = dict()
        dead_servers: dict[ServerNum, ServerInfo] = dict()
        decommision_rack = f"rack{initial_num_racks}"
        logger.debug(f"Decommissioning rack={decommision_rack}")
        for s in all_servers:
            if s.rack == decommision_rack:
                logger.debug(f"Decommissioning server={s}")
                await manager.decommission_node(s.server_id)
                dead_servers[s.server_id] = s
            else:
                live_servers[s.server_id] = s

        logger.info("Verify tablet replicas distribution")
        expected_replicas_per_server = get_expected_replicas_per_server(live_servers.values(), dead_servers.values(), ctx.initial_tablets, ctx.rf)
        tablet_count = await get_tablet_count_per_shard_for_hosts(manager, all_servers, tables)
        verify_replicas_per_server("After decommission", expected_replicas_per_server, tablet_count, ctx.initial_tablets, ctx.rf)

async def test_decommission_not_enough_racks(manager: ScyllaClusterManager):
    """
    Test that decommissioning a rack fails if the number of rack is
    insufficient to satisfy replication factor, even if the number of
    nodes is sufficient.
    Reproduces https://github.com/scylladb/scylladb/issues/19475
    """
    logger.info("Bootstrapping multi-rack cluster")
    num_racks = 3
    nodes_per_rack = 2
    rf = num_racks

    all_servers = await create_cluster(manager, 1, num_racks, nodes_per_rack)
    async with create_and_populate_table(manager, rf=rf) as ctx:
        logger.info("Verify tablet replicas distribution")
        tables = {ctx.ks: [ctx.table]}
        expected_replicas_per_server = get_expected_replicas_per_server(all_servers.values(), [], ctx.initial_tablets, ctx.rf)
        tablet_count = await get_tablet_count_per_shard_for_hosts(manager, all_servers.values(), tables)
        verify_replicas_per_server("Before decommission", expected_replicas_per_server, tablet_count, ctx.initial_tablets, ctx.rf)

        live_servers: dict[ServerNum, ServerInfo] = dict()
        dead_servers: dict[ServerNum, ServerInfo] = dict()
        decommision_rack = f"rack{num_racks}"
        decommision_count = 0
        for s in all_servers.values():
            if s.rack == decommision_rack:
                logger.debug(f"Decommissioning server={s}")
                decommision_count += 1
                expected_error = "Decommission failed" if decommision_count == nodes_per_rack else None
                await manager.decommission_node(s.server_id, expected_error=expected_error)
                if not expected_error:
                    dead_servers[s.server_id] = s
                else:
                    live_servers[s.server_id] = s
            else:
                live_servers[s.server_id] = s

        logger.info("Verify tablet replicas distribution")
        expected_replicas_per_server = get_expected_replicas_per_server(live_servers.values(), dead_servers.values(), ctx.initial_tablets, ctx.rf)
        tablet_count = await get_tablet_count_per_shard_for_hosts(manager, all_servers.values(), tables)
        verify_replicas_per_server("After decommission", expected_replicas_per_server, tablet_count, ctx.initial_tablets, ctx.rf)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_cleanup_vs_snapshot_race(manager: ScyllaClusterManager):
    cmdline = ['--smp=1']

    servers = [await manager.server_add(cmdline=cmdline)]
    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    n_tablets = 1
    n_partitions = 1000
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    await manager.servers_see_each_other(servers)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': {n_tablets}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY);")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk) VALUES ({k});") for k in range(n_partitions)])

        await inject_error_one_shot_on(manager, "tablet_cleanup_failure_post_deletion", servers)

        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()

        servers.append(await manager.server_add())

        tablet_token = 0
        replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
        s1_host_id = await manager.get_host_id(servers[1].server_id)
        dst_shard = 0
        migration_task = asyncio.create_task(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, dst_shard, tablet_token))

        logger.info("Waiting for injected cleanup failure...")
        await s0_log.wait_for('Cleanup failed for tablet', from_mark=s0_mark)

        await manager.api.take_snapshot(servers[0].ip_addr, ks, "test_snapshot")

# Reproduces assert failure when truncating table, either triggered by DROP TABLE or TRUNCATE.
# See: https://github.com/scylladb/scylladb/issues/18059
# It's achieved by migrating a tablet away that contains the highest replay position of a shard,
# so when drop/truncate happens, the highest replay position will be greater than all the data
# found in the table (includes data in memtable).
@pytest.mark.parametrize("operation", ['DROP TABLE', 'TRUNCATE'])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_and_truncate_after_migration(manager: ScyllaClusterManager, operation):
    cmdline = [ '--smp=2' ]
    cfg = { 'auto_snapshot': True }
    servers = [await manager.server_add(cmdline=cmdline, config=cfg)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    ks = await create_new_test_keyspace(cql, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND TABLETS = {{'initial': 4}}")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

    await manager.api.disable_autocompaction(servers[0].ip_addr, ks)

    keys = range(100)
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

    tablet_replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'test')
    tablet_replicas_in_s0 = list[TabletReplicas]()

    for replica in tablet_replicas:
        if replica.replicas[0][1] == 0:
            tablet_replicas_in_s0.append(replica)

    assert len(tablet_replicas_in_s0) == 2

    target_tablet = tablet_replicas_in_s0[0]

    s0_host_id = await manager.get_host_id(servers[0].server_id)

    logger.info("Migrating 1st tablet to shard 1")
    await manager.api.move_tablet(servers[0].ip_addr, ks, "test", *(s0_host_id, 0), *(s0_host_id, 1), target_tablet.last_token)

    await manager.api.enable_injection(servers[0].ip_addr, "truncate_disable_compaction_delay", one_shot=True)

    logger.info(f"Running {operation} {ks}.test")
    await cql.run_async(f"{operation} {ks}.test")


@pytest.mark.parametrize("streaming_mode", ["sstables_during_snapshot", "sstables_after_snapshot", "logstor_after_snapshot"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_during_streaming(manager: ScyllaClusterManager, streaming_mode: str):
    cmdline = ['--logger-log-level', 'stream_blob=debug']
    uses_logstor = streaming_mode == "logstor_after_snapshot"

    servers = await manager.servers_add(2, cmdline=cmdline)

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    inj = 'take_storage_snapshot' if streaming_mode == "sstables_during_snapshot" else 'wait_before_tablet_stream_files_after_snapshot'

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        table_opts = " WITH storage_engine = 'logstor'" if uses_logstor else ""
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c text){table_opts}")

        for k in range(128):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, '{k}')")

        tablet_token = 0
        src_host_id = await manager.get_host_id(servers[0].server_id)
        dst_host_id = await manager.get_host_id(servers[1].server_id)
        replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
        if replica[0] != src_host_id:
            src_host_id, dst_host_id = dst_host_id, src_host_id
            servers = [servers[1], servers[0]]

        src_server = servers[0]
        await manager.api.keyspace_flush(src_server.ip_addr, ks, "test")

        src_log = await manager.server_open_log(src_server.server_id)
        src_mark = await src_log.mark()

        await manager.api.enable_injection(src_server.ip_addr, inj, one_shot=True)

        logger.info("Starting tablet migration with sender paused at %s", inj)
        migration_task = asyncio.create_task(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", src_host_id, replica[1], dst_host_id, 0, tablet_token)
        )

        await manager.api.wait_for_injection_enter(src_server.ip_addr, inj)

        logger.info("Dropping table while sender-side tablet stream is paused after snapshot")
        drop_task = cql.run_async(f"DROP TABLE {ks}.test")

        await src_log.wait_for(f"Dropping {ks}.test", from_mark=src_mark)
        await asyncio.sleep(1)

        await manager.api.message_injection(src_server.ip_addr, inj)

        await drop_task

        try:
            await migration_task
        except HTTPError as e:
            logger.info("Tablet migration failed after drop as expected: %s", e.message)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_during_topology_change(manager: ScyllaClusterManager):
    """Test truncate operation during topology change."""

    # Start 3 node cluster
    servers = await manager.servers_add(3, config = { 'enable_tablets': True }, auto_rack_dc="dc1")
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (k int PRIMARY KEY, v int)")

        logger.info("Populating table")
        stmt = cql.prepare(f"INSERT INTO {ks}.test (k, v) VALUES (?, ?)")
        stmt.consistency_level = ConsistencyLevel.QUORUM
        await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(10000)))
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")

        # Find the topology coordinator and pause it after bootstrap streaming completes
        # but before the topology transitions out of write_both_read_old state.
        coord_host_id = await get_topology_coordinator(manager)
        coord = await manager.find_server_by_host_id(servers, coord_host_id)
        logger.info(f"Topology coordinator is {coord}")
        await manager.api.enable_injection(coord.ip_addr,
                                           'topology_coordinator/write_both_read_old/before_version_increment',
                                           one_shot=True)

        logger.info("Adding fourth node in background")
        bootstrap_task = asyncio.create_task(
            manager.server_add(config={'enable_tablets': True},
                               property_file=servers[0].property_file()))

        # Wait until the topology is in write_both_read_old state (bootstrap streaming done)
        logger.info("Waiting for topology coordinator to reach write_both_read_old injection point")
        await manager.api.wait_for_injection_enter(coord.ip_addr,
                                                   "topology_coordinator/write_both_read_old/before_version_increment")

        # Issue truncate while the topology is in a transitional state.
        # Enable an injection that fires after the truncate request has been
        # committed to group0 but before waiting for its completion. This lets
        # us deterministically confirm the request is queued before releasing
        # the topology coordinator.
        await manager.api.enable_injection(servers[1].ip_addr, 'do_topology_request/request_added', one_shot=True)

        logger.info("Executing truncate during bootstrap")
        truncate_future = cql.run_async(SimpleStatement(f"TRUNCATE {ks}.test USING TIMEOUT 4m",
                                        retry_policy=FallthroughRetryPolicy()), host=hosts[1])

        # Wait for the truncate request to be committed to group0
        await manager.api.wait_for_injection_enter(servers[1].ip_addr, "do_topology_request/request_added")
        await manager.api.message_injection(servers[1].ip_addr, 'do_topology_request/request_added')

        logger.info("Releasing topology coordinator")
        await manager.api.message_injection(coord.ip_addr,
                                            "topology_coordinator/write_both_read_old/before_version_increment")

        new_server = await bootstrap_task
        await truncate_future

        # Wait for bootstrap completion
        await wait_for_cql_and_get_hosts(cql, servers + [new_server], time.time() + 60)

        rows = await cql.run_async(f"SELECT COUNT(*) FROM {ks}.test")
        assert rows[0].count == 0, "Table should be empty after truncation"

# Reproducer for https://github.com/scylladb/scylladb/issues/22040.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_concurrent_schema_change_with_compaction_completion(manager: ScyllaClusterManager):
    cmdline = ['--smp=2']
    servers = [await manager.server_add(cmdline=cmdline)]

    await manager.api.enable_injection(servers[0].ip_addr, "sstable_list_builder_delay", one_shot=False)

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        table = f"{ks}.test"
        await cql.run_async(f"CREATE TABLE {table} (a int PRIMARY KEY, b int);")

        stop_compaction = False
        async def background_compaction():
            while stop_compaction == False:
                await manager.api.keyspace_compaction(servers[0].ip_addr, ks)

        compaction_task = asyncio.create_task(background_compaction())

        for i in range(5):
            dotestCreateAndDropIndex(cql, table, "CamelCase", False)
            dotestCreateAndDropIndex(cql, table, "CamelCase2", True)

        stop_compaction = True
        await compaction_task

        async def force_minor_compaction():
            for i in range(4):
                cql.run_async(f"INSERT INTO {ks}.test (a, b) VALUES (1, 1);")
                await manager.api.flush_keyspace(servers[0].ip_addr, ks)

        await cql.run_async(f"ALTER TABLE {table} WITH compaction = {{ 'class' : 'TimeWindowCompactionStrategy' }};")
        await force_minor_compaction()
        await cql.run_async(f"ALTER TABLE {table} WITH compaction = {{ 'class' : 'IncrementalCompactionStrategy' }};")
        await force_minor_compaction()

# This is a test and reproducer for https://github.com/scylladb/scylladb/issues/24153
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_split_correctness_on_tablet_count_change(manager: ScyllaClusterManager):
    logger.info('Bootstrapping cluster')
    cfg = { 'enable_tablets': True,
            'tablet_load_stats_refresh_interval_in_seconds': 1
            }
    cmdline = [
        '--logger-log-level', 'load_balancer=debug',
        '--logger-log-level', 'debug_error_injection=debug',
        '--smp', '1', # single cpu is needed to prevent intra-node migration which interacts badly with injection splitting_mutation_writer_switch_wait.
    ]
    server = await manager.server_add(cmdline=cmdline, config=cfg)

    logger.info(f'server_id = {server.server_id}')

    cql = manager.get_cql()

    await manager.disable_tablet_balancing()

    initial_tablets = 2

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': {initial_tablets}}};")

        await manager.api.disable_autocompaction(server.ip_addr, ks, 'test')

        # insert data
        pks = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in pks])

        # flush the table
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # force split on the test table
        expected_tablet_count = 4
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {expected_tablet_count}}}")

        log = await manager.server_open_log(server.server_id)
        log_mark = await log.mark()

        await manager.api.enable_injection(server.ip_addr, "splitting_mutation_writer_switch_wait", one_shot=True)
        await manager.enable_tablet_balancing()

        await log.wait_for('Emitting resize decision of type split', from_mark=log_mark)
        await manager.api.wait_for_injection_enter(server.ip_addr, "splitting_mutation_writer_switch_wait")

        # needs to skip update of repaired_at on merge, since it stops split task.
        await manager.api.enable_injection(server.ip_addr, "skip_update_repaired_at_for_merge", one_shot=False)
        await manager.api.enable_injection(server.ip_addr, "merge_completion_fiber", one_shot=True)

        expected_tablet_count = 1
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {expected_tablet_count}}}")

        # wait for merge to complete
        actual_tablet_count = 0
        started = time.time()
        while expected_tablet_count != actual_tablet_count:
            actual_tablet_count = await get_tablet_count(manager, server, ks, 'test')
            logger.debug(f'actual/expected tablet count: {actual_tablet_count}/{expected_tablet_count}')

            assert time.time() - started < 120, 'Timeout while waiting for tablet merge'
            await asyncio.sleep(.1)

        logger.info(f'Merged test table; new number of tablets: {expected_tablet_count}')

        await manager.api.message_injection(server.ip_addr, "splitting_mutation_writer_switch_wait")
        await asyncio.sleep(.1)
        await manager.api.message_injection(server.ip_addr, "merge_completion_fiber")

# Reproducer for https://github.com/scylladb/scylladb/issues/26041.
@pytest.mark.parametrize("primary_replica_only", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_load_and_stream_and_split_synchronization(manager: ScyllaClusterManager, primary_replica_only):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'table=debug',
    ]
    servers = [await manager.server_add(config={
        'tablet_load_stats_refresh_interval_in_seconds': 1
    }, cmdline=cmdline)]
    server = servers[0]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()

    initial_tablets = 1

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': {initial_tablets}}};")

        keys = range(100)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in keys])

        async def check(ks_name: str):
            logger.info("Checking table")
            cql = manager.get_cql()
            rows = await cql.run_async(f"SELECT * FROM {ks_name}.test BYPASS CACHE;")
            assert len(rows) == len(keys)
            for r in rows:
                assert r.c == r.pk

        await manager.api.flush_keyspace(servers[0].ip_addr, ks)
        await check(ks)

        node_workdir = await manager.server_get_workdir(servers[0].server_id)

        cql = await safe_server_stop_gracefully(manager, servers[0].server_id)

        table_dir = glob.glob(os.path.join(node_workdir, "data", ks, "test-*"))[0]
        logger.info(f"Table dir: {table_dir}")

        def move_sstables_to_upload(table_dir: str):
            logger.info("Moving sstables to upload dir")
            table_upload_dir = os.path.join(table_dir, "upload")
            for sst in glob.glob(os.path.join(table_dir, "*-Data.db")):
                for src_path in glob.glob(os.path.join(table_dir, sst.removesuffix("-Data.db") + "*")):
                    dst_path = os.path.join(table_upload_dir, os.path.basename(src_path))
                    logger.info(f"Moving sstable file {src_path} to {dst_path}")
                    os.rename(src_path, dst_path)

        move_sstables_to_upload(table_dir)

        await manager.server_start(servers[0].server_id)
        cql = manager.get_cql()
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        rows = await cql.run_async(f"SELECT * FROM {ks}.test BYPASS CACHE;")
        assert len(rows) == 0

        await manager.disable_tablet_balancing()

        await manager.api.enable_injection(servers[0].ip_addr, "tablet_resize_finalization_post_barrier", one_shot=True)

        s1_log = await manager.server_open_log(servers[0].server_id)
        s1_mark = await s1_log.mark()

        await manager.enable_tablet_balancing()

        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {initial_tablets * 2}}}")

        await manager.api.wait_for_injection_enter(servers[0].ip_addr, "tablet_resize_finalization_post_barrier")

        await manager.api.enable_injection(servers[0].ip_addr, "stream_mutation_fragments", one_shot=True)

        load_and_stream_task = asyncio.create_task(manager.api.load_new_sstables(servers[0].ip_addr, ks, "test", primary_replica_only))
        await s1_log.wait_for(f"Loading new SSTables for keyspace", from_mark=s1_mark)

        await manager.api.message_injection(server.ip_addr, "tablet_resize_finalization_post_barrier")
        await s1_log.wait_for('Detected tablet split for table', from_mark=s1_mark)

        await manager.api.wait_for_injection_enter(servers[0].ip_addr, "stream_mutation_fragments")
        await manager.api.message_injection(server.ip_addr, "stream_mutation_fragments")

        await load_and_stream_task

        await check(ks)

async def test_update_load_stats_after_rebuild(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'raft_topology=debug',
    ]

    config = { 'tablet_load_stats_refresh_interval_in_seconds': 1 }
    servers = await manager.servers_add(2, config=config, cmdline=cmdline, property_file=[
        {"dc": "dc1", "rack": "rack1"},
        {"dc": "dc1", "rack": "rack2"},
    ])

    s0_host_id = await manager.get_host_id(servers[0].server_id)
    s1_host_id = await manager.get_host_id(servers[1].server_id)

    cql = manager.get_cql()

    async def get_tablet_sizes(table):
        return await cql.run_async(f"SELECT * FROM system.tablet_sizes WHERE table_id = {table}")

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1']}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': 1}};")

        table_id = await manager.get_table_or_view_id(ks, 'test')

        # Wait for the coordinator to refresh load_stats
        while True:
            rows = await get_tablet_sizes(table_id)
            if len(rows) == 1 and len(rows[0].replicas) == 1:
                replica_host = [str(u) for u in rows[0].replicas.keys()][0]
                if s0_host_id == replica_host:
                    break

        # Increase load_stats refresh so that it does not race with the
        # topology coordinator updating load_stats during end_migration
        await manager.server_update_config(servers[0].server_id, 'tablet_load_stats_refresh_interval_in_seconds', 3600)

        # Wait for the current load_stats refresh interval to elapse
        await asyncio.sleep(2)

        # Increase RF to trigger a tablet rebuild
        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2']}}")

        # Check that the new tablet size was added to the host in rack3
        rows = await get_tablet_sizes(table_id)
        replica_hosts = set([str(u) for u in rows[0].replicas.keys()])

        assert len(replica_hosts) == 2
        assert s0_host_id in replica_hosts and s1_host_id in replica_hosts, "Tablet size was added to load_stats after rebuild"

async def test_update_load_stats_after_migration(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'raft_topology=debug',
    ]

    config = { 'tablet_load_stats_refresh_interval_in_seconds': 1 }
    servers = await manager.servers_add(2, config=config, cmdline=cmdline, property_file=[
        {"dc": "dc1", "rack": "rack1"},
        {"dc": "dc1", "rack": "rack1"},
    ])

    s0_host_id = await manager.get_host_id(servers[0].server_id)
    s1_host_id = await manager.get_host_id(servers[1].server_id)

    cql = manager.get_cql()

    async def get_tablet_sizes(table):
        return await cql.run_async(f"SELECT * FROM system.tablet_sizes WHERE table_id = {table}")

    # Disable load balancing to avoid the balancer moving the tablet from a node with less to a node with more
    # available disk space. Otherwise, the move_tablet API can fail (if the tablet is already in transisiton) or
    # be a no-op (in case the tablet has already been migrated)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1']}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': 1}};")

        table_id = await manager.get_table_or_view_id(ks, 'test')

        # Wait for the coordinator to refresh load_stats
        while True:
            rows = await get_tablet_sizes(table_id)
            if len(rows) == 1:
                replica_hosts = set([str(u) for u in rows[0].replicas.keys()])
                if s0_host_id in replica_hosts or s1_host_id in replica_hosts:
                    break

        # Increase load_stats refresh so that it does not race with the
        # topology coordinator updating load_stats during end_migration
        await manager.server_update_config(servers[0].server_id, 'tablet_load_stats_refresh_interval_in_seconds', 3600)

        # Wait for the current load_stats refresh interval to elapse
        await asyncio.sleep(2)

        # Migrate a tablet between nodes in rack1
        replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'test')
        leaving_replica = replicas[0].replicas[0]
        pending_replica = (s0_host_id if leaving_replica[0] == s1_host_id else s1_host_id, 0)
        await manager.api.move_tablet(servers[0].ip_addr, ks, "test", *leaving_replica, *pending_replica, 0)

        # Check that the new tablet size was moved from leaving to pending host
        rows = await get_tablet_sizes(table_id)
        replica_hosts = set([str(u) for u in rows[0].replicas.keys()])

        logger.info(f'replica_hosts: {replica_hosts}')
        assert leaving_replica[0] not in replica_hosts, "Leaving replica tablet size is not in load_stats any more"
        assert pending_replica[0] in replica_hosts, "Pending replica tablet size is in load_stats"

# Reproducer for SCYLLADB-4285.
#
# Tablet sizes in load stats are keyed by token range, so a resize invalidates them and the
# topology coordinator re-keys them with reconcile_tablets_resize(). That reconciliation can
# fail, and when it does the coordinator has to refresh load stats by itself: otherwise the
# load balancer sees incomplete stats for every node, produces an empty plan and sleeps until
# the periodic refresher ticks, stalling tablet migration for a whole refresh interval.
@pytest.mark.skip_mode('release', 'error injections are not supported in release mode')
async def test_load_stats_refresh_after_failed_resize_reconciliation(manager: ScyllaClusterManager):
    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'raft_topology=debug',
        '--logger-log-level', 'load_balancer=debug',
    ]
    # An interval this long means the periodic refresher never runs during the test, so the
    # only refreshes are the ones the code under test asks for. Were it left at its default,
    # a tick could refresh the stale stats by itself and hide the stall.
    config = { 'tablet_load_stats_refresh_interval_in_seconds': 3600 }
    server = await manager.server_add(cmdline=cmdline, config=config)

    cql = manager.get_cql()

    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': 2}};")

        table_id = await manager.get_table_or_view_id(ks, 'test')

        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})") for k in range(256)])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # Wait until every tablet replica has a recorded size, which is what reconciliation
        # needs to succeed, so that the forced failure below is the only reason for it not to.
        # The sizes come from the refresh that creating the table triggers, and are therefore
        # still zero here; only their presence matters, not their value.
        await wait_for_valid_load_stats(cql, table_id)

        # Make sure the resize below really is a split, so that the tablets the load balancer
        # ends up without sizes for are ones the split created.
        assert await get_tablet_count(manager, server, ks, 'test') == 2

        # Hold resize finalization before it rewrites the tablet map, so that the refresh
        # triggered by becoming split-ready (on_tablet_split_ready) completes while the
        # pre-resize token ranges are still current - the order it happens in on a real
        # cluster. Were it to land after the new tablet map instead, it would pick up the new
        # ranges and record sizes for them, hiding the stall this test is about.
        await manager.api.enable_injection(server.ip_addr, "tablet_resize_finalization_post_barrier", one_shot=True)
        await manager.api.enable_injection(server.ip_addr, "tablet_resize_load_stats_reconcile_failure", one_shot=True)

        log = await manager.server_open_log(server.server_id)
        log_mark = await log.mark()

        expected_tablet_count = 4
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {expected_tablet_count}}}")
        await manager.enable_tablet_balancing()

        await manager.api.wait_for_injection_enter(server.ip_addr, "tablet_resize_finalization_post_barrier")

        # Entering the injection only says that finalization is parked. Wait for the
        # split-ready refresh to actually finish before releasing it, rather than counting on
        # it having won the race.
        await log.wait_for('Refreshed table load stats for all DC', from_mark=log_mark)

        await manager.api.message_injection(server.ip_addr, "tablet_resize_finalization_post_barrier")

        logger.info("Waiting for the split to be finalized")
        started = time.time()
        while True:
            actual_tablet_count = await get_tablet_count(manager, server, ks, 'test')
            if actual_tablet_count == expected_tablet_count:
                break
            assert time.time() - started < 120, 'Timeout while waiting for tablet split'
            await asyncio.sleep(.1)

        # Reconciliation failed, so none of the tablets created by the split has a recorded
        # size. The coordinator must refresh load stats on its own.
        await wait_for_valid_load_stats(cql, table_id, timeout=60)

async def wait_until_tablet_count(manager: ScyllaClusterManager, server: ServerInfo, ks: str, table: str, expected: int, timeout: float = 120):
    """Waits until the table has `expected` tablets."""
    started = time.time()
    while await get_tablet_count(manager, server, ks, table) != expected:
        assert time.time() - started < timeout, f'Timeout while waiting for {expected} tablets'
        await asyncio.sleep(.1)

@pytest.mark.skip_mode('release', 'error injections are not supported in release mode')
async def test_load_stats_refresh_lost_to_resize_reconciliation_is_redone(manager: ScyllaClusterManager):
    """
    The resize finalization reads the load stats, waits for the group0 guard and installs the
    reconciled copy after the wait. A refresh which completes meanwhile (triggered by a table
    creation, say) is overwritten by that copy, which has no sizes for the new table. The
    refresh after the finalization's final barrier must bring them back without waiting for
    the periodic refresh.
    """
    cmdline = [
        '--logger-log-level', 'raft_topology=debug',
        '--logger-log-level', 'load_balancer=debug',
    ]
    # No periodic refresh: only the refreshes the code asks for.
    config = { 'tablet_load_stats_refresh_interval_in_seconds': 3600 }
    server = await manager.server_add(cmdline=cmdline, config=config)
    cql = manager.get_cql()

    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': 2}};")
        table_id = await manager.get_table_or_view_id(ks, 'test')
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})") for k in range(256)])
        await manager.api.flush_keyspace(server.ip_addr, ks)
        # Reconciliation needs a size for every pre-resize replica.
        await wait_for_valid_load_stats(cql, table_id)
        assert await get_tablet_count(manager, server, ks, 'test') == 2

        # Hold the finalization between reading the stats and installing the reconciled copy.
        await manager.api.enable_injection(server.ip_addr, "tablet_resize_load_stats_before_install", one_shot=True)
        log = await manager.server_open_log(server.server_id)
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 4}}")
        await manager.enable_tablet_balancing()
        await manager.api.wait_for_injection_enter(server.ip_addr, "tablet_resize_load_stats_before_install")
        assert await get_tablet_count(manager, server, ks, 'test') == 4

        # A table creation triggers a refresh, which completes while the finalization waits.
        mark = await log.mark()
        await cql.run_async(f"CREATE TABLE {ks}.other (pk int PRIMARY KEY, c int);")
        other_id = await manager.get_table_or_view_id(ks, 'other')
        await log.wait_for('Refreshed table load stats for all DC', from_mark=mark)
        await wait_for_valid_load_stats(cql, other_id, timeout=30)
        logger.info("The new table has a size for every tablet replica; releasing the reconciliation")

        mark = await log.mark()
        await manager.api.message_injection(server.ip_addr, "tablet_resize_load_stats_before_install")
        # The reconciled copy, without the new table, is installed before the barrier which
        # ends the finalization.
        await log.wait_for('executing global topology command barrier_and_drain', from_mark=mark)

        # The refresh after the barrier brings the new table's sizes back, and keeps the
        # resized table's, which the reconciliation keyed by the new ranges.
        await wait_for_valid_load_stats(cql, other_id, timeout=30)
        await wait_for_valid_load_stats(cql, table_id, timeout=30)

@pytest.mark.skip_mode('release', 'error injections are not supported in release mode')
async def test_load_stats_refresh_overlapping_resize_finalization(manager: ScyllaClusterManager):
    """
    A refresh collects tablet sizes keyed by the tablet maps the nodes have when they answer.
    A resize finalized meanwhile re-keys the resized table, and the refresh then installs the
    old keys over the reconciled stats. The coordinator must refresh again on its own.
    """
    cmdline = [
        '--logger-log-level', 'raft_topology=debug',
        '--logger-log-level', 'load_balancer=debug',
    ]
    # No periodic refresh: only the refreshes the code asks for.
    config = { 'tablet_load_stats_refresh_interval_in_seconds': 3600 }
    server = await manager.server_add(cmdline=cmdline, config=config)
    cql = manager.get_cql()

    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': 2}};")
        table_id = await manager.get_table_or_view_id(ks, 'test')
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})") for k in range(256)])
        await manager.api.flush_keyspace(server.ip_addr, ks)
        # Reconciliation needs a size for every pre-resize replica.
        await wait_for_valid_load_stats(cql, table_id)
        assert await get_tablet_count(manager, server, ks, 'test') == 2

        # Hold the finalization before it commits the new tablet map.
        await manager.api.enable_injection(server.ip_addr, "tablet_resize_finalization_post_barrier", one_shot=True)
        log = await manager.server_open_log(server.server_id)
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 4}}")
        await manager.enable_tablet_balancing()
        await manager.api.wait_for_injection_enter(server.ip_addr, "tablet_resize_finalization_post_barrier")

        # Start a refresh while the pre-resize ranges are current and hold it before the
        # install. The finalization holds the group0 guard, so no schema change can trigger
        # it; the injection does.
        await manager.api.enable_injection(server.ip_addr, "refresh_tablet_load_stats_before_install", one_shot=True)
        await manager.api.enable_injection(server.ip_addr, "trigger_tablet_load_stats_refresh", one_shot=False)
        await manager.api.disable_injection(server.ip_addr, "trigger_tablet_load_stats_refresh")
        await manager.api.wait_for_injection_enter(server.ip_addr, "refresh_tablet_load_stats_before_install")

        # Finalize the split meanwhile: the reconciliation keys the stats by the new ranges.
        mark = await log.mark()
        await manager.api.message_injection(server.ip_addr, "tablet_resize_finalization_post_barrier")
        await wait_until_tablet_count(manager, server, ks, 'test', 4)
        await log.wait_for('executing global topology command barrier_and_drain', from_mark=mark)
        await wait_for_valid_load_stats(cql, table_id, timeout=30)

        # Release the refresh: it installs stats with no sizes for the new tablets. The
        # coordinator must refresh again on its own.
        mark = await log.mark()
        await manager.api.message_injection(server.ip_addr, "refresh_tablet_load_stats_before_install")
        await log.wait_for('Refreshed table load stats for all DC', from_mark=mark)
        await wait_for_valid_load_stats(cql, table_id, timeout=30)

class MissingTabletSize(AssertionError):
    pass

@pytest.mark.skip_mode('release', 'error injections are not supported in release mode')
async def test_load_stats_refresh_overlapping_tablet_migration(manager: ScyllaClusterManager):
    """
    Reproduces SCYLLADB-6292 for a refresh which spans a tablet migration.
    The end of a tablet migration moves the tablet size from the leaving to the pending
    replica in the installed load stats. A refresh collected before the end has no size for
    the pending replica, because a pending replica reports the tablet only from the
    write_both_read_new stage. Its install must keep the size of the migrated tablet on the
    new replica.
    """
    cmdline = [
        '--logger-log-level', 'raft_topology=debug',
        '--logger-log-level', 'load_balancer=debug',
    ]
    # No periodic refresh: only the refreshes the code asks for.
    config = { 'tablet_load_stats_refresh_interval_in_seconds': 3600 }
    servers = await manager.servers_add(2, cmdline=cmdline, config=config)
    cql = manager.get_cql()

    await manager.disable_tablet_balancing()
    coord = await get_topology_coordinator(manager)
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    coord_server = servers[host_ids.index(coord)]

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        table_id = await manager.get_table_or_view_id(ks, 'test')
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})") for k in range(256)])
        await asyncio.gather(*[manager.api.flush_keyspace(s.ip_addr, ks) for s in servers])
        await wait_for_valid_load_stats(cql, table_id)

        # Collect the stats while the tablet has its old replica, and hold the install.
        await manager.api.enable_injection(coord_server.ip_addr, "refresh_tablet_load_stats_before_install", one_shot=True)
        await manager.api.enable_injection(coord_server.ip_addr, "trigger_tablet_load_stats_refresh", one_shot=False)
        await manager.api.disable_injection(coord_server.ip_addr, "trigger_tablet_load_stats_refresh")
        await manager.api.wait_for_injection_enter(coord_server.ip_addr, "refresh_tablet_load_stats_before_install")

        # Finish the migration meanwhile: move_tablet returns after the transition ends. The
        # tablet now has its replica on dst_host, so valid stats show that the end moved the
        # size in the installed stats.
        src_host, src_shard = await get_tablet_replica(manager, servers[0], ks, 'test', 0)
        dst_host = next(h for h in host_ids if h != src_host)
        await manager.api.move_tablet(coord_server.ip_addr, ks, 'test', src_host, src_shard, dst_host, 0, 0)
        assert (await get_tablet_replica(manager, servers[0], ks, 'test', 0))[0] == dst_host
        await wait_for_valid_load_stats(cql, table_id, timeout=30)

        # Release the install. Nothing triggers a later refresh, so the installed stats must
        # have the size of the tablet on its new replica.
        log = await manager.server_open_log(coord_server.server_id)
        mark = await log.mark()
        await manager.api.message_injection(coord_server.ip_addr, "refresh_tablet_load_stats_before_install")
        await log.wait_for('Refreshed table load stats for all DC', from_mark=mark)
        rows = list(await cql.run_async(f"SELECT * FROM system.tablet_sizes WHERE table_id = {table_id};"))
        missing = [r.missing_replicas for r in rows if r.missing_replicas]
        if missing or not rows:
            raise MissingTabletSize(f"the installed load stats have no size for replicas {missing} of the migrated tablet")

@pytest.mark.skip_mode('release', 'error injections are not supported in release mode')
async def test_crash_on_missing_table_from_load_stats(manager: ScyllaClusterManager):
    logger.info('Bootstrapping cluster')
    cfg = { 'enable_tablets': True,
            'tablet_load_stats_refresh_interval_in_seconds': 1
            }
    cmdline = [
        '--logger-log-level', 'load_balancer=debug',
        '--logger-log-level', 'raft_topology=debug',
        '--smp', '2',
    ]
    servers = await manager.servers_add(2, config=cfg, cmdline=cmdline, property_file=[
        {"dc": "dc1", "rack": "rack1"},
        {"dc": "dc1", "rack": "rack1"},
    ])

    cql = manager.get_cql()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")

        # Make sure load_stats has been refreshed and that the coordinator has cached load_stats
        table_id = await manager.get_table_or_view_id(ks, 'test')
        await wait_for_valid_load_stats(cql, table_id)

        # Kill the non-coordinator node
        await manager.server_stop_gracefully(servers[1].server_id)

        # Drop the table; this leaves the table size in the cached load_stats on the coordinator
        await cql.run_async(f"DROP TABLE {ks}.test")

        # Wait for the next load_stats refresh
        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()
        await s0_log.wait_for('raft topology: Refreshed table load stats for all DC', from_mark=s0_mark)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablets_barrier_waits_for_replica_erms(manager: ScyllaClusterManager):
    """
    The test verifies that tablet replicas hold ERMS while processing requests,
    and that the tablet's global barrier waits for all replicas to acknowledge it.
    To do this, the test starts a read request and makes it hang on the
    `replica_query_wait` injection, then initiates tablet migration. Finally, it
    checks that the tablet's global barrier waits for the replica handling that
    request to complete.
    """

    logger.info("Bootstrapping cluster")
    cmdline = [
        '--logger-log-level', 'storage_service=debug',
        '--logger-log-level', 'raft_topology=debug',
        '--range-request-timeout-in-ms', '1000', # shorten time coordinator abandon the request, releasing erm
        '--read-request-timeout-in-ms', '1000',
        '--abort-on-internal-error', 'true',
    ]
    servers = [await manager.server_add(cmdline=cmdline)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")

        servers.append(await manager.server_add(cmdline=cmdline))

        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        key = 7 # Whatever
        tablet_token = 0 # Doesn't matter since there is one tablet
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({key}, 0)")
        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == 1

        replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)

        s1_host_id = await manager.get_host_id(servers[1].server_id)
        dst_shard = 0

        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()

        await manager.api.enable_injection(servers[0].ip_addr, "replica_query_wait", one_shot=False, parameters={"table": "test"})

        replica_query = cql.run_async(f"SELECT * from {ks}.test where pk={key} BYPASS CACHE", host=hosts[1])
        await manager.api.wait_for_injection_enter(servers[0].ip_addr, "replica_query_wait")

        version_before_move = await get_topology_version(cql, hosts[0])

        s0_mark = await s0_log.mark()
        migration_task = asyncio.create_task(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", replica[0], replica[1], s1_host_id, dst_shard, tablet_token))

        # migration should proceed once replica query times out on coordinator, causing it to be abandoned
        new_version = version_before_move + 1
        await s0_log.wait_for(re.escape(
            f"Got raft_topology_cmd::barrier_and_drain, version {new_version}, "
            f"current version {new_version}, "
            f"stale versions (version: use_count): {{{version_before_move}: 1}}"),
            from_mark=s0_mark)

        await manager.api.message_injection(servers[0].ip_addr, "replica_query_wait")
        await manager.api.disable_injection(servers[0].ip_addr, "replica_query_wait")

        # swallow exception of timed out read.
        try:
            await replica_query
        except:
            pass

        logger.info("Waiting for migration to finish")
        await migration_task
        logger.info("Migration done")

        rows = await cql.run_async(f"SELECT pk from {ks}.test")
        assert len(list(rows)) == 1

# This is a test and reproducer for https://github.com/scylladb/scylladb/issues/26041
@pytest.mark.parametrize("repair_before_split", [False, True])
@pytest.mark.skip_mode('release', 'error injections are not supported in release mode')
async def test_split_and_incremental_repair_synchronization(manager: ScyllaClusterManager, repair_before_split: bool):
    logger.info('Bootstrapping cluster')
    cfg = { 'enable_tablets': True,
            'tablet_load_stats_refresh_interval_in_seconds': 1
            }
    cmdline = [
        '--logger-log-level', 'load_balancer=debug',
        '--logger-log-level', 'debug_error_injection=debug',
        '--logger-log-level', 'compaction=debug',
    ]
    servers = await manager.servers_add(2, cmdline=cmdline, config=cfg, auto_rack_dc="dc1")

    cql = manager.get_cql()

    await manager.disable_tablet_balancing()

    initial_tablets = 2

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 2}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': {initial_tablets}}};")

        # insert data — use a small volume to keep split compactions fast in debug mode
        pks = range(64)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in pks])

        # flush the table
        for server in servers:
            await manager.api.flush_keyspace(server.ip_addr, ks)

        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()
        s1_log = await manager.server_open_log(servers[1].server_id)
        s1_mark = await s1_log.mark()
        expected_tablet_count = 4 # expected tablet count post split

        async def run_split_prepare():
            await manager.api.enable_injection(servers[0].ip_addr, 'tablet_resize_finalization_postpone', one_shot=False)

            # force split on the test table
            await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {expected_tablet_count}}}")

            await s0_log.wait_for('Finalizing resize decision for table', from_mark=s0_mark)

        async def generate_repair_work():
            insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.ONE

            await manager.api.enable_injection(servers[0].ip_addr, "database_apply", one_shot=False, parameters={"ks_name": ks, "cf_name": "test", "what": "throw"})
            pks = range(64, 128)
            await asyncio.gather(*[cql.run_async(insert_stmt, (k, k)) for k in pks])
            await manager.api.disable_injection(servers[0].ip_addr, "database_apply")

        token = 'all'

        await manager.enable_tablet_balancing()

        if repair_before_split:
            await generate_repair_work()
            for server in servers:
                await manager.api.enable_injection(server.ip_addr, "incremental_repair_prepare_wait", one_shot=True)
            repair_task = asyncio.create_task(manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token, incremental_mode='incremental'))
            await manager.api.wait_for_injection_enter(servers[0].ip_addr, "incremental_repair_prepare_wait")
            await manager.api.wait_for_injection_enter(servers[1].ip_addr, "incremental_repair_prepare_wait")

            await run_split_prepare()

            for server in servers:
                await manager.api.message_injection(server.ip_addr, "incremental_repair_prepare_wait")
            await repair_task
        else:
            await run_split_prepare()
            await generate_repair_work()
            await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token, incremental_mode='incremental')

        await manager.api.disable_injection(servers[0].ip_addr, "tablet_resize_finalization_postpone")

        async def finished_splitting():
            tablet_count = await get_tablet_count(manager, servers[0], ks, 'test')
            return tablet_count >= expected_tablet_count or None
        # Give enough time for split to happen in debug mode
        await wait_for(finished_splitting, time.time() + 120)

        await manager.server_stop(servers[0].server_id, convict=False)
        await manager.server_start(servers[0].server_id)
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        await manager.servers_see_each_other(servers)

@pytest.mark.skip_mode('release', 'error injections are not supported in release mode')
async def test_split_and_intranode_synchronization(manager: ScyllaClusterManager):
    logger.info('Bootstrapping cluster')
    cfg = { 'enable_tablets': True,
            'tablet_load_stats_refresh_interval_in_seconds': 1
            }
    cmdline = [
        '--logger-log-level', 'load_balancer=debug',
        '--logger-log-level', 'debug_error_injection=debug',
        '--logger-log-level', 'compaction=debug',
        '--smp', '2',
    ]
    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg)
    server = servers[0]

    cql = manager.get_cql()

    await manager.disable_tablet_balancing()

    initial_tablets = 1

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': {initial_tablets}}};")

        # insert data
        pks = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in pks])

        # flush the table
        await manager.api.flush_keyspace(server.ip_addr, ks)

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        tablet_token = 0 # Doesn't matter since there is one tablet
        replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)

        host_id = await manager.get_host_id(server.server_id)
        src_shard = replica[1]

        # if tablet replica is at shard 0, move it to shard 1.
        if src_shard == 0:
            dst_shard = 1
            await manager.api.move_tablet(server.ip_addr, ks, "test", replica[0], src_shard, replica[0], dst_shard, tablet_token)

        await manager.enable_tablet_balancing()

        await manager.api.enable_injection(server.ip_addr, 'tablet_resize_finalization_postpone', one_shot=False)
        await manager.api.enable_injection(server.ip_addr, "split_sstable_force_stop_exception", one_shot=False)

        # force split on the test table
        expected_tablet_count = initial_tablets * 2
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {expected_tablet_count}}}")

        # Check that shard 0 ACKed split.
        mark, _ = await log.wait_for('Setting split ready sequence number to', from_mark=mark)

        # Move tablet replica back to shard 0, where split was already ACKed.
        src_shard = 1
        dst_shard = 0
        migration_task = asyncio.create_task(manager.api.move_tablet(server.ip_addr, ks, "test", replica[0], src_shard, replica[0], dst_shard, tablet_token))

        mark, _ = await log.wait_for("Finished intra-node streaming of tablet", from_mark=mark)

        await manager.api.stop_compaction(server.ip_addr, "SPLIT")

        await migration_task

        await manager.api.disable_injection(server.ip_addr, "tablet_resize_finalization_postpone")

        async def finished_splitting():
            tablet_count = await get_tablet_count(manager, server, ks, 'test')
            return tablet_count >= expected_tablet_count or None
        # Give enough time for split to happen in debug mode
        await wait_for(finished_splitting, time.time() + 120)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_split_stopped_on_shutdown(manager: ScyllaClusterManager):
    logger.info('Bootstrapping cluster')
    cfg = { 'enable_tablets': True,
            'tablet_load_stats_refresh_interval_in_seconds': 1
            }
    cmdline = [
        '--logger-log-level', 'debug_error_injection=debug',
        '--smp', '1',
    ]
    server = await manager.server_add(cmdline=cmdline, config=cfg)

    logger.info(f'server_id = {server.server_id}')

    cql = manager.get_cql()

    await manager.disable_tablet_balancing()

    initial_tablets = 2

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH tablets = {{'min_tablet_count': {initial_tablets}}};")

        await manager.api.disable_autocompaction(server.ip_addr, ks, 'test')

        # insert data
        pks = range(256)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k});") for k in pks])

        # flush the table
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # force split on the test table
        expected_tablet_count = 4
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': {expected_tablet_count}}}")

        log = await manager.server_open_log(server.server_id)
        log_mark = await log.mark()

        await manager.api.enable_injection(server.ip_addr, "splitting_mutation_writer_switch_wait", one_shot=True)
        await manager.api.enable_injection(server.ip_addr, "storage_service_drain_wait", one_shot=True)
        await manager.enable_tablet_balancing()

        await log.wait_for('Emitting resize decision of type split', from_mark=log_mark)
        await manager.api.wait_for_injection_enter(server.ip_addr, "splitting_mutation_writer_switch_wait")

        log_mark = await log.mark()

        shutdown_task = asyncio.create_task(manager.server_stop_gracefully(server.server_id))

        await log.wait_for('Stopping.*ongoing compactions', from_mark=log_mark)
        await manager.api.message_injection(server.ip_addr, "splitting_mutation_writer_switch_wait")

        await manager.api.wait_for_injection_enter(server.ip_addr, "storage_service_drain_wait")
        await log.wait_for('Failed to complete splitting of table', from_mark=log_mark)

        await manager.api.message_injection(server.ip_addr, "storage_service_drain_wait")

        await shutdown_task

        errors = await log.grep_for_errors(from_mark=log_mark)
        errors = await manager.filter_errors(errors)
        assert errors == []

        await manager.server_start(server.server_id)
        await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)

        await log.wait_for('Detected tablet split for table', from_mark=log_mark)
        tablet_count = await get_tablet_count(manager, server, ks, 'test')
        assert tablet_count >= expected_tablet_count


@pytest.mark.asyncio
@pytest.mark.skip_mode('release', 'error injections are not supported in release mode')
async def test_split_vs_regular_compaction_stale_snapshot(manager: ScyllaClusterManager):
    """Reproducer for split-vs-regular-compaction stale-snapshot race.

    The race happens when a regular compaction picker captures a snapshot of
    main_sstables, then split's replacer moves sstables out of main and
    deregisters them from _compacting_sstables, then the picker's eligibility
    filter runs on the stale snapshot and selects the moved sstables.  The
    regular compaction's completion phase then fails because the sstables are
    no longer in the source compaction group's main set.

    Injection points:
      - split_pause_before_replacer: pauses split's replacer before it calls
        on_compaction_completion (which moves sstables).
      - regular_compaction_pause_after_snapshot: pauses the regular picker
        after capturing the snapshot but before the eligibility filter.

    Without the fix (selector_lock), the replacer runs freely between the
    picker's snapshot and filter, triggering the race and aborting the node.
    With the fix, selector_lock serializes the two, preventing the race.
    """
    logger.info("Setting up 2-node cluster (RF=2, 2 racks)")
    cfg = {'enable_tablets': True}
    cmdline = ['--smp', '1', '--target-tablet-size-in-bytes', '1000000']
    servers = []
    for i in range(2):
        s = await manager.servers_add(1, cmdline=cmdline, config=cfg,
                                      property_file={'dc': 'dc1', 'rack': f'r{i}'})
        servers.extend(s)
    server = servers[0]
    cql = manager.get_cql()
    log = await manager.server_open_log(server.server_id)
    mark = await log.mark()

    await manager.api.disable_tablet_balancing(server.ip_addr)

    ks = await create_new_test_keyspace(cql,
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} "
        "AND tablets = {'initial': 1}")

    await cql.run_async(
        f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c blob) "
        f"WITH compression = {{'sstable_compression': ''}} "
        f"AND compaction = {{'class': 'IncrementalCompactionStrategy', "
        f"                    'min_threshold': '2'}}")

    insert = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")

    # Disable auto-compaction during sstable creation.
    for s in servers:
        await manager.api.disable_autocompaction(s.ip_addr, ks)

    # Create two sstables.
    for pk in range(200):
        await cql.run_async(insert, [pk, b'\x00' * 512])
    for s in servers:
        await manager.api.flush_keyspace(s.ip_addr, ks)
    for pk in range(200, 400):
        await cql.run_async(insert, [pk, b'\x00' * 512])
    for s in servers:
        await manager.api.flush_keyspace(s.ip_addr, ks)

    # Enable injections.
    await manager.api.enable_injection(
        server.ip_addr, "split_pause_before_replacer", one_shot=False)
    await manager.api.enable_injection(
        server.ip_addr, "regular_compaction_pause_after_snapshot", one_shot=False)

    # Trigger split.
    await cql.run_async(
        f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")
    await manager.enable_tablet_balancing()
    await log.wait_for("Emitting resize decision of type split",
                       from_mark=mark, timeout=60)

    # Wait for split to pause before its replacer.
    await log.wait_for("split_pause_before_replacer: waiting",
                       from_mark=mark, timeout=120)

    # Enable auto-compaction so a regular task is submitted.  It captures
    # a snapshot containing the sstables (still in main, registered as
    # compacting by split) and pauses at the injection.
    await manager.api.enable_autocompaction(server.ip_addr, ks)
    # Wait for the handler to actually block (not just enter and co_return).
    await log.wait_for("regular_compaction_pause_after_snapshot: waiting",
                       from_mark=mark, timeout=120)

    # Release split replacer.  Without the fix it deregisters sstables
    # immediately; with the fix it blocks on sstable_set_lock.
    await manager.api.message_injection(
        server.ip_addr, "split_pause_before_replacer")
    await asyncio.sleep(2)

    # Release the picker.
    try:
        await manager.api.message_injection(
            server.ip_addr, "regular_compaction_pause_after_snapshot")
    except Exception:
        pass

    # Wait for outcome.
    try:
        await asyncio.sleep(10)
    except Exception:
        pass

    # Disable injections.
    try:
        await manager.api.disable_injection(server.ip_addr, "split_pause_before_replacer")
        await manager.api.disable_injection(server.ip_addr, "regular_compaction_pause_after_snapshot")
    except Exception:
        pass

    # Verify no abort.
    for marker in ("Unable to remove input SSTable", "Aborting on shard"):
        matches = await log.grep(marker, from_mark=mark)
        assert not matches, f"Race triggered: '{marker}' found in log"

# Reproducer for SCYLLADB-4775: a write selects its compaction group, then waits
# for memory. If split is acked meanwhile, because the main group it selected is
# still empty, the write lands in that main group after the ack, and the node
# aborts when the split is finalized.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_split_ack_waits_for_write_waiting_for_memory(manager: ScyllaClusterManager):
    cfg = {
        'tablet_load_stats_refresh_interval_in_seconds': 1,
        # The write is held at the injection for longer than the default write timeout.
        'write_request_timeout_in_ms': 300000,
    }
    server = await manager.server_add(config=cfg, cmdline=['--smp', '1'])
    cql = manager.get_cql()

    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        # Hold a write to the empty table after it selected the (main) compaction group.
        await manager.api.enable_injection(server.ip_addr, "table_apply_wait_for_memory", one_shot=True, parameters={'table': 'test'})
        write = asyncio.ensure_future(cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES (0, 0)", timeout=300))
        await manager.api.wait_for_injection_enter(server.ip_addr, "table_apply_wait_for_memory")

        await manager.api.enable_injection(server.ip_addr, "tablet_split_finalization_postpone", one_shot=False)
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")
        await manager.enable_tablet_balancing()

        await log.wait_for('Detected new split decision for table', from_mark=mark)
        # Give the split monitor time to check whether the table is split ready. The
        # check is retried without delay, so the split would be acked well within that.
        await asyncio.sleep(5)
        assert not await log.grep('Setting split ready sequence number', from_mark=mark), \
            "split was acked while a write to the main compaction group was pending"

        await manager.api.message_injection(server.ip_addr, "table_apply_wait_for_memory")
        await write

        await log.wait_for('Setting split ready sequence number', from_mark=mark)
        await manager.api.disable_injection(server.ip_addr, "tablet_split_finalization_postpone")
        await log.wait_for('Detected tablet split for table', from_mark=mark)

        assert await get_tablet_count(manager, server, ks, 'test') == 2
        rows = await cql.run_async(f"SELECT pk, c FROM {ks}.test")
        assert [(r.pk, r.c) for r in rows] == [(0, 0)]


# A repair which starts while a tablet split is pending writes one sstable per half of the
# tablet, so the sstables it adds need no split compaction and the replica stays split.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_during_pending_split_needs_no_split_compaction(manager: ScyllaClusterManager):
    cfg = {'tablet_load_stats_refresh_interval_in_seconds': 1}
    # Hints would bring the missed writes back before repair does.
    cmdline = ['--smp', '1', '--hinted-handoff-enabled', '0']
    servers = await manager.servers_add(2, config=cfg, cmdline=cmdline, auto_rack_dc="dc1")
    behind, ahead = servers
    cql = manager.get_cql()

    ks = await create_new_test_keyspace(cql,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}"
            " AND tablets = {'initial': 1}")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")

    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]

    # Keep the split decision pending. Both replicas are empty, so they ack the split at once.
    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, "tablet_resize_finalization_postpone", one_shot=False) for s in servers])
    await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")
    for log, mark in zip(logs, marks):
        await log.wait_for(f"Setting split ready sequence number to .* for table {ks}.test", from_mark=mark)

    # One replica misses the writes, so that repair has to send it rows of both halves.
    keys = range(100)
    await manager.api.enable_injection(behind.ip_addr, "database_apply", one_shot=False, parameters={"ks_name": ks, "cf_name": "test", "what": "throw"})
    stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ONE
    await asyncio.gather(*[cql.run_async(stmt, (k, k)) for k in keys])
    await manager.api.disable_injection(behind.ip_addr, "database_apply")
    await manager.api.flush_keyspace(ahead.ip_addr, ks)

    marks = [await log.mark() for log in logs]
    await manager.api.tablet_repair(behind.ip_addr, ks, "test", "all")
    assert await get_tablet_count(manager, behind, ks, 'test') == 1

    await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, "tablet_resize_finalization_postpone") for s in servers])
    for log, mark in zip(logs, marks):
        await log.wait_for(f"Detected tablet split for table {ks}.test", from_mark=mark)

    # The table was empty when the split decision came, and later writes went to split-ready
    # groups, so no split compaction ran on either replica, before or after the repair.
    for host in await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60):
        history = await cql.run_async(f"SELECT compaction_type FROM system.compaction_history "
                                      f"WHERE keyspace_name = '{ks}' AND columnfamily_name = 'test' ALLOW FILTERING", host=host)
        assert [r.compaction_type for r in history if r.compaction_type == 'Split'] == []

    # The repaired replica alone serves all the rows.
    await manager.server_stop_gracefully(ahead.server_id)
    rows = await cql.run_async(SimpleStatement(f"SELECT pk, c FROM {ks}.test BYPASS CACHE", consistency_level=ConsistencyLevel.ONE))
    assert sorted((r.pk, r.c) for r in rows) == [(k, k) for k in keys]


# Disabling tablet resize revokes the pending split decision and keeps the tablet count fixed
# until resize is enabled again.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_resize_disabling(manager: ScyllaClusterManager):
    server = await manager.server_add(config={'tablet_load_stats_refresh_interval_in_seconds': 1})
    cql = manager.get_cql()

    ks = await create_new_test_keyspace(cql,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
            " AND tablets = {'initial': 1}")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
    table_id = await manager.get_table_or_view_id(ks, 'test')

    async def resize_type():
        await read_barrier(manager.api, server.ip_addr)
        rows = await cql.run_async(f"SELECT resize_type FROM system.tablets WHERE table_id = {table_id} LIMIT 1")
        return rows[0].resize_type

    async def split_pending():
        return True if await resize_type() == 'split' else None

    # Quiescing completes every resize which the load balancer wants, so the tablet count
    # after it tells whether a split was wanted.
    async def quiesced_tablet_count():
        await manager.api.quiesce_topology(server.ip_addr)
        assert await resize_type() == 'none'
        return await get_tablet_count(manager, server, ks, 'test')

    assert await manager.api.get_tablet_resize_enabled(server.ip_addr)

    # Holds the finalization, so that the split decision stays pending.
    await manager.api.enable_injection(server.ip_addr, "tablet_resize_finalization_postpone", one_shot=False)
    await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")
    await wait_for(split_pending, time.time() + 60)

    # The pending split is revoked by the time the call returns.
    await manager.api.disable_tablet_resize(server.ip_addr)
    assert not await manager.api.get_tablet_resize_enabled(server.ip_addr)
    assert await resize_type() == 'none'
    await manager.api.disable_injection(server.ip_addr, "tablet_resize_finalization_postpone")
    assert await quiesced_tablet_count() == 1

    # No new split is started.
    await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 4}}")
    assert await quiesced_tablet_count() == 1

    await manager.api.enable_tablet_resize(server.ip_addr)
    assert await manager.api.get_tablet_resize_enabled(server.ip_addr)
    assert await quiesced_tablet_count() == 4


# Disabling tablet balancing revokes the pending split decision, so quiescing the topology doesn't
# wait for a split which the load balancer can't make progress on.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_balancing_disabling_revokes_resize(manager: ScyllaClusterManager):
    server = await manager.server_add(config={'tablet_load_stats_refresh_interval_in_seconds': 1})
    cql = manager.get_cql()

    ks = await create_new_test_keyspace(cql,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
            " AND tablets = {'initial': 1}")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
    table_id = await manager.get_table_or_view_id(ks, 'test')

    async def resize_type():
        await read_barrier(manager.api, server.ip_addr)
        rows = await cql.run_async(f"SELECT resize_type FROM system.tablets WHERE table_id = {table_id} LIMIT 1")
        return rows[0].resize_type

    async def split_pending():
        return (await resize_type() == 'split') or None

    # Holds the finalization, so that the split decision stays pending.
    await manager.api.enable_injection(server.ip_addr, "tablet_resize_finalization_postpone", one_shot=False)
    await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")
    await wait_for(split_pending, time.time() + 60)

    await manager.api.disable_tablet_balancing(server.ip_addr)
    assert await resize_type() == 'none'
    await manager.api.disable_injection(server.ip_addr, "tablet_resize_finalization_postpone")

    await asyncio.wait_for(manager.api.quiesce_topology(server.ip_addr), timeout=60)
    assert await resize_type() == 'none'
    assert await get_tablet_count(manager, server, ks, 'test') == 1

    await manager.api.enable_tablet_balancing(server.ip_addr)
    await manager.api.quiesce_topology(server.ip_addr)
    assert await get_tablet_count(manager, server, ks, 'test') == 2
