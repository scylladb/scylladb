#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from cassandra.query import SimpleStatement, ConsistencyLevel

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import read_barrier
from test.pylib.tablets import get_tablet_replicas
from test.pylib.util import wait_for, wait_for_view
from test.pylib.internal_types import ServerInfo
from test.cluster.util import new_test_keyspace, new_test_table, wait_for_cql_and_get_hosts

import asyncio
import logging
import os
import time
import re
import shutil
import pytest

logger = logging.getLogger(__name__)

FAIL_PROCESSING = "view_update_generator_consume_staging_sstable"
PAUSE_REGISTRATOR = "view_building_worker_pause_before_starting_staging_registrator"


async def assert_row_count_on_host(cql, host, ks, table, row_count):
    stmt = SimpleStatement(f"SELECT * FROM {ks}.{table}", consistency_level = ConsistencyLevel.LOCAL_ONE)
    rows = await cql.run_async(stmt, host=host)
    assert len(rows) == row_count

async def get_table_dir(manager: ScyllaClusterManager, server: ServerInfo, ks: str, table: str):
    workdir = await manager.server_get_workdir(server.server_id)
    ks_dir = os.path.join(workdir, "data", ks)

    table_pattern = re.compile(f"{table}-")
    for root, dirs, files in os.walk(ks_dir):
        for d in dirs:
            if table_pattern.match(d):
                return os.path.join(root, d)

async def delete_table_sstables(manager: ScyllaClusterManager, server: ServerInfo, ks: str, table: str):
    table_dir = await get_table_dir(manager, server, ks, table)
    for root, dirs, files in os.walk(table_dir):
        for file in files:
            path = os.path.join(root, file)
            os.remove(path)
        break # break unconditionally here to remove only files in `table_dir`

async def create_table_with_staging_sstables(manager: ScyllaClusterManager, node: ServerInfo, ks: str, rows: int) -> str:
    """
    Creates {ks}.tab with a view, {ks}.mv, and loads rows to it with nodetool refresh.
    Their sstables fail to be processed, so they stay in the staging directory,
    whose path is returned, until FAIL_PROCESSING is disabled.
    """
    cql = manager.get_cql()
    await cql.run_async(f"CREATE TABLE {ks}.tab (key int PRIMARY KEY, c int)")
    await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab "
                        "WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
    await wait_for_view(cql, "mv", 1)

    tab_dir = await get_table_dir(manager, node, ks, "tab")
    async with new_test_table(manager, ks, "key int PRIMARY KEY, c int") as src:
        insert = cql.prepare(f"INSERT INTO {src} (key, c) VALUES (?, ?)")
        await asyncio.gather(*[cql.run_async(insert, [i, i]) for i in range(rows)])
        src_name = src.split('.')[1]
        await manager.api.keyspace_flush(node.ip_addr, ks, src_name)
        for f in os.scandir(await get_table_dir(manager, node, ks, src_name)):
            if f.is_file():
                shutil.copy(f.path, os.path.join(tab_dir, "upload"))

    await manager.api.enable_injection(node.ip_addr, FAIL_PROCESSING, one_shot=False)
    await manager.api.load_new_sstables(node.ip_addr, ks, "tab")
    return os.path.join(tab_dir, "staging")

@pytest.mark.parametrize("registrator_paused", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_intranode_migration_of_staging_sstables(manager: ScyllaClusterManager, registrator_paused: bool):
    """
    Verifies that view updates are generated from staging sstables of a tablet
    which moves to another shard of the same node before they are processed.
    With registrator_paused, the new shard's request to process them is still
    queued while the tablet is cleaned up on the old shard.
    Reproduces SCYLLADB-5400.
    """
    config = {'error_injections_at_startup': [PAUSE_REGISTRATOR]} if registrator_paused else None
    node = await manager.server_add(cmdline=["--smp", "2"], config=config)
    cql, _ = await manager.get_ready_cql([node])
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          "AND tablets = {'initial': 1}") as ks:
        rows = 100
        staging_dir = await create_table_with_staging_sstables(manager, node, ks, rows)
        host, shard = (await get_tablet_replicas(manager, node, ks, "tab", 0))[0]
        await manager.api.move_tablet(node.ip_addr, ks, "tab", host, shard, host, 1 - shard, 0)
        assert os.listdir(staging_dir)
        await manager.api.disable_injection(node.ip_addr, FAIL_PROCESSING)
        if registrator_paused:
            await manager.api.message_injection(node.ip_addr, PAUSE_REGISTRATOR)

        async def left_staging():
            return not os.listdir(staging_dir) or None
        await wait_for(left_staging, time.time() + 60, label="staging directory is empty")
        async def view_complete():
            return len(await cql.run_async(f"SELECT key FROM {ks}.mv")) == rows or None
        await wait_for(view_complete, time.time() + 60, label="view has all rows")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_while_staging_sstables_are_registered(manager: ScyllaClusterManager):
    """
    Verifies that DROP TABLE doesn't deadlock with a tablet migration which
    registers staging sstables, while the registrator waits for group0 to create
    the task of an earlier sstable. Reproduces SCYLLADB-7766.
    """
    cmdline = ["--smp", "2"]
    property_file = {"dc": "dc1", "rack": "r1"}
    src = await manager.server_add(cmdline=cmdline, property_file=property_file)
    await manager.get_ready_cql([src])
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          "AND tablets = {'initial': 2}") as ks:
        await create_table_with_staging_sstables(manager, src, ks, rows=100)
        dst = await manager.server_add(cmdline=cmdline, property_file=property_file, config={'error_injections_at_startup': [PAUSE_REGISTRATOR]})
        cql, [src_host, _] = await manager.get_ready_cql([src, dst])
        await manager.disable_tablet_balancing()
        dst_id = await manager.get_host_id(dst.server_id)
        await manager.api.wait_for_injection_enter(dst.ip_addr, PAUSE_REGISTRATOR)

        async def move_tablet(token):
            host, shard = (await get_tablet_replicas(manager, src, ks, "tab", token))[0]
            await manager.api.move_tablet(src.ip_addr, ks, "tab", host, shard, dst_id, 0, token)

        # Queue the sstable of the first tablet for the registrator.
        await move_tablet(-1)

        # Stop the second one before its sstable is registered.
        pause_stream = "stream_sstables_pause_before_adding_sstable"
        await manager.api.enable_injection(dst.ip_addr, pause_stream, one_shot=False)
        move = asyncio.create_task(move_tablet(1))
        await manager.api.wait_for_injection_enter(dst.ip_addr, pause_stream)

        # Stop the DROP while it is applied, so that the registrator has to wait for it.
        await cql.run_async(f"DROP MATERIALIZED VIEW {ks}.mv", host=src_host)
        await read_barrier(manager.api, dst.ip_addr)
        pause_drop = "schema_applier_pause_before_commit"
        await manager.api.enable_injection(dst.ip_addr, pause_drop, one_shot=True)
        drop = asyncio.ensure_future(cql.run_async(f"DROP TABLE {ks}.tab", host=src_host, timeout=120))
        await manager.api.wait_for_injection_enter(dst.ip_addr, pause_drop)
        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        await manager.api.message_injection(dst.ip_addr, PAUSE_REGISTRATOR)
        await log.wait_for(f"{PAUSE_REGISTRATOR}: message received", from_mark=mark, timeout=60)

        await manager.api.message_injection(dst.ip_addr, pause_stream)
        await log.wait_for("Loaded sstable .* successfully", from_mark=mark, timeout=60)
        await manager.api.message_injection(dst.ip_addr, pause_drop)

        await drop
        await read_barrier(manager.api, dst.ip_addr, timeout=60)
        # The migration may fail, as its table is gone.
        await asyncio.wait([move])

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_while_tablet_cleanup_waits_for_registrator(manager: ScyllaClusterManager):
    """
    Verifies that the cleanup of a tablet doesn't use a table which is dropped
    while the cleanup waits for the registrator of staging sstables. The cleanup
    has to fail, and not to clean up a new table. Reproduces SCYLLADB-7767.
    """
    cmdline = ["--smp", "2", "--logger-log-level", "view_building_worker=debug:raft_topology=debug"]
    property_file = {"dc": "dc1", "rack": "r1"}
    # The first node is the group0 leader. The tablet is cleaned up on the other one.
    leader = await manager.server_add(cmdline=cmdline, property_file=property_file)
    await manager.get_ready_cql([leader])
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          "AND tablets = {'initial': 1}") as ks:
        await create_table_with_staging_sstables(manager, leader, ks, rows=100)
        node = await manager.server_add(cmdline=cmdline, property_file=property_file, config={'error_injections_at_startup': [PAUSE_REGISTRATOR]})
        cql, [leader_host, _] = await manager.get_ready_cql([leader, node])
        await manager.disable_tablet_balancing()
        node_id = await manager.get_host_id(node.server_id)
        await manager.api.wait_for_injection_enter(node.ip_addr, PAUSE_REGISTRATOR)

        async def move_tablet(table, dst_shard):
            replica = (await get_tablet_replicas(manager, leader, ks, table, 0))[0]
            if replica != (node_id, dst_shard):
                await manager.api.move_tablet(leader.ip_addr, ks, table, *replica, node_id, dst_shard, 0)

        await move_tablet("tab", 0)
        await cql.run_async(f"CREATE TABLE {ks}.dropped (pk int PRIMARY KEY)", host=leader_host)
        dropped_id = await manager.get_table_id(ks, "dropped")
        # Shard 0 keeps the table alive during the cleanup, so test with the other one.
        await move_tablet("dropped", 1)
        await read_barrier(manager.api, node.ip_addr)

        # Stop the registrator in its group0 operation. No other one may take the one-shot pause.
        await manager.api.quiesce_topology(leader.ip_addr)
        pause_entry = "block_raft_add_entry_before_waiting_for_memory"
        await manager.api.enable_injection(leader.ip_addr, pause_entry, one_shot=True)
        await manager.api.message_injection(node.ip_addr, PAUSE_REGISTRATOR)
        await manager.api.wait_for_injection_enter(leader.ip_addr, pause_entry)

        log = await manager.server_open_log(node.server_id)
        mark = await log.mark()
        move = asyncio.create_task(move_tablet("dropped", 0))
        await log.wait_for(f"waiting for the registrator, table {dropped_id}", from_mark=mark, timeout=60)
        cleanup = f"Cleanup for tablet migration of {dropped_id}:0"
        assert not await log.grep(cleanup, from_mark=mark)

        await cql.run_async(f"DROP TABLE {ks}.dropped", host=leader_host)
        await read_barrier(manager.api, node.ip_addr)
        # New tables are likely to get the memory of the dropped one.
        for i in range(3):
            await cql.run_async(f"CREATE TABLE {ks}.new{i} (pk int PRIMARY KEY)", host=leader_host)
        await read_barrier(manager.api, node.ip_addr)

        await manager.api.message_injection(leader.ip_addr, pause_entry)
        _, matches = await log.wait_for(f"{cleanup} (successful|failed)", from_mark=mark, timeout=60)
        assert matches[0][1].group(1) == "failed", matches[0][0]
        await read_barrier(manager.api, node.ip_addr)
        # The migration fails, as its table is gone.
        await asyncio.wait([move])

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_staging_backlog_processed_after_restart(manager: ScyllaClusterManager):
    """
    Verifies that staging sstables are processed after node restart.
    """

    node_count = 2
    servers = await manager.servers_add(node_count, auto_rack_dc="dc1")
    cql, hosts = await manager.get_ready_cql(servers)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v int, PRIMARY KEY (key))")

        # Populate the base table
        rows = 1000
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES ({i}, {i}, 1)") for i in range(rows)])

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab "
                            "WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
        await wait_for_view(cql, 'mv', node_count)

        # Flush on node0
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "tab")
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "mv")

        # Delete sstables
        await delete_table_sstables(manager, servers[0], ks, "tab")
        await delete_table_sstables(manager, servers[0], ks, "mv")

        # Restart node0
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        # Assert that node0 has no data for base table and MV
        hosts = await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 60)
        await manager.server_stop_gracefully(servers[1].server_id)
        await assert_row_count_on_host(cql, hosts[0], ks, "tab", 0)
        await assert_row_count_on_host(cql, hosts[0], ks, "mv", 0)
        await manager.server_start(servers[1].server_id)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        # Repair the base table
        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()
        await manager.api.enable_injection(servers[0].ip_addr, "view_update_generator_consume_staging_sstable", one_shot=False)
        await manager.api.repair(servers[0].ip_addr, ks, "tab")
        await s0_log.wait_for(f"Processing {ks} failed for table tab", from_mark=s0_mark, timeout=60)
        await s0_log.wait_for(f"Finished user-requested repair for vnode keyspace={ks}", from_mark=s0_mark, timeout=60)

        # Assert view backlog on server 0
        await manager.server_stop_gracefully(servers[1].server_id)
        await assert_row_count_on_host(cql, hosts[0], ks, "tab", 1000)
        await assert_row_count_on_host(cql, hosts[0], ks, "mv", 0)
        await manager.server_start(servers[1].server_id)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        # Restart node0 with staging backlog
        s0_mark = await s0_log.mark()
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        await s0_log.wait_for(f"Processed {ks}.tab", from_mark=s0_mark, timeout=60)
        hosts = await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 60)

        # Each shard processes its own staging sstables and logs its own
        # "Processed" line, so the line above only means that one shard is
        # done. Wait until the staging backlog of all shards is gone.
        staging_dir = os.path.join(await get_table_dir(manager, servers[0], ks, "tab"), "staging")
        async def staging_empty():
            return not os.listdir(staging_dir) or None
        await wait_for(staging_empty, time.time() + 60)

        # Assert view backlog was processed on server 0. View updates from
        # staging sstables are applied before the sstables leave staging,
        # so the view is complete once the staging directory is empty.
        await manager.server_stop_gracefully(servers[1].server_id)
        await assert_row_count_on_host(cql, hosts[0], ks, "tab", 1000)
        await assert_row_count_on_host(cql, hosts[0], ks, "mv", 1000)
        await manager.server_start(servers[1].server_id)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
