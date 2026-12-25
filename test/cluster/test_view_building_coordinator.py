#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

import os
import asyncio
from contextlib import asynccontextmanager
import pytest
import time
import logging
import re

from test.pylib.util import wait_for_view, wait_for_first_completed, gather_safely, wait_for
from test.pylib.internal_types import ServerInfo, HostID
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_replica, get_tablet_replicas, get_tablet_count
from test.cluster.mv.tablets.test_mv_tablets import pin_the_only_tablet
from test.cluster.util import new_test_keyspace, get_topology_coordinator, trigger_stepdown, wait_for_cql_and_get_hosts
from test.pylib.scylla_cluster import ReplaceConfig

from cassandra.cluster import Session, ConsistencyLevel, EXEC_PROFILE_DEFAULT # type: ignore
from cassandra.cqltypes import Int32Type # type: ignore
from cassandra.policies import FallthroughRetryPolicy # type: ignore
from cassandra.query import SimpleStatement, BoundStatement # type: ignore

logger = logging.getLogger(__name__)

VIEW_BUILDING_COORDINATOR_PAUSE_MAIN_LOOP = "view_building_coordinator_pause_main_loop"
VIEW_BUILDING_WORKER_PAUSE_BUILD_RANGE_TASK = "view_building_worker_pause_build_range_task"

ROW_COUNT = 1000
ROWS_PER_PARTITION = 10

cmdline_loggers = [
    '--logger-log-level', 'storage_service=debug',
    '--logger-log-level', 'raft_topology=debug',
    '--logger-log-level', 'view_building_coordinator=debug',
    '--logger-log-level', 'view_building_worker=debug',
    '--logger-log-level', 'load_balancer=debug',
]

async def mark_all_servers(manager: ScyllaClusterManager) -> list[int]:
    servers = await manager.running_servers()
    logs = await asyncio.gather(*(manager.server_open_log(s.server_id) for s in servers))
    return await asyncio.gather(*(l.mark() for l in logs))

async def pause_view_build_coordinator(manager: ScyllaClusterManager):
    """Pause view build coordinator."""
    servers = await manager.running_servers()
    await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, VIEW_BUILDING_COORDINATOR_PAUSE_MAIN_LOOP, one_shot=True) for s in servers))

async def unpause_view_build_coordinator(manager: ScyllaClusterManager):
    """Unpause the view build coordinator."""
    servers = await manager.running_servers()
    await asyncio.gather(*(manager.api.message_injection(s.ip_addr, VIEW_BUILDING_COORDINATOR_PAUSE_MAIN_LOOP) for s in servers))
    await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, VIEW_BUILDING_COORDINATOR_PAUSE_MAIN_LOOP) for s in servers))

async def pause_view_building_tasks(manager: ScyllaClusterManager, token: int | None = None, pause_all: bool = True):
    servers = await manager.running_servers()
    params = {}
    if token is not None:
        params["token"] = token
    await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, VIEW_BUILDING_WORKER_PAUSE_BUILD_RANGE_TASK, one_shot=pause_all, parameters=params) for s in servers))

async def unpause_view_building_tasks(manager: ScyllaClusterManager):
    servers = await manager.running_servers()
    await asyncio.gather(*(manager.api.message_injection(s.ip_addr, VIEW_BUILDING_WORKER_PAUSE_BUILD_RANGE_TASK) for s in servers))
    await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, VIEW_BUILDING_WORKER_PAUSE_BUILD_RANGE_TASK) for s in servers))

async def wait_for_message_on_any_server(manager: ScyllaClusterManager, message: str, marks: list[int]):
    servers = await manager.running_servers()
    logs = await asyncio.gather(*(manager.server_open_log(s.server_id) for s in servers))
    assert len(servers) == len(marks)
    await wait_for_first_completed([l.wait_for(message, from_mark=m, timeout=60) for l, m in zip(logs, marks)])

async def wait_for_some_view_build_tasks_to_get_stuck(manager: ScyllaClusterManager, marks: list[int]):
    return await wait_for_message_on_any_server(manager, "do_build_range: paused, waiting for message", marks)

async def populate_base_table(cql: Session, ks: str, tbl: str):
    for i in range(ROW_COUNT):
        await cql.run_async(f"INSERT INTO {ks}.{tbl} (key, c, v) VALUES ({i // ROWS_PER_PARTITION}, {i % ROWS_PER_PARTITION}, '{i}')")

async def check_view_contents(cql: Session, ks: str, table: str, view: str, partition_list: list[int] | None = None, clustering_key: str = "c"):
    where_clause = ""
    if partition_list:
        where_clause = f"WHERE key in ({','.join(map(str, partition_list))})"
    expected_rows = set(await cql.run_async(f"SELECT key, {clustering_key}, v FROM {ks}.{table} {where_clause}"))
    rows = set(await cql.run_async(f"SELECT key, {clustering_key}, v FROM {ks}.{view}"))
    assert rows == expected_rows

#############
### TESTS ###
#############

async def test_build_no_data(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
    ])
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                         "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")
        await wait_for_view(cql, 'mv_cf_view', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view")

async def test_build_one_view(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
    ])
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                         "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")
        await wait_for_view(cql, 'mv_cf_view', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view")

async def test_build_filtered_view(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers)
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key in (1, 4, 9) AND v IS NOT NULL PRIMARY KEY (c, key, v) ")
        await wait_for_view(cql, 'mv_cf_view', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view", partition_list=[1, 4, 9])


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_build_two_views(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
    ])
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        await pause_view_build_coordinator(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view1 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view2 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await unpause_view_build_coordinator(manager)

        await wait_for_view(cql, 'mv_cf_view1', node_count)
        await wait_for_view(cql, 'mv_cf_view2', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view1")
        await check_view_contents(cql, ks, "tab", "mv_cf_view2")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_add_view_while_build_in_progress(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
    ])
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view1 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view2 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await unpause_view_building_tasks(manager)

        await wait_for_view(cql, 'mv_cf_view1', node_count)
        await wait_for_view(cql, 'mv_cf_view2', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view1")
        await check_view_contents(cql, ks, "tab", "mv_cf_view2")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_add_view_after_view_build_flush_races_with_delete(manager: ScyllaClusterManager):
    server = await manager.server_add(cmdline=cmdline_loggers, property_file={"dc": "dc1", "rack": "r1"})
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES (0, 0, '0')")

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        await manager.api.enable_injection(server.ip_addr, "view_building_worker_pause_state_observer", one_shot=False)
        await manager.api.enable_injection(server.ip_addr, "view_building_worker_pause_after_flush_before_recording_flushed_views", one_shot=True)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view1 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await log.wait_for("view_building_worker_pause_after_flush_before_recording_flushed_views: waiting for message", from_mark=mark, timeout=60)

        # The delete happens after the base-table flush used for view building, but before the
        # second view exists. The first view gets a normal delete update; the second one must be
        # built from a later flush, otherwise it can resurrect the deleted row from the flushed SSTable.
        await cql.run_async(f"DELETE FROM {ks}.tab WHERE key = 0 AND c = 0")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view2 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")
        await manager.api.disable_injection(server.ip_addr, "view_building_worker_pause_after_flush_before_recording_flushed_views")
        await manager.api.disable_injection(server.ip_addr, "view_building_worker_pause_state_observer")

        await wait_for_view(cql, 'mv_cf_view1', 1)
        await wait_for_view(cql, 'mv_cf_view2', 1)
        await check_view_contents(cql, ks, "tab", "mv_cf_view1")
        await check_view_contents(cql, ks, "tab", "mv_cf_view2")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_remove_some_view_while_build_in_progress(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers)
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view1 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view2 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        await cql.run_async(f"DROP MATERIALIZED VIEW {ks}.mv_cf_view2")

        await unpause_view_building_tasks(manager)

        await wait_for_view(cql, 'mv_cf_view1', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view1")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_abort_building_by_remove_view(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers)
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        await cql.run_async(f"DROP MATERIALIZED VIEW {ks}.mv_cf_view")

        await unpause_view_building_tasks(manager)

        views = await cql.run_async(f"SELECT * FROM system_schema.views WHERE keyspace_name = '{ks}'")
        assert len(views) == 0

@pytest.mark.parametrize("change", ["add", "rename"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_alter_base_schema_while_build_in_progress(manager: ScyllaClusterManager, change: str):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers)
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        if change == "add":
            await cql.run_async(f"ALTER TABLE {ks}.tab ADD u text")
        elif change == "rename":
            await cql.run_async(f"ALTER TABLE {ks}.tab RENAME c TO renamed_c")

        await unpause_view_building_tasks(manager)

        await wait_for_view(cql, 'mv_cf_view', node_count)
        if change == "add":
            await check_view_contents(cql, ks, "tab", "mv_cf_view")
            added_column = await cql.run_async(f"SELECT u FROM {ks}.mv_cf_view")
            assert added_column[0].u is None  # The new column should be present but not populated
        elif change == "rename":
            await check_view_contents(cql, ks, "tab", "mv_cf_view", clustering_key="renamed_c")

@pytest.mark.parametrize("change", ["increase", "decrease"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_change_rf_while_build_in_progress(manager: ScyllaClusterManager, change: str):
    if change == "increase":
        node_count = 2
        rack_layout = ["rack1", "rack2"]
        old_rf = ["rack1"]
        new_rf = ["rack1", "rack2"]
    elif change == "decrease":
        node_count = 3
        rack_layout = ["rack1", "rack1", "rack2"]
        old_rf = ["rack1", "rack2"]
        new_rf = ["rack1"]
    else:
        assert False

    property_file = [{"dc": "dc1", "rack": rack} for rack in rack_layout]
    servers = await manager.servers_add(node_count, config={"enable_tablets": "true"}, cmdline=cmdline_loggers,
                                        property_file=property_file)
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': {old_rf}}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': {new_rf}}}")

        await unpause_view_building_tasks(manager)

        await wait_for_view(cql, 'mv_cf_view', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view")

@pytest.mark.parametrize("operation", ["add", "remove", "decommission", "replace"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_node_operation_during_view_building(manager: ScyllaClusterManager, operation: str):
    if operation == "remove" or operation == "decommission":
        node_count = 4
        rack_layout = ["rack1", "rack2", "rack3", "rack3"]
    else:
        node_count = 3
        rack_layout = ["rack1", "rack2", "rack3"]

    property_file = [{"dc": "dc1", "rack": rack} for rack in rack_layout]
    servers = await manager.servers_add(node_count, config={"enable_tablets": "true"},
                                        cmdline=cmdline_loggers,
                                        property_file=property_file)

    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")      
        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        if operation == "add":
            property_file = servers[-1].property_file()
            await manager.server_add(config={"enable_tablets": "true"}, cmdline=cmdline_loggers, property_file=property_file)
            node_count = node_count + 1
        elif operation == "remove":
            await manager.server_stop_gracefully(servers[-1].server_id)
            await manager.remove_node(servers[0].server_id, servers[-1].server_id)
            node_count = node_count - 1
        elif operation == "decommission":
            await manager.decommission_node(servers[-1].server_id)
            node_count = node_count - 1
        elif operation == "replace":
            property_file = servers[-1].property_file()
            await manager.server_stop_gracefully(servers[-1].server_id)
            replace_cfg = ReplaceConfig(replaced_id = servers[-1].server_id, reuse_ip_addr = False, use_host_id = True)
            await manager.server_add(replace_cfg, config={"enable_tablets": "true"}, cmdline=cmdline_loggers,
                                     property_file=property_file)

        await unpause_view_building_tasks(manager)
        await wait_for_view(cql, 'mv_cf_view', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_leader_change_while_building(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
    ])
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view1 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        coord = await get_topology_coordinator(manager)
        coord_idx = host_ids.index(coord)
        await trigger_stepdown(manager, servers[coord_idx])

        await unpause_view_building_tasks(manager)

        await wait_for_view(cql, 'mv_cf_view1', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view1")

@pytest.mark.xfail
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_while_building(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
    ])
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view1 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        await cql.run_async(f"TRUNCATE {ks}.tab")

        await unpause_view_building_tasks(manager)

        await wait_for_view(cql, 'mv_cf_view1', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view1")

@pytest.mark.parametrize("view_action", ["finish_build", "drop_while_building"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_scylla_views_builds_in_progress(manager: ScyllaClusterManager, view_action):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
    ])
    cql, hosts = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async def check_scylla_views_builds_in_progress(expect_zero_rows: bool):
        async def check():
            for h in hosts:
                result = await cql.run_async("SELECT * FROM system.scylla_views_builds_in_progress", host=h)
                has_zero_rows = len(result) == 0
                if has_zero_rows != expect_zero_rows:
                    return None
            return True
        await wait_for(check, time.time() + 60)

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view1 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        await check_scylla_views_builds_in_progress(expect_zero_rows=False)

        if view_action == "drop_while_building":
            await cql.run_async(f"DROP MATERIALIZED VIEW {ks}.mv_cf_view1")

        await unpause_view_building_tasks(manager)

        if view_action == "finish_build":
            await wait_for_view(cql, 'mv_cf_view1', node_count)
            await check_view_contents(cql, ks, "tab", "mv_cf_view1")

        await check_scylla_views_builds_in_progress(expect_zero_rows=True)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_view_building_while_tablet_streaming_fail(manager: ScyllaClusterManager):
    servers = [await manager.server_add(cmdline=cmdline_loggers)]
    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1};") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "tab")

        servers.append(await manager.server_add(cmdline=cmdline_loggers))
        s1_host_id = await manager.get_host_id(servers[1].server_id)

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        tablet_token = 0 # Doesn't matter since there is one tablet
        replica = await get_tablet_replica(manager, servers[0], ks, 'tab', tablet_token)
        await manager.api.enable_injection(servers[0].ip_addr, "stream_tablet_fail", one_shot=False)
        await manager.api.enable_injection(servers[0].ip_addr, "stream_tablet_move_to_cleanup", one_shot=False)
        await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, VIEW_BUILDING_WORKER_PAUSE_BUILD_RANGE_TASK) for s in servers))
        await manager.api.move_tablet(servers[0].ip_addr, ks, "tab", replica[0], replica[1], s1_host_id, 0, tablet_token)

        await wait_for_view(cql, 'mv_cf_view', 2)
        await check_view_contents(cql, ks, "tab", "mv_cf_view")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_view_building_failure(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
    ])
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        await manager.api.enable_injection(servers[1].ip_addr, "do_build_range_fail", one_shot=False)
        s1_log = await manager.server_open_log(servers[1].server_id)
        s1_mark = await s1_log.mark()

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                         "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await s1_log.wait_for(f"do_build_range failed due to error injection", from_mark=s1_mark, timeout=60)
        await manager.api.disable_injection(servers[1].ip_addr, "do_build_range_fail")

        await wait_for_view(cql, 'mv_cf_view', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view")

# Reproduces scylladb/scylladb#25912
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_concurrent_tablet_migrations(manager: ScyllaClusterManager):
    """
    The test creates a situation where a single tablet is replicated across
    multiple DCs / racks, and all those tablet replicas are eligible for migration.
    As described in scylladb/scylladb#25912, the tablet load balancer computes
    plans for each DC independently and, in each DC, it may decide to migrate
    a replica of the same tablet. However, the system.tablets schema only allows
    migration of only one replica of a tablet at a time, so only one of those
    generated migrations will "win" and will actually proceed. This confused
    the view build coordinator because it reacted to all of the proposed migrations
    by cancelling the view building task associated with the to-be-migrated base
    replica, but the tasks aborted due to the migrations that "lost" may never
    be resumed, resulting in a view which never gets built.

    Scenario:
    - Create a 3 node cluster, with two DCs, two racks in the first DC and one rack
      in the second DC. One node in each rack
    - Create a keyspace with one replica in each rack
    - Pause tablet load balancing and view building
    - Within that keyspace, create a base table and a colocated view with two tablets
    - Add one more node to each rack (cluster has 6 nodes in total afterwards)
    - Unpause tablet load balancing
    - Wait until tablets are evenly distributed
    - Unpause view building
    - Wait until the view is built

    At the moment when tablet load balancing is unpaused, the tablet load balancer
    should be in a situation where it should consider moving a replica of a tablet
    in each rack, generating 3 conflicting plans.
    """

    rack_property_files = [
        {'dc': 'dc1', 'rack': 'rack1'},
        {'dc': 'dc1', 'rack': 'rack2'},
        {'dc': 'dc2', 'rack': 'rack3'},
    ]

    servers = []
    for property_file in rack_property_files:
        servers.append(await manager.server_add(property_file=property_file, cmdline=cmdline_loggers))

    await manager.servers_see_each_other(servers)
    await manager.disable_tablet_balancing()
    await pause_view_building_tasks(manager)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1} AND tablets = {'initial': 2}") as ks:
        cql = manager.get_cql()

        # The base and the view are colocated, so their tablets are always migrated together.
        # With 2 tablets per table and RF=3, we will have 2 tablet groups (base+view) per node.
        await cql.run_async(f"CREATE TABLE {ks}.base (pk int, ck int, v int, PRIMARY KEY (pk, ck))")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT pk, ck, v FROM {ks}.base WHERE ck IS NOT NULL AND v IS NOT NULL PRIMARY KEY (pk, v, ck)")

        async def get_nodes_which_are_tablet_replicas():
            all_tablet_replicas = await get_all_tablet_replicas(manager, servers[0], ks, 'base')
            return frozenset(r[0] for tablet in all_tablet_replicas for r in tablet.replicas)

        # Add one more node to each rack. Load balancing is disabled so new nodes should not get new tablets.
        for property_file in rack_property_files:
            servers.append(await manager.server_add(property_file=property_file, cmdline=cmdline_loggers))
        assert len(await get_nodes_which_are_tablet_replicas()) == 3

        await manager.enable_tablet_balancing()

        # The effect of unpausing the balancer should be that all replicas are distributed evenly between nodes
        # (1 base + 1 view tablet for each node).
        async def tablets_are_evenly_distributed():
            if len(await get_nodes_which_are_tablet_replicas()) == 6:
                return True

        await wait_for(tablets_are_evenly_distributed, time.time() + 60)

        await unpause_view_building_tasks(manager)
        await wait_for_view(cql, "mv", len(servers))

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

async def assert_row_count_on_host(cql, host, ks, table, row_count):
    stmt = SimpleStatement(f"SELECT * FROM {ks}.{table}", consistency_level = ConsistencyLevel.LOCAL_ONE)
    rows = await cql.run_async(stmt, host=host)
    assert len(rows) == row_count

# Reproducer for issue scylla-enterprise#4572
# This test triggers file-based streaming of staging sstables
# and expects that view updates are generated after the streaming is finished.
# Staging sstables are created by removing table's normal sstables and repairing it.
# Then processing staging sstables is prevented using error injection and the tablet is
# migrated to a new node, which will receive the staging sstables via file streaming.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_file_streaming(manager: ScyllaClusterManager):
    node_count = 2
    smp = 2
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers + [f'--smp={smp}'], property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
    ])
    cql, hosts = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 2}} AND tablets = {{'initial': 1}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v int, PRIMARY KEY (key))")

        # Populate the base table
        rows = 1000
        for i in range(rows):
            await cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES ({i}, {i}, 1)")

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab "
                        "WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key) ")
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

        # Assert that node0 has no data for base table and MV
        hosts = await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 30)
        await manager.server_stop_gracefully(servers[1].server_id)
        await assert_row_count_on_host(cql, hosts[0], ks, "tab", 0)
        await assert_row_count_on_host(cql, hosts[0], ks, "mv", 0)
        await manager.server_start(servers[1].server_id)

        # Repair the base table
        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()
        await manager.api.enable_injection(servers[0].ip_addr, "view_update_generator_consume_staging_sstable", one_shot=False)
        await manager.api.repair(servers[0].ip_addr, ks, "tab")
        await s0_log.wait_for(f"Processing {ks} failed for table tab", from_mark=s0_mark, timeout=60)
        await s0_log.wait_for(f"Finished user-requested repair for tablet keyspace={ks}", from_mark=s0_mark, timeout=60)

        await manager.server_stop_gracefully(servers[1].server_id)
        await assert_row_count_on_host(cql, hosts[0], ks, "tab", 1000)
        await assert_row_count_on_host(cql, hosts[0], ks, "mv", 0)
        await manager.server_start(servers[1].server_id)

        # Add node3
        await manager.disable_tablet_balancing()
        new_server = await manager.server_add(cmdline=cmdline_loggers + ['--logger-log-level', 'view_update_generator=trace'], property_file={"dc": "dc1", "rack": "r1"})

        s0_host_id = await manager.get_host_id(servers[0].server_id)
        tablet_token = 0 # Doesn't matter since there is one tablet
        async def get_tablet_replica_for_s0():
            replicas = await get_tablet_replicas(manager, servers[0], ks, "tab", tablet_token)
            for replica in replicas:
                if replica[0] == s0_host_id:
                    return replica
            return None

        s3_log = await manager.server_open_log(new_server.server_id)
        s3_mark = await s3_log.mark()

        # Move tablet from node0 to node3
        src_replica = await get_tablet_replica_for_s0()
        if not src_replica:
            assert False, "no replica"
        s3_host_id = await manager.get_host_id(new_server.server_id)
        await manager.api.move_tablet(servers[0].ip_addr, ks, "tab", src_replica[0], src_replica[1], s3_host_id, 0, tablet_token)
        # Without the fix for issue scylla-enterprise#4572 following line times out and ...
        await s3_log.wait_for(f"Processed {ks}.tab:", from_mark=s3_mark, timeout=60)

        # View updates generated by staging sstables aren't awaited in the consumer.
        # So it's possible that the view building task is finished but not all view updates were
        # written. To remove the flakiness we can wait until scylla_database_view_update_backlog metric drops to 0.
        # The metric tracks the memory used by view updates generated by the local node, so we query
        # it on new_server, which generated the updates from the migrated staging sstable.
        # Fixes scylladb/scylladb#26683
        async def view_updates_drained():
            local_metrics = await manager.metrics.query(new_server.ip_addr)
            for shard in range(smp):
                backlog = local_metrics.get("scylla_database_view_update_backlog", {'shard':str(shard)})
                if backlog > 0:
                    return None
            return True
        await wait_for(view_updates_drained, deadline=time.time() + 30)

        new_hosts = await wait_for_cql_and_get_hosts(cql, [new_server], time.time() + 30)
        await asyncio.gather(*(manager.server_stop_gracefully(s.server_id) for s in servers))
        await assert_row_count_on_host(cql, new_hosts[0], ks, "tab", 1000)
        # Start node0 here because view replica might not be migrated to the new node, since they are not colocated
        await manager.server_start(servers[0].server_id)
        # ... this check fails because the mv has 0 rows on the new host
        await assert_row_count_on_host(cql, new_hosts[0], ks, "mv", 1000)
        await manager.server_start(servers[1].server_id)

# Reproducer for issue scylladb#26244
# Purpose of this test is to check if staging sstables managed by `view_building_worker`
# correctly reacts to tablet merge.
#
# This test starts with 2 node cluster, a table (RF=2) with tablet count = 2 and a view.
# Scenario:
# - create staging sstables by removing sstables on node0
#   but prevent its processing by view update generator using error injection
# - suspend view building coordinator using error injection
# - create a new node 2, migrate both tablet replicas from node0 to node2
#   - at this point both staging sstables are migrated to the new node
#     and view building tasks are created for them
# - trigger tablet merge on the base table (from 2 to 1)
# - restore view building coordinator by disabling error injection
# - staging sstables should be processed now
# - the view should be consistent with the base table
#
# This test fails because of 2 reasons:
# - #1 (no support for tablet migration in staging sstables)
#   When staging sstables are migrated to node2,
#   sstable for tablet1 is on shard1 (in the view building worker) and sstable for tablet2 in on shard2.
#   When tablet merge is starting, firstly the tablet2 is migrated to shard1,
#   but its sstable stays on shard2 in the worker.
# - #2 (no support for tablet merge in staging sstables)
#   Even if both staging sstables would be on the same shard, the sstables are stored in a map indexed by
#   tablet's last token. So when there are 2 tablets, the map is
#   [last token of tablet1] -> [sstable for tablet1]
#   [last token of tablet2] -> [sstable for tablet2]
#   However after tablet merge, view building tasks of those sstables are merged into one task,
#   but the map stays the same, so one sstable won't be processed
#   because last token after tablet merge = last token of tablet2 before merge
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_staging_sstables_with_tablet_merge(manager: ScyllaClusterManager, scale_timeout):
    node_count = 2
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
    ], config={
        'tablet_load_stats_refresh_interval_in_seconds': 1,
    })
    cql, hosts = await manager.get_ready_cql(servers, timeout=scale_timeout(60),
                                             see_others_interval=scale_timeout(45))
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 2}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v int, PRIMARY KEY (key)) WITH tablets = {{'min_tablet_count': 2}}")

        assert await get_tablet_count(manager, servers[0], ks, "tab") == 2
        # Populate the base table
        rows = 1000
        for i in range(rows):
            await cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES ({i}, {i}, 1)")

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab "
                        "WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
        await wait_for_view(cql, 'mv', node_count, timeout=scale_timeout(120))
        assert await get_tablet_count(manager, servers[0], ks, "tab") == 2

        # Flush on node0
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "tab")
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "mv")

        # Delete sstables
        await delete_table_sstables(manager, servers[0], ks, "tab")
        await delete_table_sstables(manager, servers[0], ks, "mv")

        # Restart node0
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)

        # Assert that node0 has no data for base table and MV
        hosts = await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + scale_timeout(30))
        await manager.server_stop_gracefully(servers[1].server_id)
        await assert_row_count_on_host(cql, hosts[0], ks, "tab", 0)
        await assert_row_count_on_host(cql, hosts[0], ks, "mv", 0)
        await manager.server_start(servers[1].server_id)

        # Repair the base table
        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()
        await manager.api.enable_injection(servers[0].ip_addr, "view_update_generator_consume_staging_sstable", one_shot=False)
        await manager.api.repair(servers[0].ip_addr, ks, "tab")
        await s0_log.wait_for(f"Processing {ks} failed for table tab", from_mark=s0_mark, timeout=scale_timeout(60))
        await s0_log.wait_for(f"Finished user-requested repair for tablet keyspace={ks}", from_mark=s0_mark, timeout=scale_timeout(60))

        await manager.server_stop_gracefully(servers[1].server_id)
        await assert_row_count_on_host(cql, hosts[0], ks, "tab", 1000)
        await assert_row_count_on_host(cql, hosts[0], ks, "mv", 0)
        await manager.server_start(servers[1].server_id)

        # Add node3
        await manager.disable_tablet_balancing()
        new_server = await manager.server_add(cmdline=cmdline_loggers + ['--logger-log-level', 'view_update_generator=trace'], property_file={"dc": "dc1", "rack": "r1"}, config={
            'tablet_load_stats_refresh_interval_in_seconds': 1,
        })

        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, "view_building_coordinator_skip_main_loop", one_shot=False) for s in servers + [new_server]))
        s3_log = await manager.server_open_log(new_server.server_id)
        s3_mark = await s3_log.mark()

        s0_host_id = await manager.get_host_id(servers[0].server_id)
        replicas = await get_all_tablet_replicas(manager, servers[0], ks, "tab")
        for tablet_replica in replicas:
            def get_tablet_replica_for_s0():
                for r in tablet_replica.replicas:
                    if r[0] == s0_host_id:
                        return r
                return None
            src_replica = get_tablet_replica_for_s0()

            if not src_replica:
                assert False, "no replica"

            s3_host_id = await manager.get_host_id(new_server.server_id)
            await manager.api.move_tablet(servers[0].ip_addr, ks, "tab", src_replica[0], src_replica[1], s3_host_id, src_replica[1], tablet_replica.last_token)

        async def tablet_count_is(expected_tablet_count):
            new_tablet_count = await get_tablet_count(manager, servers[0], ks, 'tab')
            if new_tablet_count == expected_tablet_count:
                return True

        await manager.enable_tablet_balancing()
        assert await get_tablet_count(manager, servers[0], ks, "tab") == 2
        await cql.run_async(f"ALTER TABLE {ks}.tab WITH tablets = {{'min_tablet_count': 1}}")
        await wait_for(lambda: tablet_count_is(1), time.time() + scale_timeout(60))

        await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, "view_building_coordinator_skip_main_loop") for s in servers + [new_server]))
        # The test fails here because of no support for tablet migration for staging sstables stored in view_building_worker. (#1)
        await s3_log.wait_for(f"Processed {ks}.tab:", from_mark=s3_mark, timeout=scale_timeout(60))
        await asyncio.sleep(1)

        new_hosts = await wait_for_cql_and_get_hosts(cql, [new_server], time.time() + scale_timeout(30))
        await asyncio.gather(*(manager.server_stop_gracefully(s.server_id) for s in servers))
        await assert_row_count_on_host(cql, new_hosts[0], ks, "tab", 1000)
        await manager.server_start(servers[0].server_id)
        # And also fails here because not all staging sstables are processed after tablet merge. (#2)
        await assert_row_count_on_host(cql, new_hosts[0], ks, "mv", 1000)
        await manager.server_start(servers[1].server_id)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_migration_during_view_building(manager: ScyllaClusterManager):
    node_count = 1
    server = new_server = await manager.server_add(cmdline=cmdline_loggers, property_file={"dc": "dc1", "rack": "r1"})
    cql, _ = await manager.get_ready_cql([server])
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c)) WITH tablets = {{'min_tablet_count': 1}}")
        await populate_base_table(cql, ks, "tab")

        new_server = await manager.server_add(cmdline=cmdline_loggers, property_file={"dc": "dc1", "rack": "r1"})

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view1 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        s2_host_id = await manager.get_host_id(new_server.server_id)
        replica = await get_tablet_replica(manager, server, ks, "tab", 0)
        await manager.api.move_tablet(server.ip_addr, ks, "tab", replica[0], replica[1], s2_host_id, replica[1], 0)

        await unpause_view_building_tasks(manager)

        await wait_for_view(cql, 'mv_cf_view1', 2)
        await check_view_contents(cql, ks, "tab", "mv_cf_view1")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_merge_during_view_building(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
    ])
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c)) WITH tablets = {{'min_tablet_count': 2}}")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view1 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        async def tablet_count_is(expected_tablet_count):
            new_tablet_count = await get_tablet_count(manager, servers[0], ks, 'tab')
            if new_tablet_count == expected_tablet_count:
                return True

        await manager.enable_tablet_balancing()
        assert await get_tablet_count(manager, servers[0], ks, "tab") == 2
        await cql.run_async(f"ALTER TABLE {ks}.tab WITH tablets = {{'min_tablet_count': 1}}")
        await wait_for(lambda: tablet_count_is(1), time.time() + 60)

        await unpause_view_building_tasks(manager)

        await wait_for_view(cql, 'mv_cf_view1', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view1")


# Reproduces scylladb/scylladb#27363.
#
# The bug in the issue caused the view building coordinator to read the contents
# of a disengaged optional, causing undefined behavior. This also caused
# the in-memory state of the view building coordinator's task map to be polluted
# with a garbage key, which triggered a warning in view_building_state_observer.
#
# This would happen when a node becomes up - the view building coordinator
# is notified in that case so that it can send tasks to a node which was
# previously down, but it would misbehave in that case if there were no views
# to be built.
#
# We check that the observed bad behavior no longer occurs by checking that
# the view_building_state_observer no longer prints warnings.
async def test_all_good_on_node_restart(manager: ScyllaClusterManager):
    node_count = 2
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
    ])

    # Just bootstrapping two nodes is sufficient to reproduce the issue -
    # the first node receives an "up" notification when the other node
    # finishes bootstrap.

    # This sleep is unfortunate, but without it the check that follows happens
    # too quickly, before the node has the chance to reload the view build
    # coordinator state and print the error.
    await asyncio.sleep(5)

    log = await manager.server_open_log(servers[0].server_id)
    warnings = await log.grep(expr="view_building_state_observer failed with")
    assert len(warnings) == 0, f"Found view building state observer warnings: {warnings}"

# Reproduces SCYLLADB-657
#
# Test that view building does not trigger tombstone_warn_threshold warnings.
# Uses a high tablet count (2048) to create many tasks, which produces many
# tombstones when tasks are cleaned up. Verifies no warnings appear in logs.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tombstone_warn_threshold(manager: ScyllaClusterManager):
    node_count = 1
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
    ])
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': true, 'initial': 2048}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        await pause_view_build_coordinator(manager)

        logs = await asyncio.gather(*(manager.server_open_log(s.server_id) for s in servers))
        marks = await asyncio.gather(*(l.mark() for l in logs))

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view1 AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")
        await unpause_view_build_coordinator(manager)
        await wait_for_view(cql, 'mv_cf_view1', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view1")

        matches = await asyncio.gather(*(l.grep("system.view_building_tasks.*tombstone_warn_threshold", from_mark=m) for (l, m) in zip(logs, marks)))
        for server_matches in matches:
            assert len(server_matches) == 0

# Test that in presence of view update hints, view building will not be marked as finished
# Migrated from dtest materialized_views_test.py::TestMaterializedViews::test_do_not_finish_view_building_with_hints
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_do_not_finish_view_building_with_hints(manager: ScyllaClusterManager):
    node_count = 3
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, config={
        "hinted_handoff_enabled": False,
        "shadow_round_ms": 1000,
    }, auto_rack_dc="dc1")
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'enabled': true}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await populate_base_table(cql, ks, "tab")

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        # Stop two nodes while view building is paused
        await manager.server_stop_gracefully(servers[1].server_id)
        await manager.server_stop_gracefully(servers[2].server_id)

        # Unpause view building on the remaining node - it should not finish
        # because it cannot replicate view updates to the down nodes.
        await manager.api.message_injection(servers[0].ip_addr, VIEW_BUILDING_WORKER_PAUSE_BUILD_RANGE_TASK)
        await manager.api.disable_injection(servers[0].ip_addr, VIEW_BUILDING_WORKER_PAUSE_BUILD_RANGE_TASK)

        # Verifying view building does not finish while nodes are down
        result = await cql.run_async(SimpleStatement(f"SELECT * FROM system_distributed.view_build_status WHERE keyspace_name = '{ks}' AND view_name = 'mv_cf_view'",
            consistency_level=ConsistencyLevel.ONE))
        for row in result:
            assert row.status != 'SUCCESS', "View building should not finish while nodes are down"

        # Restart the stopped nodes
        await manager.server_start(servers[1].server_id)
        await manager.server_start(servers[2].server_id)

        # Wait for the view to be built and verify its content
        await wait_for_view(cql, 'mv_cf_view', node_count)
        await check_view_contents(cql, ks, "tab", "mv_cf_view")

# The test verifies that the coordinator doesn't get stuck when waiting
# for an event even if view building tasks finish almost immediately.
# To achieve this, the test needs to make sure that:
# - the view building task is started and sent to the worker
# - the task is finished - this triggers the broadcast on the CV
# - the task cleaning fiber removes the finished task - this indirectly triggers broadcast on the CV by commiting to group0
# before unpausing the coordinator (`view_building_coordinator_wait_before_await_event`)
# Reproduces scylladb/scylladb#27298
@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_coordinator_misses_cv_broadcast(manager: ScyllaClusterManager):
    node_count = 1
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, auto_rack_dc="dc1")
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': 1}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")

        log = await manager.server_open_log(servers[0].server_id)
        mark = await log.mark()
        await manager.api.enable_injection(servers[0].ip_addr, "view_building_coordinator_wait_before_await_event_after_starting_tasks", one_shot=True)
        # At this point, the coordinator is waiting on the CV. 
        # It will be awaken by creating the MV and it will start the work. 
        # When the coordinator will schedule the first task, `view_building_coordinator_wait_before_await_event_after_starting_tasks` error injection
        # will enable another `view_building_coordinator_wait_before_await_event` error injection, which will block the coordinator before awaiting the CV.
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_cf_view AS SELECT * FROM {ks}.tab "
                         "WHERE c IS NOT NULL and key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v) ")

        # Make sure that the coordinator is waiting on the error injection
        await log.wait_for("view_building_coordinator_wait_before_await_event: waiting for message", from_mark=mark, timeout=60)

        # Make sure that the `finished_task_gc_fiber()` removed the finished task. Without this commited mutation
        # will wake up the coordinator.
        # The log message differs depending on whether there are other alive tasks or not - although there is only one task,
        # the regex matches both cases for safety.
        await log.wait_for("[Rr]emoving.*finished task", from_mark=mark, timeout=60)

        # Unpause the coordinator. This won't trigger a CV broadcast, reproducing the issue.
        await manager.api.disable_injection(servers[0].ip_addr, "view_building_coordinator_wait_before_await_event_after_starting_tasks")
        await manager.api.message_injection(servers[0].ip_addr, "view_building_coordinator_wait_before_await_event")
        await manager.api.disable_injection(servers[0].ip_addr, "view_building_coordinator_wait_before_await_event")

        await wait_for_view(cql, 'mv_cf_view', node_count)

# Tablet migration cleanup races with view building worker staging SSTable handling,
# causing infinite retry loop and stalled view builds.
#
# The race: when a staging sstable is in `_sstables_to_register` (pending group0 task creation),
# `cleanup_staging_sstables()` (called by cleanup_tablet) doesn't remove it (only checks `_staging_sstables`).
# After cleanup deletes the underlying files, the registrator moves the dangling reference into
# `_staging_sstables` and creates a `process_staging` task. That task tries to link() the TOC file
# which no longer exists, hitting ENOENT, and retries indefinitely.
# Reproduces SCYLLADB-2312
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_staging_registration_race_with_tablet_migration(manager: ScyllaClusterManager):
    node_count = 2
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
    ])
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 2}} AND tablets = {{'initial': 1}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v int, PRIMARY KEY (key))")

        # Populate the base table and build the MV to SUCCESS state
        rows = 100
        for i in range(rows):
            await cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES ({i}, {i}, 1)")

        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab "
                        "WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key) ")
        await wait_for_view(cql, 'mv', node_count)

        # Flush on node0
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "tab")
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "mv")

        # Delete sstables on node0 and restart to lose data
        await delete_table_sstables(manager, servers[0], ks, "tab")
        await delete_table_sstables(manager, servers[0], ks, "mv")
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 30)

        # Repair node0 with VUG injection to prevent processing of staging sstable.
        # MV is SUCCESS, so repair uses `staging_directly_to_generator` path.
        # The injection makes VUG fail to consume it, leaving it in staging on disk.
        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()
        await manager.api.enable_injection(servers[0].ip_addr, "view_update_generator_consume_staging_sstable", one_shot=False)
        await manager.api.repair(servers[0].ip_addr, ks, "tab")
        await s0_log.wait_for(f"Finished user-requested repair for tablet keyspace={ks}", from_mark=s0_mark, timeout=60)

        # Add node2 and migrate tablet from node0 to node2.
        # File streaming will transfer the staging sstable to node2 where it gets registered
        # to VBW via register_staging_sstable_tasks() (stream_blob.cc handles staging state).
        # But first, enable the registrator pause injection on node2 so it doesn't process
        # the sstable before we trigger the second migration.
        node2 = await manager.server_add(cmdline=cmdline_loggers, property_file={"dc": "dc1", "rack": "r1"}, config={
            'error_injections_at_startup': ['view_building_worker_pause_before_starting_staging_registrator']
        })

        s0_host_id = await manager.get_host_id(servers[0].server_id)
        n2_host_id = await manager.get_host_id(node2.server_id)
        tablet_token = 0  # Doesn't matter since there is one tablet

        async def get_replica_for_host(host_id):
            replicas = await get_tablet_replicas(manager, servers[0], ks, "tab", tablet_token)
            for r in replicas:
                if r[0] == host_id:
                    return r
            return None

        src_replica = await get_replica_for_host(s0_host_id)
        assert src_replica is not None, "node0 is not a replica of the tablet"

        n2_log = await manager.server_open_log(node2.server_id)
        n2_mark = await n2_log.mark()

        # First migration: node0 -> node2 (staging sstable arrives on node2 via file stream)
        await manager.api.move_tablet(servers[0].ip_addr, ks, "tab",
                                      src_replica[0], src_replica[1],
                                      n2_host_id, 0, tablet_token)

        # Second migration: node2 -> node3.
        # cleanup_tablet on node2 calls cleanup_staging_sstables which only checks _staging_sstables.
        # Since the sstable is still in _sstables_to_register, cleanup misses it.
        # But table.cleanup_tablet removes the tablet's storage group (normal directory).
        node3 = await manager.server_add(cmdline=cmdline_loggers, property_file={"dc": "dc1", "rack": "r1"})
        n3_host_id = await manager.get_host_id(node3.server_id)

        n2_replica = await get_replica_for_host(n2_host_id)
        assert n2_replica is not None, "node2 is not a replica of the tablet"

        await manager.api.move_tablet(servers[0].ip_addr, ks, "tab",
                                      n2_replica[0], n2_replica[1],
                                      n3_host_id, 0, tablet_token)

        # Wait for cleanup to complete on node2
        await n2_log.wait_for("Cleaned up tablet .* successfully", from_mark=n2_mark, timeout=60)

        # Now unpause the registrator on node2.
        # It will move the dangling sstable ref into _staging_sstables and create a process_staging task.
        await manager.api.message_injection(node2.ip_addr, "view_building_worker_pause_before_starting_staging_registrator")
        await manager.api.disable_injection(node2.ip_addr, "view_building_worker_pause_before_starting_staging_registrator")

        # The process_staging task is stuck in infinite retry, so view building cannot
        # complete. The task remains in system.view_building_tasks because the worker
        # never reports completion to the coordinator.
        async def all_view_building_tasks_finished():
            tasks = await cql.run_async("SELECT * FROM system.view_building_tasks")
            # Empty `view_building_tasks` table may contain single row with only static column set, so we need to filter it out
            filtered = [t for t in tasks if t.id is not None]
            if len(filtered) > 0:
                return None
            return True
        await wait_for(all_view_building_tasks_finished, time.time() + 60)

        # Wait for view update backlog to drain on node3 to avoid a race between the VBW
        # task completing and the view updates being fully written to the MV replicas.
        async def view_updates_drained():
            metrics = await manager.metrics.query(node3.ip_addr)
            backlog = metrics.get("scylla_database_view_update_backlog")
            return True if (backlog is None or backlog == 0) else None
        await wait_for(view_updates_drained, deadline=time.time() + 30)

        n3_hosts = await wait_for_cql_and_get_hosts(cql, [node3], time.time() + 30)
        s1_hosts = await wait_for_cql_and_get_hosts(cql, [servers[1]], time.time() + 30)

        # Shut down servers[1] and verify node3's MV replica directly.
        await manager.server_stop_gracefully(servers[1].server_id)
        await assert_row_count_on_host(cql, n3_hosts[0], ks, "mv", rows)
        await manager.server_start(servers[1].server_id)
        await wait_for_cql_and_get_hosts(cql, [servers[1]], time.time() + 30)

        # Shut down node3 and verify servers[1]'s MV replica directly.
        await manager.server_stop_gracefully(node3.server_id)
        await assert_row_count_on_host(cql, s1_hosts[0], ks, "mv", rows)
        await manager.server_start(node3.server_id)
        await wait_for_cql_and_get_hosts(cql, [node3], time.time() + 30)

# Incremental repair marks the sstables it wrote as repaired by rewriting their Statistics
# component (table::perform_component_rewrite), which replaces the sstable object with a new
# generation and unlinks the old files. Whoever registered the staging sstable for view building
# still holds the old object. Variants:
# - rewrite_before_processing: the view is under construction, so the staging sstable is managed by
#   the view building worker. Its process_staging task cannot start before the repair finishes (the
#   coordinator doesn't start tasks on a tablet under repair), so the worker used to pick up a
#   reference to a no longer existing sstable and loop on ENOENT forever, never building the view.
# - rewrite_during_processing: like above, but the worker is already processing the sstable when
#   an incremental repair rewrites it (a non-incremental repair wrote it first, without marking).
# - view_already_built: the staging sstable is registered directly with view_update_generator,
#   which used to fail moving it out of staging and leave the rewritten one there until restart.
# In every case the rewritten sstable has to leave staging and the view has to be complete.
# Reproduces SCYLLADB-3372
@pytest.mark.parametrize("scenario", ["rewrite_before_processing", "rewrite_during_processing", "view_already_built"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_incremental_repair_rewrites_staging_sstable(manager: ScyllaClusterManager, scenario: str):
    node_count = 2
    smp = 2
    servers = await manager.servers_add(node_count, cmdline=cmdline_loggers + [f'--smp={smp}'], property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
    ])
    cql, hosts = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()
    view_built = scenario == "view_already_built"

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v int, PRIMARY KEY (key))")
        create_view = f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)"

        rows = 100
        for i in range(rows):
            await cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES ({i}, {i}, 1)")
        if view_built:
            await cql.run_async(create_view)
            await wait_for_view(cql, 'mv', node_count)

        # Make node0 miss all the data, so the repair below has to write it there.
        for table in ["tab", "mv"] if view_built else ["tab"]:
            await manager.api.keyspace_flush(servers[0].ip_addr, ks, table)
            await delete_table_sstables(manager, servers[0], ks, table)
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        s0_log = await manager.server_open_log(servers[0].server_id)
        s0_mark = await s0_log.mark()

        if not view_built:
            # Hold the build_range tasks, so the view stays in STARTED state and the repair output
            # goes to staging managed by the view building worker.
            await pause_view_building_tasks(manager)
            await cql.run_async(create_view)
            await s0_log.wait_for("do_build_range: paused, waiting for message", from_mark=s0_mark, timeout=60)

        vug_pause = "view_update_generator_pause_before_processing"
        if scenario == "rewrite_before_processing":
            await manager.api.tablet_repair(servers[0].ip_addr, ks, "tab", "all", incremental_mode='incremental')
            await unpause_view_building_tasks(manager)
        elif scenario == "rewrite_during_processing":
            # The non-incremental repair writes the staging sstable without marking it. Then let the
            # worker start processing it and hold it right before it generates view updates.
            await manager.api.repair(servers[0].ip_addr, ks, "tab")
            await s0_log.wait_for("Creating process staging task", from_mark=s0_mark, timeout=60)
            await manager.api.enable_injection(servers[0].ip_addr, vug_pause, one_shot=True)
            await unpause_view_building_tasks(manager)
            await s0_log.wait_for(f"{vug_pause}: waiting for message", from_mark=s0_mark, timeout=120)
            await manager.api.tablet_repair(servers[0].ip_addr, ks, "tab", "all", incremental_mode='incremental')
            await manager.api.message_injection(servers[0].ip_addr, vug_pause)
        else:
            # Hold the generator right before it reads the sstable the repair is about to write.
            await manager.api.enable_injection(servers[0].ip_addr, vug_pause, one_shot=True)
            await manager.api.tablet_repair(servers[0].ip_addr, ks, "tab", "all", incremental_mode='incremental')
            await s0_log.wait_for(f"{vug_pause}: waiting for message", from_mark=s0_mark, timeout=60)
            await manager.api.message_injection(servers[0].ip_addr, vug_pause)
        marked = await s0_log.grep(r"Marking sstable=.*/staging/.* for incremental repair", from_mark=s0_mark)
        assert len(marked) > 0, "expected the repair to mark a staging sstable as repaired"

        if view_built:
            await s0_log.wait_for(f"Processed {ks}.tab", from_mark=s0_mark, timeout=60)
        else:
            await wait_for_view(cql, 'mv', node_count, timeout=180)

        # The rewritten sstable has to leave staging, and without a retry.
        staging_dir = os.path.join(await get_table_dir(manager, servers[0], ks, "tab"), "staging")
        async def staging_empty():
            return (not os.path.isdir(staging_dir) or not os.listdir(staging_dir)) or None
        await wait_for(staging_empty, deadline=time.time() + 60)
        failures = await s0_log.grep("Failed to move sstable|Moving some sstable from staging failed", from_mark=s0_mark)
        assert len(failures) == 0, f"moving the staging sstable failed: {failures}"

        # View updates generated from staging sstables are not awaited, so wait until the view update
        # backlog drains before checking the view content.
        async def view_updates_drained():
            metrics = await manager.metrics.query(servers[0].ip_addr)
            for shard in range(smp):
                if metrics.get("scylla_database_view_update_backlog", {'shard': str(shard)}) > 0:
                    return None
            return True
        await wait_for(view_updates_drained, deadline=time.time() + 60)

        hosts = await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 60)
        await manager.server_stop_gracefully(servers[1].server_id)
        await assert_row_count_on_host(cql, hosts[0], ks, "tab", rows)
        await assert_row_count_on_host(cql, hosts[0], ks, "mv", rows)
        await manager.server_start(servers[1].server_id)

# Reproducer for SCYLLADB-4989.
# If a tablets base table is dropped while it still has pending PROCESS_STAGING
# tasks, those tasks must be deleted too. Otherwise the view building coordinator
# keeps selecting the dropped table as the base table to process, and no other
# view in the cluster is built.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_with_pending_staging_tasks(manager: ScyllaClusterManager):
    servers = await manager.servers_add(2, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
    ])
    cql, hosts = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int PRIMARY KEY, c int, v int)")
        for i in range(100):
            await cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES ({i}, {i}, 1)")
        tab_id = (await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = 'tab'"))[0].id

        # Make node 0 lose its copy of the base table, so repairing it later
        # writes staging sstables on node 0.
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "tab")
        await delete_table_sstables(manager, servers[0], ks, "tab")
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        cql, hosts = await manager.get_ready_cql(servers)

        # Keep the view's build paused, so its status stays STARTED and the
        # repair registers the staging sstables as PROCESS_STAGING tasks.
        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)
        # Make processing the staging sstables fail, so the tasks stay pending.
        await manager.api.enable_injection(servers[0].ip_addr, "view_update_generator_consume_staging_sstable", one_shot=False)
        await manager.api.repair(servers[0].ip_addr, ks, "tab")

        async def staging_tasks():
            rows = await cql.run_async("SELECT type, base_id FROM system.view_building_tasks")
            return [r for r in rows if r.type == 'PROCESS_STAGING' and r.base_id == tab_id]
        async def have_staging_tasks():
            return bool(await staging_tasks()) or None
        await wait_for(have_staging_tasks, time.time() + 60)

        await cql.run_async(f"DROP MATERIALIZED VIEW {ks}.mv")
        await unpause_view_building_tasks(manager)
        await cql.run_async(f"DROP TABLE {ks}.tab")
        await manager.api.disable_injection(servers[0].ip_addr, "view_update_generator_consume_staging_sstable")
        assert await staging_tasks() == []

        # Another view must still get built.
        await cql.run_async(f"CREATE TABLE {ks}.tab2 (key int PRIMARY KEY, c int, v int)")
        await cql.run_async(f"INSERT INTO {ks}.tab2 (key, c, v) VALUES (1, 1, 1)")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv2 AS SELECT * FROM {ks}.tab2 WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
        await wait_for_view(cql, "mv2", 2, timeout=60)

# The view building worker's state observer flushes the base table (waiting for
# in-flight streams into it) when the coordinator selects it. It must not hold
# group0's read-apply mutex while doing so, otherwise the node cannot apply any
# group0 command for as long as the stream lasts, and can deadlock when the
# stream itself needs a group0 operation to finish.
# Reproduces SCYLLADB-4994, SCYLLADB-5061
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_observer_flush_does_not_block_group0_apply(manager: ScyllaClusterManager):
    # Mutation streaming (not file streaming) has the injection used to pause the
    # stream; smp=1 keeps the stream, the observer and group0 apply on one shard.
    servers = await manager.servers_add(2, config={'enable_file_stream': False}, cmdline=cmdline_loggers + ['--smp', '1'], property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r1"},
    ])
    cql, hosts = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int PRIMARY KEY, c int, v int)")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES ({i}, {i}, 1)") for i in range(100)))

        # Move the only tablet to the other node and pause the incoming stream
        # on the destination while it holds the table's stream-in-progress op.
        src_host, src_shard = await get_tablet_replica(manager, servers[0], ks, "tab", 0)
        host_ids = [await manager.get_host_id(s.server_id) for s in servers]
        src, dst = (servers[0], servers[1]) if host_ids[0] == src_host else (servers[1], servers[0])
        src_cql_host = next(h for h in hosts if str(h.address) == src.ip_addr)
        dst_cql_host = next(h for h in hosts if str(h.address) == dst.ip_addr)
        dst_host = await manager.get_host_id(dst.server_id)
        # Blocks the receiving side of the stream until message_injection() below,
        # so the table stays "stream in progress" and the observer's flush has to wait.
        await manager.api.enable_injection(dst.ip_addr, "stream_mutation_fragments", one_shot=False)
        move = asyncio.create_task(manager.api.move_tablet(src.ip_addr, ks, "tab", src_host, src_shard, dst_host, 0, 0))
        await manager.api.wait_for_injection_enter(dst.ip_addr, "stream_mutation_fragments")

        # Creating a view makes the coordinator select the base table, so the
        # observer on the destination flushes it and waits for the stream.
        dst_log = await manager.server_open_log(dst.server_id)
        mark = await dst_log.mark()
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)", host=src_cql_host)
        await dst_log.wait_for("Awaiting penging writes and streams", from_mark=mark, timeout=60)

        # A schema change made through the source node must still be applied on the destination.
        await cql.run_async(f"CREATE TABLE {ks}.other (p int PRIMARY KEY)", host=src_cql_host)
        async def applied_on_dst():
            rows = await cql.run_async(f"SELECT table_name FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = 'other'", host=dst_cql_host)
            return True if rows else None
        await wait_for(applied_on_dst, time.time() + 30)
        await manager.api.message_injection(dst.ip_addr, "stream_mutation_fragments")
        await manager.api.disable_injection(dst.ip_addr, "stream_mutation_fragments")
        await move

# A state change applied just before the coordinator waits for an event must not be lost.
# Reproduces SCYLLADB-6798
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_coordinator_misses_state_change_broadcast(manager: ScyllaClusterManager):
    servers = await manager.servers_add(1, cmdline=cmdline_loggers, auto_rack_dc="dc1")
    cql, _ = await manager.get_ready_cql(servers)
    # A tablet migration would wake the coordinator up.
    await manager.disable_tablet_balancing()
    log = await manager.server_open_log(servers[0].server_id)
    mark = await log.mark()
    await manager.api.enable_injection(servers[0].ip_addr, "view_building_coordinator_wait_before_await_event", one_shot=False)
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        # Creating the table (a system.tablets write) wakes the idle coordinator, which then stops before waiting.
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, v text, PRIMARY KEY (key, c))")
        await log.wait_for("view_building_coordinator_wait_before_await_event: waiting for message", from_mark=mark, timeout=60)

        await cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES (1, 1, 'a')")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab "
                            "WHERE c IS NOT NULL AND key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (c, key, v)")

        await manager.api.message_injection(servers[0].ip_addr, "view_building_coordinator_wait_before_await_event")
        await manager.api.disable_injection(servers[0].ip_addr, "view_building_coordinator_wait_before_await_event")
        await wait_for_view(cql, "mv", 1, timeout=60)

# An idle coordinator must not start group0 operations.
# Reproduces SCYLLADB-6800
async def test_idle_coordinator_does_not_start_group0_operations(manager: ScyllaClusterManager):
    servers = await manager.servers_add(1, cmdline=cmdline_loggers, auto_rack_dc="dc1")
    cql, _ = await manager.get_ready_cql(servers)
    log = await manager.server_open_log(servers[0].server_id)
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int PRIMARY KEY, c int)")
        await cql.run_async(f"INSERT INTO {ks}.tab (key, c) VALUES (1, 1)")
        mark = await log.mark()
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
        await wait_for_view(cql, "mv", 1)
        mark, _ = await log.wait_for("Finished processing base table", from_mark=mark, timeout=60)
        mark, _ = await log.wait_for("No base table to process", from_mark=mark, timeout=60)

        # The GC fiber runs every 200ms, so 1s of idleness is enough to see it.
        await asyncio.sleep(1)
        ops = await log.grep("view_building_coordinator - starting new operation", from_mark=mark)
        assert not ops, f"idle view building coordinator started {len(ops)} group0 operations"

# Reproducer for SCYLLADB-6801: a PROCESS_STAGING task must not have a view_id,
# otherwise the worker flushes the base table for every staging batch.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_process_staging_task_has_no_view_id(manager: ScyllaClusterManager):
    servers = await manager.servers_add(2, cmdline=cmdline_loggers, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
    ])
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int PRIMARY KEY, c int, v int)")
        for i in range(100):
            await cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES ({i}, {i}, 1)")

        # Repairing a node which lost its base table sstables writes staging sstables on it.
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "tab")
        await delete_table_sstables(manager, servers[0], ks, "tab")
        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.server_start(servers[0].server_id)
        cql, _ = await manager.get_ready_cql(servers)

        # A view in STARTED state makes the repair register PROCESS_STAGING tasks,
        # and the paused build keeps them from running.
        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)
        await manager.api.repair(servers[0].ip_addr, ks, "tab")

        async def staging_tasks():
            rows = await cql.run_async("SELECT type, view_id FROM system.view_building_tasks")
            return [r for r in rows if r.type == 'PROCESS_STAGING'] or None
        tasks = await wait_for(staging_tasks, time.time() + 60)
        await unpause_view_building_tasks(manager)
        assert all(t.view_id is None for t in tasks), tasks

@asynccontextmanager
async def paused_decommission(manager: ScyllaClusterManager, server: ServerInfo, others: list[ServerInfo], expected_error: str | None = None):
    """Start decommissioning `server`, keep it in the decommissioning state for the body, then let it finish."""
    injection = "topology_coordinator_pause_after_start_decommission"
    coordinator_id = await get_topology_coordinator(manager)
    [coordinator] = [s for s in others if await manager.get_host_id(s.server_id) == coordinator_id]
    await gather_safely(*(manager.api.enable_injection(s.ip_addr, injection, one_shot=True) for s in others))
    decommission = asyncio.create_task(manager.decommission_node(server.server_id, expected_error=expected_error))
    try:
        await manager.api.wait_for_injection_enter(coordinator.ip_addr, injection)
        yield coordinator
    finally:
        await gather_safely(*(manager.api.message_injection(s.ip_addr, injection) for s in others))
        await decommission

async def wait_for_view_built_on(cql: Session, ks: str, view: str, host_ids: list[HostID], timeout: int = 30, exact: bool = False):
    """Wait until the view is reported as built on all given hosts, and with `exact` on no other host."""
    async def built():
        rows = await cql.run_async(f"SELECT host_id, status FROM system.view_build_status_v2 WHERE keyspace_name = '{ks}' AND view_name = '{view}'")
        statuses = {str(r.host_id): r.status for r in rows}
        if all(statuses.get(str(h)) == 'SUCCESS' for h in host_ids) and (not exact or len(statuses) == len(host_ids)):
            return True
        logger.info(f"View {ks}.{view} build statuses: {statuses}")
    await wait_for(built, time.time() + timeout, label=f"{view} built on {host_ids}")

async def three_nodes_with_leaving_one(manager: ScyllaClusterManager) -> tuple[ServerInfo, list[ServerInfo]]:
    """Start 3 nodes, return one which is not the topology coordinator and the other two."""
    servers = await manager.servers_add(3, cmdline=cmdline_loggers, auto_rack_dc="dc1")
    coordinator_id = await get_topology_coordinator(manager)
    leaving = [s for s in servers if await manager.get_host_id(s.server_id) != coordinator_id][-1]
    return leaving, [s for s in servers if s != leaving]

# Reproducer for SCYLLADB-4990: a view which got built while a node was decommissioning
# was marked as built over and over, so other views of the same table were never built.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_view_built_during_decommission_does_not_block_other_views(manager: ScyllaClusterManager):
    leaving, others = await three_nodes_with_leaving_one(manager)
    other_ids = [await manager.get_host_id(s.server_id) for s in others]
    cql, _ = await manager.get_ready_cql(others + [leaving])

    # The replicas must not be in the rack of the leaving node, or its decommission is rejected.
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['{others[0].rack}']}} AND tablets = {{'initial': 4}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int PRIMARY KEY, c int, v int)")
        await gather_safely(*(cql.run_async(f"INSERT INTO {ks}.tab (key, c, v) VALUES ({i}, {i}, {i})") for i in range(100)))

        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv1 AS SELECT * FROM {ks}.tab WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        async with paused_decommission(manager, leaving, others) as coordinator:
            await unpause_view_building_tasks(manager)
            await wait_for_view_built_on(cql, ks, "mv1", other_ids)

            log = await manager.server_open_log(coordinator.server_id)
            mark = await log.mark()
            await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv2 AS SELECT * FROM {ks}.tab WHERE key IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, key)")
            try:
                await wait_for_view_built_on(cql, ks, "mv2", other_ids)
            finally:
                again = await log.grep(f"Marking view build status SUCCESS for view .*{ks}.mv1", from_mark=mark)
                logger.info(f"mv1 was marked as built {len(again)} more times")
            assert not again

        # The rows of the decommissioned node are gone.
        await wait_for_view_built_on(cql, ks, "mv1", other_ids, exact=True)
        await wait_for_view_built_on(cql, ks, "mv2", other_ids, exact=True)
        assert len(await cql.run_async(f"SELECT * FROM {ks}.mv1")) == 100
        assert len(await cql.run_async(f"SELECT * FROM {ks}.mv2")) == 100

# A node whose decommission was rolled back must be reported as built for the views which
# got built in the meantime. Reproduces SCYLLADB-4990
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_view_built_during_rolled_back_decommission(manager: ScyllaClusterManager):
    leaving, others = await three_nodes_with_leaving_one(manager)
    other_ids = [await manager.get_host_id(s.server_id) for s in others]
    all_ids = other_ids + [await manager.get_host_id(leaving.server_id)]
    cql, _ = await manager.get_ready_cql(others + [leaving])

    # The replicas must not be in the rack of the leaving node, or its decommission is rejected.
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['{others[0].rack}']}} AND tablets = {{'initial': 4}}") as ks:
        for tab in ("tab1", "tab2"):
            await cql.run_async(f"CREATE TABLE {ks}.{tab} (key int PRIMARY KEY, c int)")
            await cql.run_async(f"INSERT INTO {ks}.{tab} (key, c) VALUES (1, 1)")

        # mv1 is started before the decommission, mv2 during it.
        marks = await mark_all_servers(manager)
        await pause_view_building_tasks(manager)
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv1 AS SELECT * FROM {ks}.tab1 WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
        await wait_for_some_view_build_tasks_to_get_stuck(manager, marks)

        await manager.api.enable_injection(leaving.ip_addr, "stream_ranges_fail", one_shot=True)
        async with paused_decommission(manager, leaving, others, expected_error="Decommission failed. See earlier errors"):
            await unpause_view_building_tasks(manager)
            await wait_for_view_built_on(cql, ks, "mv1", other_ids)
            await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv2 AS SELECT * FROM {ks}.tab2 WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
            await wait_for_view_built_on(cql, ks, "mv2", other_ids)

        results = await asyncio.gather(*(wait_for_view_built_on(cql, ks, view, all_ids) for view in ("mv1", "mv2")), return_exceptions=True)
        assert results == [None, None]
