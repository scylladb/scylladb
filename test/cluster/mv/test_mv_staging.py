#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from cassandra.query import SimpleStatement, ConsistencyLevel

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for, wait_for_view
from test.pylib.internal_types import ServerInfo
from test.cluster.mv.tablets.test_mv_tablets import pin_the_only_tablet
from test.cluster.util import new_materialized_view, new_test_keyspace, new_test_table, wait_for_cql_and_get_hosts

import asyncio
import logging
import os
import time
import re
import shutil
import pytest

logger = logging.getLogger(__name__)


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


@pytest.mark.parametrize("tablets", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_staging_view_updates_survive_overload(manager: ScyllaClusterManager, tablets: bool):
    """
    Verifies that no view update is lost when the memory for view updates runs
    out while they are generated from staging sstables.
    Reproduces SCYLLADB-7378.
    """
    # The injection lowers the memory limit of view updates to 250000 bytes.
    servers = await manager.servers_add(2, cmdline=["--smp", "1"], config={"error_injections_at_startup": ["view_update_limit"]})
    cql, _ = await manager.get_ready_cql(servers)
    node = servers[0]

    ks_tablets = "{'initial': 1}" if tablets else "{'enabled': false}"
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          f"AND tablets = {ks_tablets}") as ks, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int, v text") as src, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int, v text") as tab, \
            new_materialized_view(manager, tab, "*", "c, key", "key IS NOT NULL AND c IS NOT NULL") as mv:
        src_name = src.split('.')[1]
        tab_name = tab.split('.')[1]
        mv_name = mv.split('.')[1]
        await wait_for_view(cql, mv_name, len(servers))
        if tablets:
            # Only updates sent to another node hold on to memory.
            await pin_the_only_tablet(manager, ks, src_name, node)
            await pin_the_only_tablet(manager, ks, tab_name, node)
            await pin_the_only_tablet(manager, ks, mv_name, servers[1])

        insert = cql.prepare(f"INSERT INTO {src} (key, c, v) VALUES (?, ?, ?)")
        # The view update of a big row is over the memory limit by itself.
        await asyncio.gather(*[cql.run_async(insert, [i, i + 10000, "x" * 300000 if i < 10 else ""]) for i in range(2000)])
        await manager.api.keyspace_flush(node.ip_addr, ks, src_name)
        src_dir = await get_table_dir(manager, node, ks, src_name)
        tab_dir = await get_table_dir(manager, node, ks, tab_name)
        for f in os.scandir(src_dir):
            if f.is_file():
                shutil.copy(f.path, os.path.join(tab_dir, "upload"))

        await manager.api.enable_injection(node.ip_addr, "never_finish_remote_view_updates", one_shot=False)
        await manager.api.load_new_sstables(node.ip_addr, ks, tab_name)

        async def memory_exhausted():
            metrics = await manager.metrics.query(node.ip_addr)
            return metrics.get("scylla_database_view_update_backlog") > 240000 or None
        await wait_for(memory_exhausted, time.time() + 60)
        await manager.api.disable_injection(node.ip_addr, "never_finish_remote_view_updates")

        async def left_staging():
            return not os.listdir(os.path.join(tab_dir, "staging")) or None
        await wait_for(left_staging, time.time() + 60)

        base_rows = set(await cql.run_async(f"SELECT key, c FROM {tab}"))
        # The node can own a small part of the keys, as tokens are random.
        assert len(base_rows) > 100
        async def missing_rows():
            return base_rows - set(await cql.run_async(f"SELECT key, c FROM {mv}"))
        async def view_complete():
            return not await missing_rows() or None
        try:
            await wait_for(view_complete, time.time() + 30)
        except AssertionError:
            pytest.fail(f"{len(await missing_rows())} of {len(base_rows)} rows are missing from the view")


@pytest.mark.parametrize("drain", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_shutdown_while_repair_waits_to_register_staging_sstable(manager: ScyllaClusterManager, drain: bool):
    """
    Verifies that a node drains and stops, and loses no view update, when a
    repair waits because too many staging sstables are queued for view updates.
    Reproduces SCYLLADB-7744.
    """
    servers = await manager.servers_add(2, cmdline=["--smp", "1"], auto_rack_dc="dc1")
    cql, _ = await manager.get_ready_cql(servers)
    node, other = servers

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} "
                                          "AND tablets = {'enabled': false}") as ks, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int", "WITH compaction = {'class': 'NullCompactionStrategy'}") as src, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int", "WITH compaction = {'class': 'NullCompactionStrategy'}") as tab, \
            new_materialized_view(manager, tab, "*", "c, key", "key IS NOT NULL AND c IS NOT NULL") as mv:
        src_name = src.split('.')[1]
        tab_name = tab.split('.')[1]
        mv_name = mv.split('.')[1]
        await wait_for_view(cql, mv_name, len(servers))

        async def upload(server: ServerInfo):
            src_dir = await get_table_dir(manager, server, ks, src_name)
            tab_dir = await get_table_dir(manager, server, ks, tab_name)
            for f in os.scandir(src_dir):
                if f.is_file():
                    shutil.copy(f.path, os.path.join(tab_dir, "upload"))

        queue_size = 100 # view_update_generator::registration_queue_size
        insert = cql.prepare(f"INSERT INTO {src} (key, c) VALUES (?, ?)")
        insert.consistency_level = ConsistencyLevel.ALL
        for i in range(queue_size):
            await cql.run_async(insert, [i, i])
            await manager.api.keyspace_flush(node.ip_addr, ks, src_name)
        await upload(node)
        # Only the other node has this row, so that repair writes an sstable.
        await cql.run_async(insert, [queue_size, queue_size])
        await manager.api.keyspace_flush(other.ip_addr, ks, src_name)
        await upload(other)
        await manager.api.load_new_sstables(other.ip_addr, ks, tab_name)

        # Sstables which fail to be processed stay in the queue.
        await manager.api.enable_injection(node.ip_addr, "view_update_generator_consume_staging_sstable", one_shot=False)
        await manager.api.load_new_sstables(node.ip_addr, ks, tab_name)
        repair = asyncio.create_task(manager.api.repair(node.ip_addr, ks, tab_name))

        async def repair_waits():
            metrics = await manager.metrics.query(node.ip_addr)
            return metrics.get("scylla_view_update_generator_pending_registrations") > 0 or None
        await wait_for(repair_waits, time.time() + 60)

        if drain:
            await asyncio.wait_for(manager.api.drain(node.ip_addr), timeout=120)
        await manager.server_stop_gracefully(node.server_id)
        repair.cancel()
        await asyncio.gather(repair, return_exceptions=True)
        await manager.server_start(node.server_id)
        host = (await wait_for_cql_and_get_hosts(cql, [node], time.time() + 60))[0]

        tab_dir = await get_table_dir(manager, node, ks, tab_name)
        async def left_staging():
            return not os.listdir(os.path.join(tab_dir, "staging")) or None
        await wait_for(left_staging, time.time() + 60)
        # Read this node's own replicas, the other node has all the rows.
        async def local_rows(table: str):
            return set(await cql.run_async(SimpleStatement(f"SELECT key, c FROM {ks}.{table}", consistency_level=ConsistencyLevel.LOCAL_ONE), host=host))
        base_rows = await local_rows(tab_name)
        assert len(base_rows) == queue_size + 1
        async def view_complete():
            return await local_rows(mv_name) == base_rows or None
        await wait_for(view_complete, time.time() + 30)


@pytest.mark.parametrize("view_built", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_staging_sstables_survive_drain(manager: ScyllaClusterManager, view_built: bool):
    """
    Verifies that staging sstables which are being processed when the node is
    drained stay in staging, and are processed after a restart.
    Reproduces SCYLLADB-7736.
    """
    node = await manager.server_add(cmdline=["--smp", "1"])
    cql, _ = await manager.get_ready_cql([node])

    # With tablets, the view building worker processes staging sstables while the
    # view is being built. In the other cases the view update generator does.
    ks_tablets = "{'enabled': false}" if view_built else "{'initial': 1}"
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          f"AND tablets = {ks_tablets}") as ks, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as src, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as tab:
        src_name = src.split('.')[1]
        tab_name = tab.split('.')[1]
        rows = 4000 # Enough to be still processing when draining closes the generator's gate.
        insert = cql.prepare(f"INSERT INTO {src} (key, c) VALUES (?, ?)")
        await asyncio.gather(*[cql.run_async(insert, [i, i]) for i in range(rows)])
        await manager.api.keyspace_flush(node.ip_addr, ks, src_name)
        src_dir = await get_table_dir(manager, node, ks, src_name)
        tab_dir = await get_table_dir(manager, node, ks, tab_name)
        for f in os.scandir(src_dir):
            if f.is_file():
                shutil.copy(f.path, os.path.join(tab_dir, "upload"))

        build_pause = "view_building_worker_pause_build_range_task"
        if not view_built:
            await manager.api.enable_injection(node.ip_addr, build_pause, one_shot=True)
        async with new_materialized_view(manager, tab, "*", "c, key", "key IS NOT NULL AND c IS NOT NULL") as mv:
            mv_name = mv.split('.')[1]
            if view_built:
                await wait_for_view(cql, mv_name, 1)
            else:
                await manager.api.wait_for_injection_enter(node.ip_addr, build_pause)

            staging_pause = "view_update_generator_pause_before_processing"
            await manager.api.enable_injection(node.ip_addr, staging_pause, one_shot=True)
            await manager.api.load_new_sstables(node.ip_addr, ks, tab_name)
            if not view_built:
                await manager.api.message_injection(node.ip_addr, build_pause)
            await manager.api.wait_for_injection_enter(node.ip_addr, staging_pause)

            log = await manager.server_open_log(node.server_id)
            mark = await log.mark()
            drain = asyncio.create_task(manager.api.drain(node.ip_addr))
            # Draining waits for the view building worker, so resume it before drain ends.
            await log.wait_for("Draining view builder", from_mark=mark, timeout=60)
            await manager.api.message_injection(node.ip_addr, staging_pause)
            await drain
            # Stopping the node too early would interrupt the processing, and hide a loss.
            await log.wait_for("Processed .*sstables in|leaving .* unstaged sstables", from_mark=mark, timeout=60)

            await manager.server_stop_gracefully(node.server_id)
            await manager.server_start(node.server_id)
            await wait_for_cql_and_get_hosts(cql, [node], time.time() + 60)

            async def left_staging():
                return not os.listdir(os.path.join(tab_dir, "staging")) or None
            await wait_for(left_staging, time.time() + 60)
            base_rows = set(await cql.run_async(f"SELECT key, c FROM {tab}"))
            assert len(base_rows) == rows
            async def missing_rows():
                return base_rows - set(await cql.run_async(f"SELECT key, c FROM {mv}"))
            async def view_complete():
                return not await missing_rows() or None
            try:
                await wait_for(view_complete, time.time() + 30)
            except AssertionError:
                pytest.fail(f"{len(await missing_rows())} of {len(base_rows)} rows are missing from the view")


# Lets a test set the critical disk utilization level live, and have it noticed at once.
critical_disk_config = {
    "critical_disk_utilization_level": 1.0,
    "disk_space_monitor_normal_polling_interval_in_seconds": 1,
    "disk_space_monitor_polling_interval_threshold": 0.0,
}

async def set_critical_disk_utilization(manager: ScyllaClusterManager, server: ServerInfo, critical: bool):
    log = await manager.server_open_log(server.server_id)
    mark = await log.mark()
    await manager.server_update_config(server.server_id, "critical_disk_utilization_level", 0.0 if critical else 1.0)
    await log.wait_for(f"Set critical disk utilization mode: {str(critical).lower()}", from_mark=mark, timeout=60)


@pytest.mark.parametrize("view_built", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_staging_view_updates_survive_critical_disk_utilization(manager: ScyllaClusterManager, view_built: bool):
    """
    Verifies that view updates generated from staging sstables while the local
    view replica rejects writes, because of critical disk utilization, are not lost.
    Reproduces SCYLLADB-7735.
    """
    node = await manager.server_add(cmdline=["--smp", "1"], config=critical_disk_config)
    cql, _ = await manager.get_ready_cql([node])

    # With tablets, the view building worker processes staging sstables while the
    # view is being built. In the other cases the view update generator does.
    ks_tablets = "{'enabled': false}" if view_built else "{'initial': 1}"
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          f"AND tablets = {ks_tablets}") as ks, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as src, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as tab:
        src_name = src.split('.')[1]
        tab_name = tab.split('.')[1]
        rows = 1000
        insert = cql.prepare(f"INSERT INTO {src} (key, c) VALUES (?, ?)")
        await asyncio.gather(*[cql.run_async(insert, [i, i]) for i in range(rows)])
        await manager.api.keyspace_flush(node.ip_addr, ks, src_name)
        src_dir = await get_table_dir(manager, node, ks, src_name)
        tab_dir = await get_table_dir(manager, node, ks, tab_name)
        for f in os.scandir(src_dir):
            if f.is_file():
                shutil.copy(f.path, os.path.join(tab_dir, "upload"))

        build_pause = "view_building_worker_pause_build_range_task"
        if not view_built:
            await manager.api.enable_injection(node.ip_addr, build_pause, one_shot=True)
        async with new_materialized_view(manager, tab, "*", "c, key", "key IS NOT NULL AND c IS NOT NULL") as mv:
            mv_name = mv.split('.')[1]
            if view_built:
                await wait_for_view(cql, mv_name, 1)
            else:
                await manager.api.wait_for_injection_enter(node.ip_addr, build_pause)

            staging_pause = "view_update_generator_pause_before_processing"
            await manager.api.enable_injection(node.ip_addr, staging_pause, one_shot=True)
            await manager.api.load_new_sstables(node.ip_addr, ks, tab_name)
            if not view_built:
                await manager.api.message_injection(node.ip_addr, build_pause)
            await manager.api.wait_for_injection_enter(node.ip_addr, staging_pause)

            log = await manager.server_open_log(node.server_id)
            mark = await log.mark()
            # Fill the disk after the generator checked it, and before the replica does.
            write_delay = "delay_before_get_view_natural_endpoint"
            await manager.api.enable_injection(node.ip_addr, write_delay, one_shot=False)
            await manager.api.message_injection(node.ip_addr, staging_pause)
            await manager.api.wait_for_injection_enter(node.ip_addr, write_delay)
            await manager.api.disable_injection(node.ip_addr, write_delay)
            await set_critical_disk_utilization(manager, node, True)
            # Make sure that the view replica did reject updates before there is space again.
            await log.wait_for("Error applying view update to .*rejected write mutation", from_mark=mark, timeout=60)
            await log.wait_for(f"Processed {tab}|Processing {ks} failed for table {tab_name}|Batch with tasks .* failed with error",
                               from_mark=mark, timeout=60)
            await set_critical_disk_utilization(manager, node, False)

            async def left_staging():
                return not any(f.endswith("-Data.db") for f in os.listdir(os.path.join(tab_dir, "staging"))) or None
            await wait_for(left_staging, time.time() + 60)
            base_rows = set(await cql.run_async(f"SELECT key, c FROM {tab}"))
            assert len(base_rows) == rows
            async def missing_rows():
                return base_rows - set(await cql.run_async(f"SELECT key, c FROM {mv}"))
            async def view_complete():
                return not await missing_rows() or None
            try:
                await wait_for(view_complete, time.time() + 30)
            except AssertionError:
                pytest.fail(f"{len(await missing_rows())} of {len(base_rows)} rows are missing from the view")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_registers_staging_sstable_on_critical_disk_utilization(manager: ScyllaClusterManager):
    """
    Verifies that a repair which waits because too many staging sstables are
    queued ends when the disk becomes critically full, and that no view update
    is lost.
    Reproduces SCYLLADB-7735.
    """
    servers = await manager.servers_add(2, cmdline=["--smp", "1"], config=critical_disk_config, auto_rack_dc="dc1")
    cql, _ = await manager.get_ready_cql(servers)
    node, other = servers

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} "
                                          "AND tablets = {'enabled': false}") as ks, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int", "WITH compaction = {'class': 'NullCompactionStrategy'}") as src, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int", "WITH compaction = {'class': 'NullCompactionStrategy'}") as tab, \
            new_materialized_view(manager, tab, "*", "c, key", "key IS NOT NULL AND c IS NOT NULL") as mv:
        src_name = src.split('.')[1]
        tab_name = tab.split('.')[1]
        mv_name = mv.split('.')[1]
        await wait_for_view(cql, mv_name, len(servers))

        async def upload(server: ServerInfo):
            src_dir = await get_table_dir(manager, server, ks, src_name)
            tab_dir = await get_table_dir(manager, server, ks, tab_name)
            for f in os.scandir(src_dir):
                if f.is_file():
                    shutil.copy(f.path, os.path.join(tab_dir, "upload"))

        queue_size = 100 # view_update_generator::registration_queue_size
        insert = cql.prepare(f"INSERT INTO {src} (key, c) VALUES (?, ?)")
        insert.consistency_level = ConsistencyLevel.ALL
        for i in range(queue_size):
            await cql.run_async(insert, [i, i])
            await manager.api.keyspace_flush(node.ip_addr, ks, src_name)
        await upload(node)
        # Only the other node has this row, so that repair writes an sstable.
        await cql.run_async(insert, [queue_size, queue_size])
        await manager.api.keyspace_flush(other.ip_addr, ks, src_name)
        await upload(other)
        await manager.api.load_new_sstables(other.ip_addr, ks, tab_name)

        # Sstables which fail to be processed stay in the queue.
        fail_processing = "view_update_generator_consume_staging_sstable"
        await manager.api.enable_injection(node.ip_addr, fail_processing, one_shot=False)
        await manager.api.load_new_sstables(node.ip_addr, ks, tab_name)
        repair = asyncio.create_task(manager.api.repair(node.ip_addr, ks, tab_name))

        async def pending_registrations():
            metrics = await manager.metrics.query(node.ip_addr)
            return metrics.get("scylla_view_update_generator_pending_registrations")
        async def repair_waits():
            return await pending_registrations() > 0 or None
        await wait_for(repair_waits, time.time() + 60)

        await set_critical_disk_utilization(manager, node, True)
        async def nothing_waits():
            return await pending_registrations() == 0 or None
        await wait_for(nothing_waits, time.time() + 60)
        # The critical level aborts the repair, so it may fail, but it must end.
        await asyncio.wait_for(asyncio.gather(repair, return_exceptions=True), timeout=60)

        await manager.api.disable_injection(node.ip_addr, fail_processing)
        await set_critical_disk_utilization(manager, node, False)
        tab_dir = await get_table_dir(manager, node, ks, tab_name)
        async def left_staging():
            return not os.listdir(os.path.join(tab_dir, "staging")) or None
        await wait_for(left_staging, time.time() + 60)
        # Read this node's own replicas, the other node has all the rows.
        host = (await wait_for_cql_and_get_hosts(cql, [node], time.time() + 60))[0]
        async def local_rows(table: str):
            return set(await cql.run_async(SimpleStatement(f"SELECT key, c FROM {ks}.{table}", consistency_level=ConsistencyLevel.LOCAL_ONE), host=host))
        base_rows = await local_rows(tab_name)
        assert len(base_rows) >= queue_size
        async def view_complete():
            return base_rows <= await local_rows(mv_name) or None
        await wait_for(view_complete, time.time() + 30)


@pytest.mark.parametrize("critical", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_dropped_table_with_staging_sstables_does_not_block_topology_changes(manager: ScyllaClusterManager, critical: bool):
    """
    Verifies that a table which is dropped while its staging sstables are queued,
    because processing them fails or the disk is critically full, does not hold
    up a tablet migration.
    Reproduces SCYLLADB-7739.
    """
    servers = await manager.servers_add(2, cmdline=["--smp", "1"], config=critical_disk_config)
    cql, _ = await manager.get_ready_cql(servers)
    node, other = servers

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          "AND tablets = {'initial': 1}") as ks_tablets, \
               new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          "AND tablets = {'enabled': false}") as ks, \
            new_test_table(manager, ks_tablets, "key int PRIMARY KEY") as moved:
        moved_name = moved.split('.')[1]
        await pin_the_only_tablet(manager, ks_tablets, moved_name, node)

        async with new_test_table(manager, ks, "key int PRIMARY KEY, c int") as src:
            src_name = src.split('.')[1]
            await cql.run_async(f"CREATE TABLE {ks}.tab (key int PRIMARY KEY, c int)")
            await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab "
                                "WHERE key IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, key)")
            await wait_for_view(cql, "mv", len(servers))
            insert = cql.prepare(f"INSERT INTO {src} (key, c) VALUES (?, ?)")
            await asyncio.gather(*[cql.run_async(insert, [i, i]) for i in range(100)])
            await manager.api.keyspace_flush(node.ip_addr, ks, src_name)
            src_dir = await get_table_dir(manager, node, ks, src_name)
            tab_dir = await get_table_dir(manager, node, ks, "tab")
            for f in os.scandir(src_dir):
                if f.is_file():
                    shutil.copy(f.path, os.path.join(tab_dir, "upload"))

            log = await manager.server_open_log(node.server_id)
            await manager.api.enable_injection(node.ip_addr, "view_update_generator_consume_staging_sstable", one_shot=False)
            await manager.api.load_new_sstables(node.ip_addr, ks, "tab")
            await log.wait_for(f"Processing {ks} failed for table tab", timeout=60)
            if critical:
                await set_critical_disk_utilization(manager, node, True)

            await cql.run_async(f"DROP MATERIALIZED VIEW {ks}.mv")
            await cql.run_async(f"DROP TABLE {ks}.tab")
            await asyncio.wait_for(pin_the_only_tablet(manager, ks_tablets, moved_name, other), timeout=60)
            if critical:
                await set_critical_disk_utilization(manager, node, False)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migrated_tablet_releases_staging_sstables_on_critical_disk_utilization(manager: ScyllaClusterManager):
    """
    Verifies that a node whose disk is critically full lets go of the queued
    staging sstables of a tablet which moved to another node, and that the new
    node generates their view updates.
    Refs SCYLLADB-7735.
    """
    servers = await manager.servers_add(2, cmdline=["--smp", "1"], config=critical_disk_config)
    cql, _ = await manager.get_ready_cql(servers)
    node, other = servers

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          "AND tablets = {'initial': 1}") as ks, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as src, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as tab, \
            new_materialized_view(manager, tab, "*", "c, key", "key IS NOT NULL AND c IS NOT NULL") as mv:
        src_name = src.split('.')[1]
        tab_name = tab.split('.')[1]
        mv_name = mv.split('.')[1]
        await wait_for_view(cql, mv_name, len(servers))
        for table, server in [(src_name, node), (tab_name, node), (mv_name, other)]:
            await pin_the_only_tablet(manager, ks, table, server)

        insert = cql.prepare(f"INSERT INTO {src} (key, c) VALUES (?, ?)")
        await asyncio.gather(*[cql.run_async(insert, [i, i]) for i in range(100)])
        await manager.api.keyspace_flush(node.ip_addr, ks, src_name)
        src_dir = await get_table_dir(manager, node, ks, src_name)
        tab_dir = await get_table_dir(manager, node, ks, tab_name)
        for f in os.scandir(src_dir):
            if f.is_file():
                shutil.copy(f.path, os.path.join(tab_dir, "upload"))

        async def pending_work():
            metrics = await manager.metrics.query(node.ip_addr)
            return metrics.get("scylla_view_update_generator_sstables_pending_work")
        # A node whose disk is critically full rejects the load, so keep the sstables queued until then.
        fail_processing = "view_update_generator_consume_staging_sstable"
        log = await manager.server_open_log(node.server_id)
        await manager.api.enable_injection(node.ip_addr, fail_processing, one_shot=False)
        await manager.api.load_new_sstables(node.ip_addr, ks, tab_name)
        await log.wait_for(f"Processing {ks} failed for table {tab_name}", timeout=60)
        await set_critical_disk_utilization(manager, node, True)
        await manager.api.disable_injection(node.ip_addr, fail_processing)
        assert await pending_work() > 0

        await pin_the_only_tablet(manager, ks, tab_name, other)
        async def queue_empty():
            return await pending_work() == 0 or None
        await wait_for(queue_empty, time.time() + 60)

        async def view_complete():
            return len(await cql.run_async(f"SELECT key FROM {mv}")) == 100 or None
        await wait_for(view_complete, time.time() + 60)
        await set_critical_disk_utilization(manager, node, False)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_staging_processing_stops_when_disk_becomes_critically_full(manager: ScyllaClusterManager):
    """
    Verifies that staging sstables which are being processed when the disk
    becomes critically full go back to the queue, also when all their view
    updates are remote, so that nothing rejects them.
    Refs SCYLLADB-7735.
    """
    servers = await manager.servers_add(2, cmdline=["--smp", "1"], config=critical_disk_config)
    cql, _ = await manager.get_ready_cql(servers)
    node, other = servers

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          "AND tablets = {'initial': 1}") as ks, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as src, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as tab, \
            new_materialized_view(manager, tab, "*", "c, key", "key IS NOT NULL AND c IS NOT NULL") as mv:
        src_name = src.split('.')[1]
        tab_name = tab.split('.')[1]
        mv_name = mv.split('.')[1]
        await wait_for_view(cql, mv_name, len(servers))
        for table, server in [(src_name, node), (tab_name, node), (mv_name, other)]:
            await pin_the_only_tablet(manager, ks, table, server)

        insert = cql.prepare(f"INSERT INTO {src} (key, c) VALUES (?, ?)")
        await asyncio.gather(*[cql.run_async(insert, [i, i]) for i in range(100)])
        await manager.api.keyspace_flush(node.ip_addr, ks, src_name)
        src_dir = await get_table_dir(manager, node, ks, src_name)
        tab_dir = await get_table_dir(manager, node, ks, tab_name)
        for f in os.scandir(src_dir):
            if f.is_file():
                shutil.copy(f.path, os.path.join(tab_dir, "upload"))

        # Pauses after the check that is done before the processing of a table.
        pause = "view_update_generator_pause_before_processing"
        log = await manager.server_open_log(node.server_id)
        await manager.api.enable_injection(node.ip_addr, pause, one_shot=True)
        await manager.api.load_new_sstables(node.ip_addr, ks, tab_name)
        await log.wait_for(f"{pause}: waiting", timeout=60)
        await set_critical_disk_utilization(manager, node, True)
        mark = await log.mark()
        await manager.api.message_injection(node.ip_addr, pause)
        await log.wait_for("Not processing staging sstables until the disk utilization drops", from_mark=mark, timeout=60)
        assert os.listdir(os.path.join(tab_dir, "staging"))

        await set_critical_disk_utilization(manager, node, False)
        async def view_complete():
            return len(await cql.run_async(f"SELECT key FROM {mv}")) == 100 or None
        await wait_for(view_complete, time.time() + 60)


@pytest.mark.parametrize("during_round", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_with_queued_staging_sstables(manager: ScyllaClusterManager, during_round: bool):
    """
    Verifies that rows of staging sstables which are truncated before they are
    processed don't appear in the view, also when their table is truncated while
    it is being processed, or waits for another table in the same round.
    Reproduces SCYLLADB-7750.
    """
    node = await manager.server_add(cmdline=["--smp", "1"])
    cql, _ = await manager.get_ready_cql([node])
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          "AND tablets = {'enabled': false}") as ks, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as src, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as tab1, \
            new_test_table(manager, ks, "key int PRIMARY KEY, c int") as tab2, \
            new_materialized_view(manager, tab1, "*", "c, key", "key IS NOT NULL AND c IS NOT NULL") as mv1, \
            new_materialized_view(manager, tab2, "*", "c, key", "key IS NOT NULL AND c IS NOT NULL") as mv2:
        views = {tab1: mv1, tab2: mv2}
        src_name = src.split('.')[1]
        insert = cql.prepare(f"INSERT INTO {src} (key, c) VALUES (?, ?)")
        await asyncio.gather(*[cql.run_async(insert, [i, i]) for i in range(100)])
        await manager.api.keyspace_flush(node.ip_addr, ks, src_name)
        src_dir = await get_table_dir(manager, node, ks, src_name)

        # Sstables which fail to be processed stay in the queue.
        fail_processing = "view_update_generator_consume_staging_sstable"
        log = await manager.server_open_log(node.server_id)
        await manager.api.enable_injection(node.ip_addr, fail_processing, one_shot=False)
        for table, view in views.items():
            await wait_for_view(cql, view.split('.')[1], 1)
            tab_dir = await get_table_dir(manager, node, ks, table.split('.')[1])
            for f in os.scandir(src_dir):
                if f.is_file():
                    shutil.copy(f.path, os.path.join(tab_dir, "upload"))
            await manager.api.load_new_sstables(node.ip_addr, ks, table.split('.')[1])
        for table in views:
            await log.wait_for(f"Processing {ks} failed for table {table.split('.')[1]}", timeout=60)

        pause = "view_update_generator_pause_before_processing"
        if during_round:
            # Pauses the first table of the round, while the other one waits.
            await manager.api.enable_injection(node.ip_addr, pause, one_shot=True)
            await manager.api.wait_for_injection_enter(node.ip_addr, pause)
        for table in views:
            await cql.run_async(f"TRUNCATE {table}")
        await manager.api.disable_injection(node.ip_addr, fail_processing)
        if during_round:
            await manager.api.message_injection(node.ip_addr, pause)
            await log.wait_for("the table was truncated", timeout=60)

        async def queue_empty():
            metrics = await manager.metrics.query(node.ip_addr)
            return (metrics.get("scylla_view_update_generator_sstables_pending_work") == 0
                    and metrics.get("scylla_view_update_generator_queued_batches_count") == 0) or None
        await wait_for(queue_empty, time.time() + 60)
        for table in views:
            assert not list(await cql.run_async(f"SELECT key FROM {table}"))
        views_with_rows = [view for view in views.values() if list(await cql.run_async(f"SELECT key FROM {view}"))]
        assert not views_with_rows, f"The views {views_with_rows} have truncated rows"
