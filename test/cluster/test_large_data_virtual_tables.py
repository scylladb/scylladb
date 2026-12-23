#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import glob
import os
import time

import pytest

from test.pylib.internal_types import ServerInfo
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for

PAUSE_DROP = "pause_legacy_large_data_tables_drop"

# The production default, in seconds. The test suite uses 5 minutes, so a
# group 0 operation that waits for the paused drop would fail slowly.
GROUP0_TIMEOUT = 60


async def wait_for_legacy_tables_dropped(manager: ScyllaClusterManager, server: ServerInfo) -> None:
    workdir = await manager.server_get_workdir(server.server_id)
    legacy_table_dirs = os.path.join(workdir, "data", "system", "large_*-*")

    async def dropped():
        return None if glob.glob(legacy_table_dirs) else True

    await wait_for(dropped, time.time() + 60)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_join_does_not_wait_for_legacy_tables_drop(manager: ScyllaClusterManager):
    """
    Reproduces SCYLLADB-4940. A joining node replaces the legacy system.large_*
    tables with virtual tables when it loads the group 0 snapshot. The join
    must not wait until the legacy tables are dropped from disk.
    """
    await manager.server_add()
    config = {
        'error_injections_at_startup': [PAUSE_DROP],
        'group0_raft_op_timeout_in_ms': GROUP0_TIMEOUT * 1000,
    }
    server = await manager.server_add(start=False, config=config)
    log = await manager.server_open_log(server.server_id)
    start = asyncio.create_task(manager.server_start(server.server_id))
    await log.wait_for(f"{PAUSE_DROP}: waiting for message")
    # Only the join must not wait for the drop.
    # The bootstrap after it waits, because the dropped tables keep the old
    # token metadata until they are gone.
    joined = asyncio.create_task(log.wait_for("join: success"))
    join_failed = asyncio.create_task(log.wait_for("will not join the cluster"))
    done, _ = await asyncio.wait([joined, join_failed], return_when=asyncio.FIRST_COMPLETED)
    joined.cancel()
    join_failed.cancel()
    assert joined in done, "The join waits until the legacy tables are dropped"
    await manager.api.message_injection(server.ip_addr, PAUSE_DROP)
    await start
    cql, hosts = await manager.get_ready_cql([server])
    await cql.run_async("SELECT * FROM system.large_partitions", host=hosts[0])
    await wait_for_legacy_tables_dropped(manager, server)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_group0_does_not_wait_for_legacy_tables_drop(manager: ScyllaClusterManager):
    """
    Reproduces SCYLLADB-4940. When LARGE_DATA_VIRTUAL_TABLES gets enabled in a
    running cluster, each node replaces the legacy system.large_* tables while
    it applies the group 0 command. Group 0 must keep working until the legacy
    tables are dropped from disk.
    """
    suppress = {'name': 'suppress_features', 'value': 'LARGE_DATA_VIRTUAL_TABLES'}
    servers = await manager.servers_add(2, config={'error_injections_at_startup': [suppress]})
    for server in servers:
        await manager.server_update_config(server.server_id, 'error_injections_at_startup', [PAUSE_DROP])
    await manager.server_restart(servers[0].server_id)
    # The feature gets enabled once the second node supports it too.
    restart = asyncio.create_task(manager.server_restart(servers[1].server_id))
    for server in servers:
        await manager.api.wait_for_injection_enter(server.ip_addr, PAUSE_DROP)
        await read_barrier(manager.api, server.ip_addr, timeout=GROUP0_TIMEOUT)
    await restart
    cql, hosts = await manager.get_ready_cql(servers)
    for host in hosts:
        await cql.run_async("SELECT * FROM system.large_partitions", host=host)
    for server in servers:
        await manager.api.message_injection(server.ip_addr, PAUSE_DROP)
    for server in servers:
        await wait_for_legacy_tables_dropped(manager, server)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_failed_start_during_compaction_with_large_rows(manager: ScyllaClusterManager):
    """
    Reproduces SCYLLADB-7585. A start that fails after compactions were enabled
    must not abort. A stopped compaction deletes its large-data sstables, which
    needs the system keyspace while the legacy system.large_* tables are in use.
    test_failed_startup_flushes_object_storage_tables checks the shutdown order.
    """
    suppress = {'name': 'suppress_features', 'value': 'LARGE_DATA_VIRTUAL_TABLES'}
    server = await manager.server_add(config={
        'compaction_large_row_warning_threshold_mb': 1,
        'error_injections_at_startup': [suppress],
    }, cmdline=['--logger-log-level', 'compaction=debug'])
    cql = manager.get_cql()
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                        " AND tablets = {'initial': 1}")
    # Small output sstables, so that some are complete when the compaction is stopped.
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v blob) WITH compression = {}"
                        " AND compaction = {'class': 'LeveledCompactionStrategy', 'sstable_size_in_mb': 1}")
    await manager.api.disable_autocompaction(server.ip_addr, "ks")
    insert = cql.prepare("INSERT INTO ks.t (pk, v) VALUES (?, ?)")
    for _ in range(5):
        for pk in range(12):
            await cql.run_async(insert, [pk, bytes(1200 * 1024)])
        await manager.api.keyspace_flush(server.ip_addr, "ks")
    await manager.server_stop_gracefully(server.server_id)

    # The compaction reads 72 MB at 1 MB/s, so it is still running when the start fails.
    pause = 'pause_before_starting_auth_service'
    await manager.server_update_config(server.server_id, config_options={
        'compaction_throughput_mb_per_sec': 1,
        'error_injections_at_startup': [suppress, pause],
        # The query needs a capture group for the role name.
        'authenticator': 'CertificateAuthenticator',
        'auth_certificate_role_queries': [{'source': 'SUBJECT', 'query': 'CN='}],
    })
    log = await manager.server_open_log(server.server_id)
    mark = await log.mark()
    start = asyncio.create_task(manager.server_start(server.server_id,
                                                     expected_error="Role query must have exactly one mark expression"))
    await log.wait_for(f"{pause}: waiting for message", from_mark=mark)
    # Each output sstable has one large row, so the first one is complete when the second is written.
    first_output, _ = await log.wait_for(r":comp\] large_data - Writing large row ks/t", from_mark=mark)
    await log.wait_for(r":comp\] large_data - Writing large row ks/t", from_mark=first_output)
    await manager.api.message_injection(server.ip_addr, pause)
    await start
    assert await log.grep(r"Compact ks\.t .*Deleting sstable\(s\) .* never attached", from_mark=mark), \
        "The compaction was not stopped by the failed start"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_quarantined_large_data_sstable_after_drain(manager: ScyllaClusterManager):
    """
    A drained node still serves the REST API, but its system keyspace is
    unplugged. Dropping a quarantined sstable that has a large row must not
    abort the node while the legacy system.large_* tables are in use.
    """
    server = await manager.server_add(config={
        'compaction_large_row_warning_threshold_mb': 1,
        'error_injections_at_startup': [{'name': 'suppress_features', 'value': 'LARGE_DATA_VIRTUAL_TABLES'}],
    })
    cql = manager.get_cql()
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v blob)")
    await cql.run_async(cql.prepare("INSERT INTO ks.t (pk, v) VALUES (?, ?)"), [0, bytes(1200 * 1024)])
    await manager.server_stop_gracefully(server.server_id)

    workdir = await manager.server_get_workdir(server.server_id)
    [table_dir] = glob.glob(os.path.join(workdir, "data", "ks", "t-*"))
    quarantine = os.path.join(table_dir, "quarantine")
    os.makedirs(quarantine, exist_ok=True)
    components = glob.glob(os.path.join(table_dir, "*-big-*"))
    assert components
    for path in components:
        os.rename(path, os.path.join(quarantine, os.path.basename(path)))
    await manager.server_start(server.server_id)

    await manager.api.drain(server.ip_addr)
    await manager.api.client.post("/storage_service/drop_quarantined_sstables", host=server.ip_addr,
                                  params={'keyspace': 'ks', 'accept_data_resurrection_risk': 'true'})
    # The files are removed when the last reference to the sstable is dropped, maybe after the request.
    async def deleted():
        return True if not glob.glob(os.path.join(quarantine, "*-big-Data.db")) else None
    await wait_for(deleted, time.time() + 60)
    await manager.server_stop_gracefully(server.server_id)
