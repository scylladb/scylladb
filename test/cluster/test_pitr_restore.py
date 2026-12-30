#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for how a point-in-time restore of a table, which RESTORE TABLE starts,
# is run: by the group0 leader, with its state in group0. What the statement
# itself does is tested by test/cqlpy/test_pitr_restore.py.
#
# Restoring the data isn't implemented yet. These tests use the error injection
# pitr_restore_replay_nothing, with which a restore succeeds without restoring
# any data.

import asyncio
import glob
import json
import time

import pytest
from cassandra.protocol import InvalidRequest

from test.cluster.tasks.task_manager_client import TaskManagerClient
from test.cluster.tasks.task_manager_types import State
from test.cluster.util import ensure_group0_leader_on, new_test_keyspace
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts, wait_for_feature

PAUSE = 'pitr_restore_pause'
PAUSE_WHEN_READY = 'pitr_restore_pause_when_ready'
REPLAY_NOTHING = 'pitr_restore_replay_nothing'

# No test checks what is uploaded, so there is no server: connecting to port 0
# always fails.
ENDPOINT = {'name': 'ep', 'type': 'gs', 'uri': 'http://127.0.0.1:0', 'credentials_file': 'none'}
LOCATION = json.dumps({'endpoint': 'ep', 'bucket': 'b'})


async def set_backup_location(cql) -> None:
    await cql.run_async(f"ALTER CLUSTER WITH object_storage_endpoints = '{json.dumps([ENDPOINT])}'")
    await cql.run_async(f"ALTER CLUSTER WITH continuous_backup_location = '{LOCATION}'")


async def add_servers(manager: ScyllaClusterManager, count: int, injections: list[str], config: dict | None = None):
    servers = await manager.servers_add(count, auto_rack_dc='dc1', config={
        # Also after a restart of the node.
        'error_injections_at_startup': injections} | (config or {}))
    await set_backup_location(manager.get_cql())
    return servers


def keyspace(manager: ScyllaClusterManager, rf: int):
    return new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} "
                             "AND tablets = {'initial': 4}")


async def start_restore(cql, ks: str, host=None) -> None:
    """Creates the table src, and starts to restore it to the table dst"""
    await cql.run_async(f'CREATE TABLE {ks}.src (p int PRIMARY KEY) WITH continuous_backup_enabled = true')
    await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src', host=host)


async def wait_for_status(cql, ks: str, host, status: str):
    async def has_status():
        rows = await cql.run_async(f"SELECT * FROM system.table_restores WHERE keyspace_name = '{ks}' AND table_name = 'dst'", host=host)
        return rows[0] if rows and rows[0].status == status else None
    return await wait_for(has_status, time.time() + 60)


# The id that the restore, which must not end yet, has in the task manager.
async def restore_task_id(cql, ks: str, host) -> str:
    return str((await wait_for_status(cql, ks, host, 'RESTORING')).table_id)


async def wait_until_paused(manager: ScyllaClusterManager, server, injection: str = PAUSE, from_mark: int | None = None) -> None:
    log = await manager.server_open_log(server.server_id)
    await log.wait_for(f'{injection}: waiting for message', from_mark=from_mark, timeout=60)


# Check that a restore continues after the node that received the statement
# crashes, and then after the group0 leader, which runs the restore, crashes
# too. Check also that all the nodes have the same state at the end.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_survives_crashes(manager: ScyllaClusterManager) -> None:
    servers = await add_servers(manager, 3, [PAUSE, REPLAY_NOTHING])
    leader, coordinator, other = servers
    await ensure_group0_leader_on(manager, leader)
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with keyspace(manager, 3) as ks:
        await start_restore(cql, ks, host=hosts[1])
        await wait_until_paused(manager, leader)
        await manager.server_stop(coordinator.server_id, convict=True)
        await manager.server_start(coordinator.server_id)
        await manager.server_stop(leader.server_id, convict=True)
        # One of the other nodes continues the restore.
        waiting = [asyncio.create_task(wait_until_paused(manager, s)) for s in (coordinator, other)]
        _, pending = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        cql = manager.get_cql()
        hosts = await wait_for_cql_and_get_hosts(cql, [coordinator, other], time.time() + 60)
        await wait_for_status(cql, ks, hosts[0], 'RESTORING')
        with pytest.raises(InvalidRequest, match='being restored'):
            await cql.run_async(f'SELECT * FROM {ks}.dst')
        for server in (coordinator, other):
            await manager.api.disable_injection(server.ip_addr, PAUSE)
        await wait_for_status(cql, ks, hosts[0], 'DONE')
        await manager.server_start(leader.server_id)
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        rows = [await wait_for_status(cql, ks, host, 'DONE') for host in hosts]
        assert rows[0] == rows[1] == rows[2]
        for host in hosts:
            assert await cql.run_async(f'SELECT * FROM {ks}.dst', host=host) == []


# Check that when the leader changes without a crash, the old leader stops the
# restore, and that it continues it if it becomes the leader again. If the
# leader changes after the table is ready, check that the new leader doesn't
# restore the data again and that aborting the restore doesn't drop the table,
# because users may have changed it.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_leader_changes(manager: ScyllaClusterManager) -> None:
    servers = await add_servers(manager, 3, [PAUSE, PAUSE_WHEN_READY, REPLAY_NOTHING])
    await ensure_group0_leader_on(manager, servers[0])
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    logs = [await manager.server_open_log(server.server_id) for server in servers]
    async with keyspace(manager, 1) as ks:
        await start_restore(cql, ks)
        task_id = await restore_task_id(cql, ks, hosts[0])
        await wait_until_paused(manager, servers[0])
        mark = await logs[0].mark()
        await ensure_group0_leader_on(manager, servers[1])
        await logs[0].wait_for('Stopped restoring', from_mark=mark, timeout=60)
        await wait_until_paused(manager, servers[1])
        mark = await logs[0].mark()
        await ensure_group0_leader_on(manager, servers[0])
        await wait_until_paused(manager, servers[0], from_mark=mark)

        await manager.api.message_injection(servers[0].ip_addr, PAUSE)
        await wait_until_paused(manager, servers[0], PAUSE_WHEN_READY)
        await wait_for_status(cql, ks, hosts[0], 'RESTORING')
        await cql.run_async(f'INSERT INTO {ks}.dst (p) VALUES (1)', host=hosts[0])
        # Aborting the restore now must not drop the table.
        await TaskManagerClient(manager.api).abort_task(servers[2].ip_addr, task_id)
        mark = await logs[1].mark()
        await ensure_group0_leader_on(manager, servers[1])
        # It would wait in PAUSE first if it restored the data again.
        await wait_until_paused(manager, servers[1], PAUSE_WHEN_READY, from_mark=mark)
        assert not await logs[1].grep(f'{PAUSE}: waiting for message', from_mark=mark)
        await manager.api.disable_injection(servers[1].ip_addr, PAUSE_WHEN_READY)
        await wait_for_status(cql, ks, hosts[0], 'DONE')
        # Check that now the table can be used immediately on every node.
        for host in hosts:
            assert await cql.run_async(f'SELECT p FROM {ks}.dst', host=host) == [(1,)]
        for host in hosts:
            await wait_for_status(cql, ks, host, 'DONE')


# Check that a restore is a task, which can be listed, waited for and aborted
# from every node, and that the table of an aborted restore is dropped, without
# leaving a snapshot of it.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_task(manager: ScyllaClusterManager) -> None:
    servers = await add_servers(manager, 2, [PAUSE, REPLAY_NOTHING], {'auto_snapshot': True})
    await ensure_group0_leader_on(manager, servers[0])
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    tasks = TaskManagerClient(manager.api)
    async with keyspace(manager, 1) as ks:
        await start_restore(cql, ks)
        task_id = await restore_task_id(cql, ks, hosts[0])
        await wait_until_paused(manager, servers[0])
        for server, host in zip(servers, hosts):
            await wait_for_status(cql, ks, host, 'RESTORING')
            listed = await tasks.list_tasks(server.ip_addr, 'table_restore')
            assert [(t.task_id, t.state, t.keyspace, t.table) for t in listed] == [(task_id, State.running, ks, 'dst')]
            assert (await tasks.get_task_status(server.ip_addr, task_id)).state == State.running
        waiting = [asyncio.create_task(tasks.wait_for_task(s.ip_addr, task_id)) for s in servers]
        # Abort from the node that isn't running it.
        await tasks.abort_task(servers[1].ip_addr, task_id)
        for status in await asyncio.gather(*waiting):
            assert status.state == State.failed
            assert 'aborted' in status.error
        assert (await wait_for_status(cql, ks, hosts[0], 'ABORTED')).error == status.error
        # Wait until all the nodes finish to drop the table. A node that is in
        # the middle of it already has the new status.
        for server in servers:
            await read_barrier(manager.api, server.ip_addr)
        with pytest.raises(InvalidRequest, match='does not exist'):
            await cql.run_async(f'SELECT * FROM {ks}.dst')
        for server in servers:
            workdir = await manager.server_get_workdir(server.server_id)
            assert glob.glob(f'{workdir}/data/{ks}/src-*')
            assert not glob.glob(f'{workdir}/data/{ks}/dst-*/snapshots/*')
        # Check that the same name can be used again, and that waiting for a
        # restore that succeeds works too.
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        task_id = await restore_task_id(cql, ks, hosts[0])
        waiting = asyncio.create_task(tasks.wait_for_task(servers[1].ip_addr, task_id))
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE)
        assert (await waiting).state == State.done
        # Check that aborting a restore that ended does nothing.
        await tasks.abort_task(servers[0].ip_addr, task_id)
        assert await cql.run_async(f'SELECT * FROM {ks}.dst') == []


# Check that an error that may be temporary doesn't fail the restore, and that a
# node that is added later knows about the restore.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_retries(manager: ScyllaClusterManager) -> None:
    server, = await add_servers(manager, 1, [REPLAY_NOTHING])
    await manager.api.enable_injection(server.ip_addr, 'pitr_restore_temporary_failure', one_shot=True)
    cql = manager.get_cql()
    async with keyspace(manager, 1) as ks:
        await start_restore(cql, ks)
        await wait_for_status(cql, ks, None, 'DONE')
        log = await manager.server_open_log(server.server_id)
        assert await log.grep('will try again.*injected failure')
        await manager.server_add(property_file={'dc': 'dc1', 'rack': 'rack1'}, config={'error_injections_at_startup': []})
        servers = await manager.running_servers()
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        rows = [await wait_for_status(cql, ks, host, 'DONE') for host in hosts]
        assert len(rows) == 2 and rows[0] == rows[1]


# Check that during a rolling upgrade RESTORE TABLE is refused, and that after
# the last node is upgraded it works, without restarting again the nodes that
# were upgraded before. A node acts as one that wasn't upgraded yet by not
# announcing the feature.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_rolling_upgrade(manager: ScyllaClusterManager) -> None:
    servers = await manager.servers_add(2, auto_rack_dc='dc1', config={
        'error_injections_at_startup': [{'name': 'suppress_features', 'value': 'POINT_IN_TIME_RECOVERY'}]})

    async def upgrade(server):
        await manager.server_update_config(server.server_id, 'error_injections_at_startup', [REPLAY_NOTHING])
        await manager.server_restart(server.server_id)
        return await manager.get_ready_cql(servers)

    cql, hosts = await upgrade(servers[0])
    async with keyspace(manager, 1) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.src (p int PRIMARY KEY)')
        with pytest.raises(InvalidRequest, match='not all the nodes in the cluster support it yet'):
            await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src', host=hosts[0])
        # Check that the upgraded node already has the table, and that the
        # refused restore isn't in it.
        assert await cql.run_async('SELECT * FROM system.table_restores', host=hosts[0]) == []

        cql, hosts = await upgrade(servers[1])
        for host in hosts:
            await wait_for_feature('POINT_IN_TIME_RECOVERY', cql, host, time.time() + 60)
        # The leader runs the restore. Check that it can be the node that was
        # started before the feature was enabled.
        await ensure_group0_leader_on(manager, servers[0])
        await set_backup_location(cql)
        # Only a table that is created now has a complete backup.
        await cql.run_async(f'DROP TABLE {ks}.src')
        await cql.run_async(f'CREATE TABLE {ks}.src (p int PRIMARY KEY) WITH continuous_backup_enabled = true')
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src', host=hosts[0])
        for host in hosts:
            await wait_for_status(cql, ks, host, 'DONE')
            assert await cql.run_async(f'SELECT * FROM {ks}.dst', host=host) == []
