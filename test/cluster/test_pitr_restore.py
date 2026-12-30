#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for how a point-in-time restore of a table, which RESTORE TABLE starts,
# is run: by the group0 leader, with its state in group0, and by all the nodes,
# which write the data. What the statement itself does, and which data is
# restored on a single node, is tested by test/cqlpy/test_pitr_restore.py.

import asyncio
import glob
import json
import time

import pytest
from cassandra import ConsistencyLevel
from cassandra.protocol import InvalidRequest
from cassandra.query import SimpleStatement

from test.cluster.tasks.task_manager_client import TaskManagerClient
from test.cluster.tasks.task_manager_types import State
from test.cluster.test_hints import await_sync_point, create_sync_point
from test.cluster.test_pitr_archive import PREFIX, backup_objects, list_objects
from test.cluster.util import disable_schema_agreement_wait, ensure_group0_leader_on, mark_logs, move_group0_leader, new_test_keyspace, wait_for_any_log
from test.pylib.object_storage import Storage
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_count, get_tablet_replica
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts, wait_for_feature

# Before the restore of the data begins.
PAUSE = 'pitr_restore_pause'
# After each batch of writes, on the node that sends them.
PAUSE_REPLAY = 'pitr_replay_pause'
# After the new table can be used, before the status is DONE.
PAUSE_WHEN_READY = 'pitr_restore_pause_when_ready'

ROWS = [(p, p * 10) for p in range(200)]


async def set_backup_location(cql, storage: Storage) -> None:
    location = {'endpoint': storage.address, 'bucket': storage.bucket_name, 'prefix': PREFIX}
    await cql.run_async(f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location)}'")


async def add_servers(manager: ScyllaClusterManager, storage: Storage, count: int, injections: list[str] = [], config: dict | None = None, **kwargs):
    servers = await manager.servers_add(count, config={
        'object_storage_endpoints': storage.create_endpoint_conf(),
        # Also after a restart of the node.
        'error_injections_at_startup': injections} | (config or {}), **(kwargs or {'auto_rack_dc': 'dc1'}))
    await set_backup_location(manager.get_cql(), storage)
    return servers


def keyspace(manager: ScyllaClusterManager, rf: int):
    return new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} "
                             "AND tablets = {'initial': 4}")


async def write(cql, table: str, rows, consistency_level=ConsistencyLevel.QUORUM, host=None) -> None:
    statement = cql.prepare(f'INSERT INTO {table} (p, v) VALUES (?, ?)')
    statement.consistency_level = consistency_level
    await asyncio.gather(*(cql.run_async(statement, row, host=host) for row in rows))


async def contents(cql, table: str, host=None, consistency_level=ConsistencyLevel.QUORUM) -> list[tuple]:
    rows = await cql.run_async(SimpleStatement(f'SELECT p, v FROM {table}', consistency_level=consistency_level), host=host)
    return sorted((row.p, row.v) for row in rows)


async def create_source(cql, ks: str) -> None:
    await cql.run_async(f'CREATE TABLE {ks}.src (p int PRIMARY KEY, v int) WITH continuous_backup_enabled = true')


async def start_restore(cql, ks: str, host=None) -> None:
    """Creates the table src with ROWS, and starts to restore it to the table dst"""
    await create_source(cql, ks)
    await write(cql, f'{ks}.src', ROWS)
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
async def test_restore_survives_crashes(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, [PAUSE])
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
        # The data must be written to all the replicas.
        await manager.server_start(leader.server_id)
        await manager.api.disable_injection(leader.ip_addr, PAUSE)
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        rows = [await wait_for_status(cql, ks, host, 'DONE') for host in hosts]
        assert rows[0] == rows[1] == rows[2]
        for host in hosts:
            assert await contents(cql, f'{ks}.dst', host=host, consistency_level=ConsistencyLevel.ONE) == ROWS


# Check that when the leader changes without a crash, the old leader stops the
# restore, and that it continues it if it becomes the leader again. If the
# leader changes after the table is ready, check that the new leader doesn't
# restore the data again and that aborting the restore doesn't drop the table,
# because users may have changed it.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_leader_changes(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, [PAUSE, PAUSE_WHEN_READY])
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with keyspace(manager, 1) as ks:
        await start_restore(cql, ks)
        task_id = await restore_task_id(cql, ks, hosts[0])
        first, _ = await wait_for_any_log(manager, servers, f'{PAUSE}: waiting for message')
        second = next(server for server in servers if server != first)
        log = await manager.server_open_log(first.server_id)
        await ensure_group0_leader_on(manager, second)
        await log.wait_for('Stopped restoring', timeout=60)
        await wait_until_paused(manager, second)
        mark = await log.mark()
        await ensure_group0_leader_on(manager, first)
        await wait_until_paused(manager, first, from_mark=mark)

        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE)
        await wait_for_any_log(manager, servers, f'{PAUSE_WHEN_READY}: waiting for message')
        await wait_for_status(cql, ks, hosts[0], 'RESTORING')
        await cql.run_async(f'INSERT INTO {ks}.dst (p, v) VALUES (1000, 1)', host=hosts[0])
        # Aborting the restore now must not drop the table.
        await TaskManagerClient(manager.api).abort_task(servers[2].ip_addr, task_id)
        marks = await mark_logs(manager, servers)
        await move_group0_leader(manager, servers)
        await wait_for_any_log(manager, servers, f'{PAUSE_WHEN_READY}: waiting for message', marks)
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE_WHEN_READY)
        await wait_for_status(cql, ks, hosts[0], 'DONE')
        for server, mark in zip(servers, marks):
            log = await manager.server_open_log(server.server_id)
            assert not await log.grep('Restoring table .* from the commitlogs', from_mark=mark)
        # Check that now the table can be used immediately on every node.
        for host in hosts:
            assert await contents(cql, f'{ks}.dst', host=host) == ROWS + [(1000, 1)]
        for host in hosts:
            await wait_for_status(cql, ks, host, 'DONE')


# Check that a restore is a task, which can be listed, waited for and aborted
# from every node, and that the table of an aborted restore is dropped, without
# leaving a snapshot of it.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_task(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 2, [PAUSE], {'auto_snapshot': True})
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
        assert await contents(cql, f'{ks}.dst') == ROWS


# Check that an error that may be temporary doesn't fail the restore, and that a
# node that is added later knows about the restore.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_retries(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    server, = await add_servers(manager, s3_storage, 1)
    await manager.api.enable_injection(server.ip_addr, 'pitr_restore_temporary_failure', one_shot=True)
    cql = manager.get_cql()
    async with keyspace(manager, 1) as ks:
        await start_restore(cql, ks)
        await wait_for_status(cql, ks, None, 'DONE')
        log = await manager.server_open_log(server.server_id)
        assert await log.grep('will try again.*injected failure')
        assert await contents(cql, f'{ks}.dst') == ROWS
        await manager.server_add(property_file={'dc': 'dc1', 'rack': 'rack1'}, config={'object_storage_endpoints': s3_storage.create_endpoint_conf()})
        servers = await manager.running_servers()
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        rows = [await wait_for_status(cql, ks, host, 'DONE') for host in hosts]
        assert len(rows) == 2 and rows[0] == rows[1]


# Check that during a rolling upgrade RESTORE TABLE is refused, and that after
# the last node is upgraded it works, without restarting again the nodes that
# were upgraded before. A node acts as one that wasn't upgraded yet by not
# announcing the feature.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_rolling_upgrade(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await manager.servers_add(2, auto_rack_dc='dc1', config={
        'object_storage_endpoints': s3_storage.create_endpoint_conf(),
        'error_injections_at_startup': [{'name': 'suppress_features', 'value': 'POINT_IN_TIME_RECOVERY'}]})

    async def upgrade(server):
        await manager.server_update_config(server.server_id, 'error_injections_at_startup', [])
        await manager.server_restart(server.server_id)
        return await manager.get_ready_cql(servers)

    cql, hosts = await upgrade(servers[0])
    async with keyspace(manager, 1) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.src (p int PRIMARY KEY, v int)')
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
        await set_backup_location(cql, s3_storage)
        # Only a table that is created now has a complete backup.
        await cql.run_async(f'DROP TABLE {ks}.src')
        await start_restore(cql, ks, host=hosts[0])
        for host in hosts:
            await wait_for_status(cql, ks, host, 'DONE')
            assert await contents(cql, f'{ks}.dst', host=host) == ROWS


# Check that the restore continues, and restores everything, after the nodes
# that write the data crash in the middle of it, first one that isn't the leader
# and then the leader.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_survives_crashes_during_replay(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, [PAUSE_REPLAY])
    leader, worker, other = servers
    await ensure_group0_leader_on(manager, leader)
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with keyspace(manager, 3) as ks:
        await start_restore(cql, ks, host=hosts[0])
        # All the nodes take part.
        for server in servers:
            await wait_until_paused(manager, server, PAUSE_REPLAY)
        await manager.server_stop(worker.server_id, convict=True)
        await manager.server_start(worker.server_id)
        await manager.server_stop(leader.server_id, convict=True)
        await manager.server_start(leader.server_id)
        cql, hosts = await manager.get_ready_cql(servers)
        await wait_for_status(cql, ks, hosts[2], 'RESTORING')
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        for host in hosts:
            await wait_for_status(cql, ks, host, 'DONE')
            assert await contents(cql, f'{ks}.dst', host=host, consistency_level=ConsistencyLevel.ONE) == ROWS


# Check that dropping the new table while its data is being written aborts the
# restore immediately on all the nodes, without errors in their logs, and that
# the same name can be restored again.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_during_replay(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 2, [PAUSE_REPLAY])
    logs = [await manager.server_open_log(server.server_id) for server in servers]
    cql = manager.get_cql()
    async with keyspace(manager, 2) as ks:
        await start_restore(cql, ks)
        for server in servers:
            await wait_until_paused(manager, server, PAUSE_REPLAY)
        marks = [await log.mark() for log in logs]
        await cql.run_async(f'DROP TABLE {ks}.dst')
        await wait_for_status(cql, ks, None, 'ABORTED')
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        await wait_for_status(cql, ks, None, 'DONE')
        assert await contents(cql, f'{ks}.dst') == ROWS
        for log, mark in zip(logs, marks):
            assert not await log.grep('^(ERROR|WARN)', from_mark=mark)


# Check that a write that only some of the replicas got is restored, and to all
# the replicas, although nothing repaired the source table.
async def test_restore_write_to_one_replica(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, config={'hinted_handoff_enabled': False})
    # The test depends on where the tablets are.
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    async with keyspace(manager, 3) as ks:
        await create_source(cql, ks)
        await write(cql, f'{ks}.src', ROWS[:100], ConsistencyLevel.ALL)
        await manager.server_stop_gracefully(servers[2].server_id)
        await write(cql, f'{ks}.src', ROWS[100:], ConsistencyLevel.ONE)
        await manager.server_start(servers[2].server_id)
        cql, hosts = await manager.get_ready_cql(servers)
        assert await contents(cql, f'{ks}.src', hosts[2], ConsistencyLevel.ONE) == ROWS[:100]
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        for host in hosts:
            await wait_for_status(cql, ks, host, 'DONE')
            assert await contents(cql, f'{ks}.dst', host, ConsistencyLevel.ONE) == ROWS


# Check that a write that reached its replica late, as a hint, is restored
# according to the time of the write, and not that of its arrival.
async def test_restore_late_hint(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 2, config={'hinted_handoff_enabled': True})
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with keyspace(manager, 1) as ks:
        await create_source(cql, ks)
        await manager.server_stop_gracefully(servers[1].server_id)
        await write(cql, f'{ks}.src', ROWS, ConsistencyLevel.ANY, host=hosts[0])
        # With a replication factor of 1, about half of the rows are only hints.
        until = time.time_ns() // 1000
        await manager.server_start(servers[1].server_id)
        await manager.server_sees_other_server(servers[0].ip_addr, servers[1].ip_addr)
        sync_point = await create_sync_point(manager.api.client, servers[0].ip_addr)
        assert await await_sync_point(manager.api.client, servers[0].ip_addr, sync_point, 60)
        cql, hosts = await manager.get_ready_cql(servers)
        await write(cql, f'{ks}.src', [(1000, 1)])
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src USING TIMESTAMP {until}')
        await wait_for_status(cql, ks, None, 'DONE')
        assert await contents(cql, f'{ks}.dst') == ROWS


# Check that a restore has the last writes of a node that was down when the
# restore began, before it uploaded them, if it came back before the end.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_node_comes_back(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    # With commitlog_sync = batch, a node that is killed doesn't lose writes. All
    # the nodes are in one rack, so that each of them has some of the tablets.
    servers = await add_servers(manager, s3_storage, 3, [PAUSE_REPLAY], property_file={'dc': 'dc1', 'rack': 'r1'}, config={
        'commitlog_sync': 'batch', 'rf_rack_valid_keyspaces': False, 'enforce_rack_list': False})
    # The test depends on where the tablets are.
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
    async with keyspace(manager, 1) as ks:
        await create_source(cql, ks)
        await write(cql, f'{ks}.src', ROWS)
        tablets = await get_all_tablet_replicas(manager, servers[0], ks, 'src')
        assert len({tablet.replicas[0][0] for tablet in tablets}) == 3
        leader, other, down = servers
        await ensure_group0_leader_on(manager, leader)
        await manager.server_stop(down.server_id, convict=True)
        cql, _ = await manager.get_ready_cql([leader, other])
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        # Now the restore already listed what was uploaded. It can't end before
        # the node is up: either it paused after it wrote the first batch, or it
        # can't write it, because it needs a replica on the node that is down.
        log = await manager.server_open_log(leader.server_id)
        await log.wait_for('Restoring table .* from .* parts of the archived commitlog', timeout=60)
        await manager.server_start(down.server_id)
        cql, _ = await manager.get_ready_cql(servers)
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await wait_for_status(cql, ks, None, 'DONE')
        assert await contents(cql, f'{ks}.dst') == ROWS
        restored = [(await manager.metrics.query(server.ip_addr)).get('scylla_pitr_restored_writes') or 0 for server in servers]
        assert sum(restored) >= len(ROWS)


# Check that a restore waits for a node that is down only if this node may have
# writes from before the time to restore to that it didn't upload yet. The new
# table is in another rack, so the restore doesn't need this node to write to it.
# Also check that when the node comes back, the restore finds also objects that
# are numbered before those that it already restored: a node can upload several
# objects at the same time, and finish the first one last.
async def test_restore_waits_for_last_writes(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    # With commitlog_sync = batch, a node that is killed doesn't lose writes.
    servers = await add_servers(manager, s3_storage, 3, config={'commitlog_sync': 'batch'}, property_file=[
        {'dc': 'dc1', 'rack': 'r1'}, {'dc': 'dc1', 'rack': 'r2'}, {'dc': 'dc1', 'rack': 'r2'}])
    down, *others = servers
    host_id = await manager.get_host_id(down.server_id)
    cql = manager.get_cql()
    # Upload only when the test asks for it.
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')

    def keyspace_in_rack(rack: str):
        return new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['{rack}']}} AND tablets = {{'initial': 4}}")

    async with keyspace_in_rack('r1') as source_ks, keyspace_in_rack('r2') as ks:
        await create_source(cql, source_ks)
        await write(cql, f'{source_ks}.src', ROWS)
        uploaded_time = time.time()
        # A write may reach the node up to 5 seconds late, so the node must
        # upload at least 5 seconds after this time.
        await asyncio.sleep(5.1)
        await manager.api.client.post('/storage_service/continuous_backup/sync', host=down.ip_addr)
        more_rows = [(p, 1) for p in range(900, 910)]
        await write(cql, f'{source_ks}.src', more_rows)
        await manager.api.client.post('/storage_service/continuous_backup/sync', host=down.ip_addr)
        # Only this node has these writes, and it doesn't upload them.
        last_rows = [(p, 1) for p in range(1000, 1010)]
        await write(cql, f'{source_ks}.src', last_rows)
        await ensure_group0_leader_on(manager, others[0])
        await manager.server_stop(down.server_id, convict=True)
        cql, _ = await manager.get_ready_cql(others)

        # The driver may wait long for the node that is down.
        with disable_schema_agreement_wait(cql):
            # The node uploaded everything until this time, so it isn't needed.
            await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {source_ks}.src USING TIMESTAMP {int(uploaded_time * 1000000)}')
            await wait_for_status(cql, ks, None, 'DONE')
            assert await contents(cql, f'{ks}.dst') == ROWS
            await cql.run_async(f'DROP TABLE {ks}.dst')

            # Pretend that the node was still uploading its first object when it
            # went down.
            first, second = backup_objects(s3_storage, f'commitlog/{host_id}/')
            content = first.get()['Body'].read()
            first.delete()
            directory, name = second.key.rsplit('/', 1)
            # Requests share the objects of a node by the remainder of this number,
            # so this one is in the same request as the second.
            number = int(name.split('_')[0]) - 60
            first_key = f"{directory}/{number:020}_{first.key.split('_', 1)[1]}"

            # To restore to the present, its last writes are needed.
            log = await manager.server_open_log(others[0].server_id)
            await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {source_ks}.src')
            await log.wait_for(f'Failed to restore {ks}.dst .*will try again: .*may have writes from before the time to restore to', timeout=60)
            await wait_for_status(cql, ks, None, 'RESTORING')
        s3_storage.get_resource().Object(s3_storage.bucket_name, first_key).put(Body=content)
        await manager.server_start(down.server_id)
        cql, _ = await manager.get_ready_cql(servers)
        await wait_for_status(cql, ks, None, 'DONE')
        assert await contents(cql, f'{ks}.dst') == ROWS + more_rows + last_rows


# Check that a restore waits for a node that is down if it should have replicas
# of the new table, and ends after this node is removed, because then other nodes
# get these replicas. The last writes of the removed node were not uploaded, but
# they are also restored, because the other replicas have them.
async def test_restore_after_node_is_removed(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, property_file={'dc': 'dc1', 'rack': 'r1'}, config={
        'rf_rack_valid_keyspaces': False, 'enforce_rack_list': False})
    cql = manager.get_cql()
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
    async with keyspace(manager, 2) as ks:
        await create_source(cql, ks)
        await write(cql, f'{ks}.src', ROWS)
        leader, other, down = servers
        down_id = await manager.get_host_id(down.server_id)
        tablets = await get_all_tablet_replicas(manager, leader, ks, 'src')
        assert any(host == down_id for tablet in tablets for host, _ in tablet.replicas)
        await ensure_group0_leader_on(manager, leader)
        await manager.server_stop(down.server_id, convict=True)
        cql, _ = await manager.get_ready_cql([leader, other])
        log = await manager.server_open_log(leader.server_id)
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        await log.wait_for('Failed to restore .*dst .*will try again', timeout=60)
        rows = await cql.run_async(f"SELECT status FROM system.table_restores WHERE keyspace_name = '{ks}' AND table_name = 'dst'")
        assert rows[0].status == 'RESTORING'
        await manager.remove_node(leader.server_id, down.server_id)
        await wait_for_status(cql, ks, None, 'DONE')
        assert await contents(cql, f'{ks}.dst') == ROWS


# Check that a table is restored correctly if its tablets were split, moved and
# merged between the writes, so its writes are in the commitlogs of several
# nodes and shards. Do it in a keyspace with a numeric replication factor, which
# isn't restricted to a tablet replica in each rack.
async def test_restore_after_tablet_changes(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 2, property_file={'dc': 'dc1', 'rack': 'r1'}, config={
        'rf_rack_valid_keyspaces': False, 'enforce_rack_list': False, 'tablet_load_stats_refresh_interval_in_seconds': 1})
    cql = manager.get_cql()
    async with keyspace(manager, 1) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.src (p int PRIMARY KEY, v int) WITH continuous_backup_enabled = true AND tablets = {{'min_tablet_count': 1}}")
        rows = {}

        async def write_rows(first: int, version: int) -> None:
            # Also replace half of the rows that were written before.
            new = {p: version for p in range(first - 50, first + 50)}
            rows.update(new)
            await write(cql, f'{ks}.src', new.items())

        async def resize(count: int) -> None:
            await cql.run_async(f"ALTER TABLE {ks}.src WITH tablets = {{'min_tablet_count': {count}}}")

            async def resized():
                return await get_tablet_count(manager, servers[0], ks, 'src') == count or None
            await wait_for(resized, time.time() + 120)

        initial = await get_tablet_count(manager, servers[0], ks, 'src')
        await write_rows(50, 1)
        await resize(initial * 2)
        await write_rows(100, 2)
        await manager.disable_tablet_balancing()
        token = 0
        source_host, source_shard = await get_tablet_replica(manager, servers[0], ks, 'src', token)
        host_ids = [await manager.get_host_id(server.server_id) for server in servers]
        other_host = next(h for h in host_ids if h != source_host)
        await manager.api.move_tablet(servers[0].ip_addr, ks, 'src', source_host, source_shard, other_host, 0, token)
        await write_rows(150, 3)
        await manager.enable_tablet_balancing()
        await resize(initial)
        await write_rows(200, 4)
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        await wait_for_status(cql, ks, None, 'DONE')
        assert await contents(cql, f'{ks}.dst') == sorted(rows.items())


# Check what can expire in the middle of a restore. With per-row TTL, a row that
# seems to have expired, because a newer expiration time wasn't restored yet,
# must not be deleted. An expired value must not be purged before an older value
# that it replaced is restored.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_expiration_during_restore(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    server, = await add_servers(manager, s3_storage, 1, [PAUSE_REPLAY], {'alternator_ttl_period_in_seconds': 0.1})
    cql = manager.get_cql()
    async with keyspace(manager, 1) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.src (p int, c int, e bigint TTL, v int, b blob, PRIMARY KEY (p, c)) "
                            "WITH continuous_backup_enabled = true AND tombstone_gc = {'mode': 'immediate'}")
        t = time.time_ns() // 1000
        future = t // 1000000 + 100000
        past = t // 1000000 - 100
        await cql.run_async(f'INSERT INTO {ks}.src (p, c, e) VALUES (1, 1, {past}) USING TIMESTAMP {t + 1}')
        await cql.run_async(f'INSERT INTO {ks}.src (p, c) VALUES (1, 2) USING TIMESTAMP {t + 1}')
        await cql.run_async(f'UPDATE {ks}.src USING TTL 1 AND TIMESTAMP {t + 3} SET v = 1 WHERE p = 1 AND c = 2')
        # Data is restored in batches, and this is enough to end the first one.
        await cql.run_async(f'INSERT INTO {ks}.src (p, c, b) VALUES (1, 3, %s) USING TIMESTAMP {t + 1}', [bytes(1024 * 1024)])
        await cql.run_async(f'UPDATE {ks}.src USING TIMESTAMP {t + 3} SET e = {future} WHERE p = 1 AND c = 1')
        await cql.run_async(f'UPDATE {ks}.src USING TIMESTAMP {t + 2} SET v = 2 WHERE p = 1 AND c = 2')
        # Wait until the value with the TTL expired. It isn't purged if it
        # expired in the same second as the oldest write to the new table that
        # is in the commitlog, or later.
        await asyncio.sleep(3 - time.time() % 1)
        # The source's first row was already deleted, but after this time.
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src USING TIMESTAMP {t + 3}')
        await wait_until_paused(manager, server, PAUSE_REPLAY)

        async def scan_passes() -> float:
            name = 'scylla_expiration_scan_passes'
            return (await manager.metrics.query(server.ip_addr, names=[name])).get(name)
        passes = await scan_passes()

        async def scanned():
            # Of all the shards, each at least twice.
            return await scan_passes() > passes + 10 or None
        await wait_for(scanned, time.time() + 60)
        await manager.api.keyspace_flush(server.ip_addr, ks, 'dst')
        await manager.api.keyspace_compaction(server.ip_addr, ks, 'dst')
        await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await wait_for_status(cql, ks, None, 'DONE')
        # The cache may still have an expired value that was already purged from
        # disk.
        rows = await cql.run_async(f'SELECT c, e, v FROM {ks}.dst BYPASS CACHE')
        assert sorted(rows) == [(1, future, None), (2, None, None), (3, None, None)]
