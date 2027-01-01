#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for how a point-in-time restore of a table, which RESTORE TABLE starts,
# is run: by the group0 leader, with its state in group0, and by all the nodes,
# which write the data. What the statement itself does, and which data is
# restored on a single node, is tested by test/cqlpy/test_pitr_restore.py, and
# the similar operation of Alternator by test/alternator/test_pitr.py.

import asyncio
import glob
import json
import re
import time

import pytest
from botocore.exceptions import ClientError
from cassandra import ConsistencyLevel
from cassandra.protocol import InvalidRequest
from cassandra.query import SimpleStatement

from test.alternator.util import full_scan
from test.cluster.tasks.task_manager_client import TaskManagerClient
from test.cluster.tasks.task_manager_types import State
from test.cluster.test_alternator import alternator_config, get_alternator
from test.cluster.test_hints import await_sync_point, create_sync_point
from test.cluster.test_pitr_archive import PREFIX, backup_objects, list_objects
from test.cluster.util import disable_schema_agreement_wait, ensure_group0_leader_on, get_coordinator_host, mark_logs, move_group0_leader, new_test_keyspace, wait_for_any_log
from test.pylib.object_storage import Storage
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_count, get_tablet_replica
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts, wait_for_feature

# Before the restore of the data begins.
PAUSE = 'pitr_restore_pause'
# After each batch of writes, on the node that sends them.
PAUSE_REPLAY = 'pitr_replay_pause'
# In the repair of a tablet, on one of its replicas.
PAUSE_REPAIR = 'repair_tablet_repair_task_impl_run'
# After the new table can be used, before the status is DONE.
PAUSE_WHEN_READY = 'pitr_restore_pause_when_ready'
# While building a view, on each node.
PAUSE_BUILD_VIEW = 'view_building_worker_pause_build_range_task'

# In the log of the leader. If the leader changes right after it created the
# indexes, only the next one writes this.
BUILDING_INDEXES = 'Building 1 indexes of the restored table|Continuing to build the indexes of the restored table'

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


async def enable_alternator_backup(client, table: str) -> None:
    """Enables continuous backup, and waits until the table can be restored: after its first snapshot is backed up"""
    await asyncio.to_thread(client.update_continuous_backups, TableName=table, PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True})

    async def restorable():
        description = await asyncio.to_thread(client.describe_continuous_backups, TableName=table)
        return 'LatestRestorableDateTime' in description['ContinuousBackupsDescription']['PointInTimeRecoveryDescription'] or None
    await wait_for(restorable, time.time() + 60, period=0.05)


async def wait_for_status(cql, ks: str, host, status: str, table: str = 'dst'):
    async def has_status():
        rows = await cql.run_async(f"SELECT * FROM system.table_restores WHERE keyspace_name = '{ks}' AND table_name = '{table}'", host=host)
        return rows[0] if rows and rows[0].status == status else None
    return await wait_for(has_status, time.time() + 60)


# The id that the restore, which must not end yet, has in the task manager.
async def restore_task_id(cql, ks: str, host) -> str:
    return str((await wait_for_status(cql, ks, host, 'RESTORING')).table_id)


async def wait_until_paused(manager: ScyllaClusterManager, server, injection: str = PAUSE, from_mark: int | None = None) -> None:
    log = await manager.server_open_log(server.server_id)
    await log.wait_for(f'{injection}: waiting for message', from_mark=from_mark, timeout=60)


# Check that a restore continues after the node that received the statement, or
# the REST API request, crashes, and then after the group0 leader, which runs
# the restore, crashes too. Check also that all the nodes have the same state at
# the end, and that the new leader restores the index of the table too.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize('api', ['cql', 'rest'])
async def test_restore_survives_crashes(manager: ScyllaClusterManager, s3_storage: Storage, api: str) -> None:
    servers = await add_servers(manager, s3_storage, 3, [PAUSE])
    leader, coordinator, other = servers
    await ensure_group0_leader_on(manager, leader)
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with keyspace(manager, 3) as ks:
        await create_source(cql, ks)
        await cql.run_async(f'CREATE INDEX ON {ks}.src (v)')
        await write(cql, f'{ks}.src', ROWS)
        if api == 'cql':
            await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src', host=hosts[1])
        else:
            task_id = await manager.api.restore_to_point_in_time(coordinator.ip_addr, ks, 'dst', ks, 'src', 'latest')
            assert task_id == await restore_task_id(cql, ks, hosts[2])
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
            assert await cql.run_async(f'SELECT p, v FROM {ks}.dst WHERE v = 500', host=host) == [(50, 500)]
        # New writes also change the index, on all the nodes.
        await cql.run_async(f'UPDATE {ks}.dst SET v = 12345 WHERE p = 50')
        await cql.run_async(f'DELETE FROM {ks}.dst WHERE p = 51')

        async def index_changed() -> bool | None:
            found = [[await cql.run_async(f'SELECT p, v FROM {ks}.dst WHERE v = {v}', host=host) for v in (500, 12345, 510)] for host in hosts]
            return found == [[[], [(50, 12345)], []]] * len(hosts) or None
        await wait_for(index_changed, time.time() + 60)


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


# Waits until the restore, which is still running, shows that it waits because of
# this error.
async def wait_for_error(cql, ks: str, host, error: str) -> None:
    async def has_error():
        row = await wait_for_status(cql, ks, host, 'RESTORING')
        return row if re.fullmatch(rf'Waiting since \d{{4}}-\d\d-\d\dT\d\d:\d\d:\d\dZ, still trying: .*{error}.*', row.error or '') else None
    await wait_for(has_error, time.time() + 60)


# Check that an error that may be temporary doesn't fail the restore, that it is
# shown while it repeats but not after the restore continued, and that a node
# that is added later knows about the restore.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_retries(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    server, = await add_servers(manager, s3_storage, 1)
    await manager.api.enable_injection(server.ip_addr, 'pitr_restore_temporary_failure', one_shot=False)
    cql = manager.get_cql()
    async with keyspace(manager, 1) as ks:
        await start_restore(cql, ks)
        await wait_for_error(cql, ks, None, 'injected failure')
        pause = 'pitr_restore_pause_after_save'
        await manager.api.enable_injection(server.ip_addr, pause, one_shot=False)
        await manager.api.disable_injection(server.ip_addr, 'pitr_restore_temporary_failure')
        await wait_until_paused(manager, server, pause)
        assert (await wait_for_status(cql, ks, None, 'RESTORING')).error is None
        await manager.api.disable_injection(server.ip_addr, pause)
        row = await wait_for_status(cql, ks, None, 'DONE')
        assert row.error is None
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


# How many writes the restores of all the tables wrote, on all the nodes since
# they started. A write that was replayed again is counted again.
async def restored_writes(manager: ScyllaClusterManager, servers) -> int:
    metrics = await asyncio.gather(*(manager.metrics.query(s.ip_addr) for s in servers))
    return int(sum(m.get('scylla_pitr_restored_writes') or 0 for m in metrics))


# How many leaders ran the restore into this table, one after the other. If the
# leader changed more times than the test wanted, each new one replayed again
# what wasn't saved yet, so restored_writes() can't be known exactly.
async def count_leaders_of_restore(manager: ScyllaClusterManager, servers, table: str) -> int:
    logs = await asyncio.gather(*(manager.server_open_log(s.server_id) for s in servers))
    return sum([len(await log.grep(f'Restoring {table} from ')) for log in logs])


# Check that after a part of the commitlog was replayed, and flushed on all the
# nodes, it isn't replayed again if the leader changes, or if the leader or
# another node restarts. The new leader continues from there.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize('event', ['leader_change', 'leader_crash', 'other_crash'])
async def test_restore_continues_replay(manager: ScyllaClusterManager, s3_storage: Storage, event: str) -> None:
    pause = 'pitr_restore_pause_after_save'
    # Only one object of each shard is replayed before the progress is saved.
    servers = await add_servers(manager, s3_storage, 3, ['pitr_restore_save_often', 'pitr_replay_short_requests'])
    # While a tablet moves, each write is sent to both its old and its new place,
    # and both archive it, so there would be more writes to restore.
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with keyspace(manager, 3) as ks:
        await create_source(cql, ks)
        # Each part goes to another object of each shard.
        parts = 4
        for i in range(parts):
            await write(cql, f'{ks}.src', ROWS[i::parts])
            await asyncio.gather(*(manager.api.client.post('/storage_service/continuous_backup/sync', host=s.ip_addr) for s in servers))
        for server in servers:
            await manager.api.enable_injection(server.ip_addr, pause, one_shot=True)
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        leader, _ = await wait_for_any_log(manager, servers, f'{pause}: waiting for message')
        others = [server for server in servers if server != leader]
        for server in others:
            await manager.api.disable_injection(server.ip_addr, pause)
        # Otherwise we don't test anything.
        assert 0 < await restored_writes(manager, servers) < len(ROWS) * 3
        forgotten = 0
        if event == 'leader_change':
            await ensure_group0_leader_on(manager, others[0])
        else:
            crashed = leader if event == 'leader_crash' else others[0]
            # The metrics of this node start again from zero.
            forgotten = await restored_writes(manager, [crashed])
            # If a new leader doesn't wait, it may continue while the node is
            # down, and then it must replay everything again.
            for server in servers:
                if server != crashed:
                    await manager.api.enable_injection(server.ip_addr, PAUSE, one_shot=False)
            await manager.server_stop(crashed.server_id, convict=True)
            await manager.server_start(crashed.server_id)
            await manager.get_ready_cql(servers)
            for server in servers:
                await manager.api.disable_injection(server.ip_addr, PAUSE)
            if event == 'other_crash':
                await manager.api.message_injection(leader.ip_addr, pause)
        cql, hosts = await manager.get_ready_cql(servers)
        for host in hosts:
            await wait_for_status(cql, ks, host, 'DONE')
            assert await contents(cql, f'{ks}.dst', host, ConsistencyLevel.ONE) == ROWS
        if await count_leaders_of_restore(manager, servers, f'{ks}.dst') == (1 if event == 'other_crash' else 2):
            assert await restored_writes(manager, servers) == len(ROWS) * 3 - forgotten


# Check that the replay doesn't wait for the flush that saves its progress, and
# that nothing is lost or replayed twice because of this: also not if a node, or
# the leader, crashes after the progress was saved, when some of what was written
# is flushed and some isn't.
# There is one copy of the data, so no repair hides what was lost.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize('event', ['nothing', 'leader_crash', 'other_crash'])
async def test_restore_continues_during_flush(manager: ScyllaClusterManager, s3_storage: Storage, event: str) -> None:
    pause = 'pitr_flush_pause'
    # The progress is saved after one object of each of the 6 parts of the archive:
    # there is one for each shard.
    servers = await add_servers(manager, s3_storage, 3, ['pitr_restore_save_often', 'pitr_replay_short_requests'])
    await manager.disable_tablet_balancing()
    await ensure_group0_leader_on(manager, servers[0])
    cql = manager.get_cql()
    # The node with the data.
    replica = servers[0 if event == 'leader_crash' else 2]
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['{replica.rack}']}} "
                                 "AND tablets = {'initial': 4}") as ks:
        await create_source(cql, ks)
        objects = 30
        for i in range(objects):
            await write(cql, f'{ks}.src', ROWS[i::objects])
            await manager.api.client.post('/storage_service/continuous_backup/sync', host=replica.ip_addr)
        await manager.api.enable_injection(servers[1].ip_addr, pause, one_shot=True)
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        await wait_until_paused(manager, servers[1], pause)

        async def more_was_replayed():
            return await restored_writes(manager, servers) > len(ROWS) * 6 / objects or None
        await wait_for(more_was_replayed, time.time() + 60)
        assert await restored_writes(manager, servers) < len(ROWS)
        if event != 'nothing':
            pause_after_save = 'pitr_restore_pause_after_save'
            await manager.api.enable_injection(servers[0].ip_addr, pause_after_save, one_shot=True)
            await manager.api.disable_injection(servers[1].ip_addr, pause)
            await wait_until_paused(manager, servers[0], pause_after_save)
            # The others may not notice that it was down, only that it restarted.
            await manager.server_stop(replica.server_id, convict=False)
            await manager.server_start(replica.server_id)
            if event == 'other_crash':
                await manager.api.message_injection(servers[0].ip_addr, pause_after_save)
        else:
            await manager.api.disable_injection(servers[1].ip_addr, pause)
        cql, hosts = await manager.get_ready_cql(servers)
        for host in hosts:
            await wait_for_status(cql, ks, host, 'DONE')
            assert await contents(cql, f'{ks}.dst', host) == ROWS
        if event == 'nothing' and await count_leaders_of_restore(manager, servers, f'{ks}.dst') == 1:
            assert await restored_writes(manager, servers) == len(ROWS)


# Check that if a node restarts, and loses restored writes, or if the leader
# changes, the requests that are still running on other nodes are stopped. They
# can take minutes.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize('event', ['restart', 'leader_change'])
async def test_restore_stops_requests(manager: ScyllaClusterManager, s3_storage: Storage, event: str) -> None:
    servers = await add_servers(manager, s3_storage, 3, [PAUSE_REPLAY])
    await ensure_group0_leader_on(manager, servers[0])
    cql = manager.get_cql()
    async with keyspace(manager, 3) as ks:
        await start_restore(cql, ks)
        for server in servers:
            await wait_until_paused(manager, server, PAUSE_REPLAY)
        log = await manager.server_open_log(servers[1].server_id)
        mark = await log.mark()
        if event == 'restart':
            await manager.server_stop(servers[2].server_id, convict=False)
            await manager.server_start(servers[2].server_id)
        else:
            await ensure_group0_leader_on(manager, servers[2])
        await log.wait_for('Stopping [1-9][0-9]* requests to restore table', from_mark=mark, timeout=60)
        cql, hosts = await manager.get_ready_cql(servers)
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await wait_for_status(cql, ks, hosts[0], 'DONE')
        assert await contents(cql, f'{ks}.dst') == ROWS


# Check that if the restore waits for other nodes in one of its last steps, it
# shows this: if a node is down, which one. This isn't a failure, so nothing
# appears in the log, and the restore continues without doing anything again.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize('step', ['repair', 'build'])
async def test_restore_shows_stuck_step(manager: ScyllaClusterManager, s3_storage: Storage, step: str) -> None:
    pause = {'repair': PAUSE_REPAIR, 'build': PAUSE_BUILD_VIEW}[step]
    # If all the nodes are up, it is shown only after 10 times longer.
    servers = await add_servers(manager, s3_storage, 3, [pause, {'name': 'pitr_restore_stuck_after_ms', 'value': '200'}])
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with keyspace(manager, 3) as ks:
        await create_source(cql, ks)
        await write(cql, f'{ks}.src', ROWS)
        if step == 'build':
            await cql.run_async(f'CREATE INDEX ON {ks}.src (v)')
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        if step == 'repair':
            await wait_for_error(cql, ks, hosts[0], 'to repair the restored table. All the nodes are up')
        else:
            await wait_for_any_log(manager, servers, BUILDING_INDEXES)
            down = servers[2]
            await manager.server_stop(down.server_id, convict=True)
            await wait_for_error(cql, ks, hosts[0], 'to build the indexes and the materialized views. It may be waiting for the nodes that are down: '
                                 + await manager.get_host_id(down.server_id))
            await manager.server_start(down.server_id)
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, pause)
        cql, hosts = await manager.get_ready_cql(servers)
        row = await wait_for_status(cql, ks, hosts[0], 'DONE')
        assert row.error is None and row.warnings is None
        assert await contents(cql, f'{ks}.dst') == ROWS
        assert await restored_writes(manager, servers if step == 'repair' else servers[:2]) <= len(ROWS) * 3


# Check what happens if a part of the backup is encrypted, and some of the nodes
# don't have the right key: the others restore it, and if there are no others,
# the restore waits, says why, and continues when a node has the key. But not
# forever: after some time it continues without this part, and has a warning.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_key_problem(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 2)
    problem, patience = 'pitr_replay_key_problem', 'pitr_restore_patience_ms'

    async def enable_problem(server, writer='all'):
        # Otherwise, if it is already enabled, this doesn't change the writer.
        await manager.api.disable_injection(server.ip_addr, problem)
        await manager.api.enable_injection(server.ip_addr, problem, one_shot=False, parameters={'writer': writer})
    await ensure_group0_leader_on(manager, servers[0])
    cql = manager.get_cql()
    async with keyspace(manager, 2) as ks:
        await enable_problem(servers[1])
        await start_restore(cql, ks)
        row = await wait_for_status(cql, ks, None, 'DONE')
        assert row.warnings is None
        assert await contents(cql, f'{ks}.dst') == ROWS
        await cql.run_async(f'DROP TABLE {ks}.dst')

        # The problem is shown also while the restore makes progress with what
        # other nodes wrote.
        pause = 'pitr_restore_pause_after_save'
        await manager.api.enable_injection(servers[0].ip_addr, pause, one_shot=True)
        for server in servers:
            await enable_problem(server, await manager.get_host_id(servers[1].server_id))
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        await wait_until_paused(manager, servers[0], pause)
        await wait_for_error(cql, ks, None, 'injected problem with a key')
        await manager.api.message_injection(servers[0].ip_addr, pause)

        # It doesn't give up while a node that may have the key is down.
        log = await manager.server_open_log(servers[0].server_id)
        await manager.server_stop(servers[1].server_id, convict=True)
        await manager.api.enable_injection(servers[0].ip_addr, patience, one_shot=False, parameters={'value': '0'})
        mark = await log.mark()
        for _ in range(2):
            _, _ = await log.wait_for('Failed to restore .*will try again: ', from_mark=mark, timeout=60)
            mark = await log.mark()
        await manager.api.disable_injection(servers[0].ip_addr, patience)
        # The node that started again has the key.
        await manager.server_start(servers[1].server_id)
        await manager.get_ready_cql(servers)
        row = await wait_for_status(cql, ks, None, 'DONE')
        assert row.warnings is None
        assert await contents(cql, f'{ks}.dst') == ROWS
        await cql.run_async(f'DROP TABLE {ks}.dst')

        for server in servers:
            await enable_problem(server)
        await manager.api.enable_injection(servers[0].ip_addr, patience, one_shot=False, parameters={'value': '0'})
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        row = await wait_for_status(cql, ks, None, 'DONE')
        assert 'injected problem with a key' in row.warnings
        assert await contents(cql, f'{ks}.dst') == []


# Check that tablets can move while data is being restored. Each step of a move
# waits until nothing on any node uses the older topology, so the restore must not
# keep using it for long.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_moves_during_replay(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 2, [PAUSE_REPLAY])
    leader = servers[0]
    await ensure_group0_leader_on(manager, leader)
    cql = manager.get_cql()
    async with keyspace(manager, 1) as ks:
        await start_restore(cql, ks)
        # All the writes are on one node, so there may be only one request.
        await wait_for_any_log(manager, servers, f'{PAUSE_REPLAY}: waiting for message')
        await manager.disable_tablet_balancing()
        host, shard = await get_tablet_replica(manager, leader, ks, 'src', 0)
        await manager.api.move_tablet(leader.ip_addr, ks, 'src', host, shard, host, 1 - shard, 0, timeout=30)
        await wait_for_status(cql, ks, None, 'RESTORING')
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await wait_for_status(cql, ks, None, 'DONE')
        assert await contents(cql, f'{ks}.dst') == ROWS


# Check that nothing is missing from the new table if a node that isn't the leader
# crashes in the middle of the restore, and loses restored writes that only it
# had, and is up again before the end.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_replica_restarts(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    # With one replica, the nodes must be in one rack for each of them to have
    # some of the tablets.
    servers = await add_servers(manager, s3_storage, 3, [PAUSE_REPLAY], property_file={'dc': 'dc1', 'rack': 'rack1'})
    # The test depends on where the tablets are.
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    async with keyspace(manager, 1) as ks:
        await start_restore(cql, ks)
        # All the nodes sent all their writes: there are few of them.
        for server in servers:
            await wait_until_paused(manager, server, PAUSE_REPLAY)
        leader = await get_coordinator_host(manager)
        replica = next(server for server in servers if server != leader)
        tablets = await get_all_tablet_replicas(manager, leader, ks, 'dst')
        assert await manager.get_host_id(replica.server_id) in {tablet.replicas[0][0] for tablet in tablets}
        await manager.server_stop(replica.server_id, convict=True)
        await manager.server_start(replica.server_id)
        cql, hosts = await manager.get_ready_cql(servers)
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await wait_for_status(cql, ks, hosts[0], 'DONE')
        # If the leader changed, the new one may begin from the start anyway.
        await wait_for_any_log(manager, servers, 'while table .* was being restored, replaying the archived commitlog again|Stopped restoring')
        assert await contents(cql, f'{ks}.dst') == ROWS


# A restore can end without a node that was down the whole time, because it has
# none of the restored data. Check that the leader notices if the node was up for
# a short time in the middle, although it is down again when the leader checks:
# tablets may have moved to it, so everything must be restored again.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_replica_briefly_up(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, [PAUSE_REPLAY])
    # If a node goes down while a tablet moves, nothing can be done with tablets,
    # including the repair of the restored table, until this node is up again.
    # See SCYLLADB-4773.
    await manager.disable_tablet_balancing()
    leader, other, down = servers
    await ensure_group0_leader_on(manager, leader)
    cql = manager.get_cql()
    log = await manager.server_open_log(leader.server_id)
    async with keyspace(manager, 3) as ks:
        await create_source(cql, ks)
        await write(cql, f'{ks}.src', ROWS)
        until = time.time_ns() // 1000
        # A write may reach the node up to 5 seconds late, so the restore needs
        # what the node uploaded at least 5 seconds after this time.
        await asyncio.sleep(5.1)
        await manager.api.client.post('/storage_service/continuous_backup/sync', host=down.ip_addr)
        await manager.server_stop(down.server_id, convict=True)
        cql, _ = await manager.get_ready_cql([leader, other])
        with disable_schema_agreement_wait(cql):
            await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src USING TIMESTAMP {until}')
        # The leader doesn't check the nodes while all the requests are paused.
        for server in [leader, other]:
            await wait_until_paused(manager, server, PAUSE_REPLAY)
        await manager.server_start(down.server_id)
        await manager.server_sees_other_server(leader.ip_addr, down.ip_addr)
        await manager.server_stop(down.server_id, convict=True)
        cql, hosts = await manager.get_ready_cql([leader, other])
        for server in [leader, other]:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await wait_for_status(cql, ks, hosts[0], 'DONE')
        assert await log.grep('while table .* was being restored, replaying the archived commitlog again')
        assert await log.grep('Repairing the restored table .* without the nodes that are down')
        for host in hosts:
            assert await contents(cql, f'{ks}.dst', host, ConsistencyLevel.ONE) == ROWS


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
# the replicas, although nothing repaired the source table. Check also that each
# node's writes are written only to the replica in its rack, and the others get
# what they lack only from the repair at the end.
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
        writes = [await manager.api.client.get_json(f'/column_family/metrics/write/{ks}:dst', host=server.ip_addr) for server in servers]
        assert writes == [200, 200, 100]


async def pause_replays(manager: ScyllaClusterManager, cql, servers, keyspaces: list[str], host) -> None:
    """Starts to restore a table in each of the keyspaces, and waits until all
    the nodes wrote something to each of the new tables"""
    marks = [await (await manager.server_open_log(server.server_id)).mark() for server in servers]
    for ks in keyspaces:
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src', host=host)
    for server, mark in zip(servers, marks):
        log = await manager.server_open_log(server.server_id)

        async def all_paused():
            return len(await log.grep(f'{PAUSE_REPLAY}: waiting for message', from_mark=mark)) >= len(keyspaces) or None
        await wait_for(all_paused, time.time() + 60)


# Check that if a node goes down in the middle of a restore, and doesn't come
# back, the restore ends without it, and has all the data in the other replicas,
# also what was already written only to the node that went down. When this node
# is back, a repair gives it the data. But the restore must wait for the node if
# without it there is no quorum, or if the table's tombstone_gc doesn't wait for
# a repair.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_without_replica(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, [PAUSE_REPLAY], property_file={'dc': 'dc1', 'rack': 'r1'}, config={
        'rf_rack_valid_keyspaces': False, 'enforce_rack_list': False})
    # If a node goes down while a tablet moves, nothing can be done with tablets,
    # including the repair of the restored table, until this node is up again.
    # See SCYLLADB-4773.
    await manager.disable_tablet_balancing()
    leader, other, down = servers
    await ensure_group0_leader_on(manager, leader)
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with keyspace(manager, 3) as ks, keyspace(manager, 3) as timeout_ks, keyspace(manager, 2) as rf2_ks:
        for k in [ks, timeout_ks, rf2_ks]:
            await create_source(cql, k)
            await write(cql, f'{k}.src', ROWS)
        await cql.run_async(f"ALTER TABLE {timeout_ks}.src WITH tombstone_gc = {{'mode': 'timeout'}}")
        await pause_replays(manager, cql, servers, [ks, timeout_ks, rf2_ks], hosts[0])
        await manager.server_stop(down.server_id, convict=True)
        cql, hosts = await manager.get_ready_cql([leader, other])
        for server in [leader, other]:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await wait_for_status(cql, ks, hosts[0], 'DONE')
        for host in hosts:
            assert await contents(cql, f'{ks}.dst', host, ConsistencyLevel.ONE) == ROWS
        await wait_for_error(cql, timeout_ks, hosts[0], 'are down, and tombstone_gc')
        await wait_for_error(cql, rf2_ks, hosts[0], 'only 1 of the 2 replicas')

        await manager.server_start(down.server_id)
        cql, hosts = await manager.get_ready_cql(servers)
        await manager.api.disable_injection(down.ip_addr, PAUSE_REPLAY)
        await wait_for_status(cql, timeout_ks, hosts[2], 'DONE')
        assert await contents(cql, f'{timeout_ks}.dst', hosts[2], ConsistencyLevel.ONE) == ROWS
        await wait_for_status(cql, rf2_ks, hosts[2], 'DONE')
        assert await contents(cql, f'{rf2_ks}.dst') == ROWS
        await manager.api.tablet_repair(leader.ip_addr, ks, 'dst', 'all')
        assert await contents(cql, f'{ks}.dst', hosts[2], ConsistencyLevel.ONE) == ROWS


# Check that if a node is down, and the leader changes to a node that started only
# after the restore began, the new leader doesn't continue from where the previous
# one was: it can't know if the node that is down was up for a short time since
# then, and has the only copy of some data.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_new_leader_and_node_is_down(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, [PAUSE_REPLAY], property_file={'dc': 'dc1', 'rack': 'r1'}, config={
        'rf_rack_valid_keyspaces': False, 'enforce_rack_list': False})
    # See SCYLLADB-4773.
    await manager.disable_tablet_balancing()
    leader, other, down = servers
    await ensure_group0_leader_on(manager, leader)
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with keyspace(manager, 3) as ks:
        await create_source(cql, ks)
        await write(cql, f'{ks}.src', ROWS)
        await pause_replays(manager, cql, servers, [ks], hosts[0])
        await manager.server_stop(down.server_id, convict=True)
        pause = 'pitr_restore_pause_after_save'
        await manager.api.enable_injection(leader.ip_addr, pause, one_shot=True)
        for server in [leader, other]:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await wait_until_paused(manager, leader, pause)
        await manager.server_restart(other.server_id)
        await manager.api.disable_injection(other.ip_addr, PAUSE_REPLAY)
        await manager.get_ready_cql([leader, other])
        await ensure_group0_leader_on(manager, other)
        log = await manager.server_open_log(other.server_id)
        await log.wait_for('from the beginning and not from where the previous leader was', timeout=60)
        cql, hosts = await manager.get_ready_cql([leader, other])
        await wait_for_status(cql, ks, hosts[0], 'DONE')
        for host in hosts:
            assert await contents(cql, f'{ks}.dst', host, ConsistencyLevel.ONE) == ROWS


# Check that a table with an index isn't restored into a keyspace that can't have
# views, because its replication factor isn't the number of racks, unless the
# user asks to restore it without the index.
async def test_restore_index_to_keyspace_without_views(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    await add_servers(manager, s3_storage, 2, property_file={'dc': 'dc1', 'rack': 'r1'}, config={
        'rf_rack_valid_keyspaces': False, 'enforce_rack_list': False})
    cql = manager.get_cql()
    async with keyspace(manager, 1) as ks1, keyspace(manager, 2) as ks2:
        await create_source(cql, ks1)
        await write(cql, f'{ks1}.src', ROWS)
        await cql.run_async(f'CREATE INDEX idx ON {ks1}.src (v)')
        with pytest.raises(InvalidRequest, match=f"WITH views = null AND indexes = null .*indexes are not supported on the keyspace '{ks2}'"):
            await cql.run_async(f'RESTORE TABLE {ks2}.dst FROM TABLE {ks1}.src')
        await cql.run_async(f'RESTORE TABLE {ks2}.dst FROM TABLE {ks1}.src WITH views = null AND indexes = null')
        await wait_for_status(cql, ks2, None, 'DONE')
        assert await contents(cql, f'{ks2}.dst') == ROWS


# Check that if the leader changes while the new table is being repaired, the new
# leader waits for the same repair, without writing anything again, and that
# aborting this repair doesn't end the restore without it.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_interrupted_repair(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    # With two nodes only one is a voter, so the leader can't change.
    servers = await add_servers(manager, s3_storage, 3, [PAUSE_REPAIR])
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    async def wait_for_repair(marks: list[int]) -> str:
        _, match = await wait_for_any_log(manager, servers, r'Issued tablet repair by API request .*tablet_task_id=(\S+)', marks)
        return match.group(1)

    async with keyspace(manager, 3) as ks:
        await create_source(cql, ks)
        await write(cql, f'{ks}.src', ROWS)
        marks = await mark_logs(manager, servers)
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        task_id = await wait_for_repair(marks)
        # Abort it when it already runs. What runs is not interrupted, only the
        # request is deleted, so the next request waits until we let it finish.
        await wait_for_any_log(manager, servers, 'Initiating tablet repair', marks)
        marks = await mark_logs(manager, servers)
        await TaskManagerClient(manager.api).abort_task(servers[0].ip_addr, task_id)
        task_id = await wait_for_repair(marks)
        marks = await mark_logs(manager, servers)
        await move_group0_leader(manager, servers)
        await wait_for_any_log(manager, servers, f'Waiting for the repair of the restored table .* that was already requested: {task_id}', marks)
        await wait_for_status(cql, ks, hosts[0], 'RESTORING')
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPAIR)
        for host in hosts:
            await wait_for_status(cql, ks, host, 'DONE')
            assert await contents(cql, f'{ks}.dst', host, ConsistencyLevel.ONE) == ROWS
        assert await restored_writes(manager, servers) == len(ROWS) * 3
        logs = [await manager.server_open_log(server.server_id) for server in servers]
        assert sum([len(await log.grep('Issued tablet repair by API request')) for log in logs]) == 2


# Check that the restored data isn't written to the commitlog: if the new table
# has continuous backup too, because of its keyspace, this data isn't uploaded.
# But it must be on disk when the restore ends, so it isn't lost if all the nodes
# crash then. What users write later is in the commitlog, and is uploaded.
async def test_restored_data_not_in_commitlog(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 2)
    cql = manager.get_cql()

    async def uploaded_objects() -> set[str]:
        for server in servers:
            await manager.api.client.post('/storage_service/continuous_backup/sync', host=server.ip_addr)
        return set(list_objects(s3_storage, 'commitlog/'))

    async with keyspace(manager, 2) as ks:
        await cql.run_async(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = true')
        await cql.run_async(f'CREATE TABLE {ks}.src (p int PRIMARY KEY, v int)')
        await write(cql, f'{ks}.src', ROWS, ConsistencyLevel.ALL)
        before = await uploaded_objects()
        assert before
        await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {ks}.src')
        await wait_for_status(cql, ks, None, 'DONE')
        assert await uploaded_objects() == before
        await write(cql, f'{ks}.dst', [(1000, 1)], ConsistencyLevel.ALL)
        writers = {key.split('/')[1] for key in await uploaded_objects() - before}
        assert len(writers) == 2

        await asyncio.gather(*(manager.server_stop(server.server_id, convict=False) for server in servers))
        await asyncio.gather(*(manager.server_start(server.server_id) for server in servers))
        cql, hosts = await manager.get_ready_cql(servers)
        for host in hosts:
            assert await contents(cql, f'{ks}.dst', host, ConsistencyLevel.ONE) == ROWS + [(1000, 1)]


# Check that automatic repair doesn't repair a table while it is being restored,
# but does it later.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_no_auto_repair_during_restore(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    # An idle cluster looks for tablets to repair only when it refreshes the load
    # statistics. A repair time from the cache would be too old for the threshold
    # below, so the same tablets would be repaired again and again.
    servers = await add_servers(manager, s3_storage, 2, [PAUSE_REPLAY], config={
        'tablet_load_stats_refresh_interval_in_seconds': 1,
        'repair_hints_batchlog_flush_cache_time_in_ms': 0})
    await ensure_group0_leader_on(manager, servers[0])
    cql = manager.get_cql()
    log = await manager.server_open_log(servers[0].server_id)
    async with keyspace(manager, 2) as ks:
        await start_restore(cql, ks)
        table_id = await restore_task_id(cql, ks, None)
        source_id = (await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = 'src'"))[0].id
        for server in servers:
            await wait_until_paused(manager, server, PAUSE_REPLAY)
        await cql.run_async(f'ALTER KEYSPACE {ks} WITH auto_repair_enabled = true AND auto_repair_threshold_in_seconds = 1')

        def scheduled(id: str) -> str:
            return f'Scheduling tablet repair tablet={id}.* request_type=auto_repair'
        # The scheduler considers all the tables together. When it repairs the
        # source for the second time, it already had a chance to repair the
        # other table.
        mark, _ = await log.wait_for(scheduled(source_id), timeout=60)
        await log.wait_for(scheduled(source_id), from_mark=mark, timeout=60)
        assert not await log.grep(scheduled(table_id))
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await wait_for_status(cql, ks, None, 'DONE')
        await log.wait_for(scheduled(table_id), timeout=60)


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
            await log.wait_for(f'Failed to restore {ks}.dst .*will try again: .*did not upload its last writes', timeout=60)
            await wait_for_status(cql, ks, None, 'RESTORING')
        s3_storage.get_resource().Object(s3_storage.bucket_name, first_key).put(Body=content)
        await manager.server_start(down.server_id)
        cql, _ = await manager.get_ready_cql(servers)
        await wait_for_status(cql, ks, None, 'DONE')
        assert await contents(cql, f'{ks}.dst') == ROWS + more_rows + last_rows


# Check that the last writes of a node that was down when the restore began, and
# uploaded them only when it came back, aren't lost if the leader or another node
# crashes after they were written to the new table but not yet flushed.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize('event', ['leader_crash', 'other_crash'])
async def test_restore_late_writes_and_crash(manager: ScyllaClusterManager, s3_storage: Storage, event: str) -> None:
    # With commitlog_sync = batch, a node that is killed doesn't lose writes to
    # the source table. What is written to the new table isn't in the commitlog.
    servers = await add_servers(manager, s3_storage, 3, config={'commitlog_sync': 'batch'}, property_file=[
        {'dc': 'dc1', 'rack': 'r1'}, {'dc': 'dc1', 'rack': 'r2'}, {'dc': 'dc1', 'rack': 'r2'}])
    # The test depends on where the tablets are.
    await manager.disable_tablet_balancing()
    late, leader, other = servers
    cql = manager.get_cql()
    # Upload only when the test asks for it.
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')

    def keyspace_in_rack(rack: str):
        return new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['{rack}']}} AND tablets = {{'initial': 4}}")

    async with keyspace_in_rack('r1') as source_ks, keyspace_in_rack('r2') as ks:
        await create_source(cql, source_ks)
        await write(cql, f'{source_ks}.src', ROWS)
        await manager.api.client.post('/storage_service/continuous_backup/sync', host=late.ip_addr)
        # Only this node has these writes, and it doesn't upload them.
        last_rows = [(p, 1) for p in range(1000, 1100)]
        await write(cql, f'{source_ks}.src', last_rows)
        await ensure_group0_leader_on(manager, leader)
        await manager.server_stop(late.server_id, convict=True)
        cql, _ = await manager.get_ready_cql([leader, other])
        # The driver may wait long for the node that is down.
        with disable_schema_agreement_wait(cql):
            await cql.run_async(f'RESTORE TABLE {ks}.dst FROM TABLE {source_ks}.src')
        # Now what was uploaded before was restored and flushed.
        log = await manager.server_open_log(leader.server_id)
        await log.wait_for(f'Failed to restore {ks}.dst .*will try again: .*did not upload its last writes', timeout=60)

        # The node uploads its late writes, and the replay pauses after it wrote
        # some of them.
        logs = [await manager.server_open_log(server.server_id) for server in servers]
        marks = [await log.mark() for log in logs]
        for server in [leader, other]:
            await manager.api.enable_injection(server.ip_addr, PAUSE_REPLAY, one_shot=False)
        await manager.server_update_config(late.server_id, 'error_injections_at_startup', [PAUSE_REPLAY])
        await manager.server_start(late.server_id)

        async def any_paused():
            paused = [await log.grep(f'{PAUSE_REPLAY}: waiting for message', from_mark=mark) for log, mark in zip(logs, marks)]
            return any(paused) or None
        await wait_for(any_paused, time.time() + 60)

        # The new leader must wait for the node that crashed, because if it's down
        # everything is replayed again anyway.
        for server in [late, other]:
            await manager.api.enable_injection(server.ip_addr, PAUSE, one_shot=False)
        crashed = leader if event == 'leader_crash' else other
        await manager.server_stop(crashed.server_id, convict=True)
        await manager.server_start(crashed.server_id)
        cql, _ = await manager.get_ready_cql(servers)
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, PAUSE)
            await manager.api.disable_injection(server.ip_addr, PAUSE_REPLAY)
        await wait_for_status(cql, ks, None, 'DONE')
        assert await contents(cql, f'{ks}.dst') == ROWS + last_rows


# Check that a restore waits for a node that is down if without it there is no
# quorum of replicas of the new table, and ends after this node is removed, because then other nodes
# get these replicas. The last writes of the removed node were not uploaded, but
# they are also restored, because the other replicas have them.
async def test_restore_after_node_is_removed(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, property_file={'dc': 'dc1', 'rack': 'r1'}, config={
        'rf_rack_valid_keyspaces': False, 'enforce_rack_list': False})
    cql = manager.get_cql()
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
    async with keyspace(manager, 2) as ks:
        await create_source(cql, ks)
        leader, other, down = servers
        # It uploaded everything until now, which is nothing.
        await manager.api.client.post('/storage_service/continuous_backup/sync', host=down.ip_addr)
        await write(cql, f'{ks}.src', ROWS)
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
        row = await wait_for_status(cql, ks, None, 'DONE')
        assert await contents(cql, f'{ks}.dst') == ROWS
        assert f'Node {down_id}, which was removed from the cluster or excluded, ' in row.warnings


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


# Check that the last writes of tables that were dropped are uploaded after a
# restart, although until then no table of the node was known to need this: one
# table was dropped after some of its writes were uploaded, and the other was
# created and dropped since the last upload.
async def test_restore_dropped_tables_after_restart(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    server, = await add_servers(manager, s3_storage, 1)
    cql = manager.get_cql()
    # Only the calls to sync() and the restores upload.
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')

    async def sync() -> None:
        await manager.api.client.post('/storage_service/continuous_backup/sync', host=server.ip_addr)
    async with keyspace(manager, 1) as ks:
        async def create_and_write(table: str, rows) -> None:
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY, v int) WITH continuous_backup_enabled = true')
            await write(cql, f'{ks}.{table}', rows)
        await create_and_write('t1', ROWS[:50])
        await sync()
        await write(cql, f'{ks}.t1', ROWS[50:])
        await cql.run_async(f'DROP TABLE {ks}.t1')
        await create_and_write('t2', ROWS)
        await cql.run_async(f'DROP TABLE {ks}.t2')
        await manager.server_stop_gracefully(server.server_id)
        await manager.server_start(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        # Not by the restore: it asks for the writes of its source even if
        # nothing else would upload them.
        await sync()
        for table in ['t1', 't2']:
            await cql.run_async(f'RESTORE TABLE {ks}.{table} FROM TABLE {ks}.{table}')
            await wait_for_status(cql, ks, None, 'DONE', table)
            assert await contents(cql, f'{ks}.{table}') == ROWS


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


# Check that a restore of an Alternator table, whose indexes are created and
# built after its data is restored, continues if the leader crashes while they
# are being built, without restoring the data again. The table can't be used
# until its indexes are built on all the nodes, including the crashed one.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_restore_alternator_table_with_index(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, config=alternator_config)
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    dynamodb = get_alternator(servers[0].ip_addr)
    client = dynamodb.meta.client
    source = await asyncio.to_thread(dynamodb.create_table, TableName='src', BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}, {'AttributeName': 'x', 'AttributeType': 'S'}],
        GlobalSecondaryIndexes=[{'IndexName': 'gsi', 'KeySchema': [{'AttributeName': 'x', 'KeyType': 'HASH'}], 'Projection': {'ProjectionType': 'ALL'}}])
    await enable_alternator_backup(client, 'src')
    items = [{'p': str(p), 'x': str(p % 10)} for p in range(100)]

    def put_items():
        with source.batch_writer() as batch:
            for item in items:
                batch.put_item(item)
    await asyncio.to_thread(put_items)
    for server in servers:
        await manager.api.enable_injection(server.ip_addr, PAUSE_BUILD_VIEW, one_shot=False)
    await asyncio.to_thread(client.restore_table_to_point_in_time, SourceTableName='src', TargetTableName='dst', UseLatestRestorableTime=True)
    await wait_for_any_log(manager, servers, BUILDING_INDEXES)
    # From now on, nobody should restore the data again.
    marks = await mark_logs(manager, servers)
    leader = await get_coordinator_host(manager)
    others = [server for server in servers if server != leader]
    await manager.server_stop(leader.server_id, convict=True)
    await wait_for_any_log(manager, others, 'Continuing to build', [mark for server, mark in zip(servers, marks) if server != leader])
    dynamodb = get_alternator(others[0].ip_addr)
    for server in others:
        await manager.api.disable_injection(server.ip_addr, PAUSE_BUILD_VIEW)
    table = dynamodb.Table('dst')
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        await asyncio.to_thread(table.scan)
    await manager.server_start(leader.server_id)
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    for host in hosts:
        await wait_for_status(cql, 'alternator_dst', host, 'DONE')
    for server, mark in zip(servers, marks):
        log = await manager.server_open_log(server.server_id)
        assert not await log.grep('Restoring table .* from the commitlogs', from_mark=mark)
    for server in servers:
        table = get_alternator(server.ip_addr).Table('dst')
        for index in [{}, {'IndexName': 'gsi', 'ConsistentRead': False}]:
            assert sorted(await asyncio.to_thread(full_scan, table, **index), key=lambda item: int(item['p'])) == items
    # New writes also change the index, on all the nodes.
    items[3]['x'] = 'changed'
    await asyncio.to_thread(table.put_item, Item=items[3])
    await asyncio.to_thread(table.delete_item, Key={'p': items.pop()['p']})
    items.append({'p': '1000', 'x': 'new'})
    await asyncio.to_thread(table.put_item, Item=items[-1])

    async def index_changed() -> bool | None:
        found = [await asyncio.to_thread(full_scan, get_alternator(server.ip_addr).Table('dst'), IndexName='gsi', ConsistentRead=False) for server in servers]
        return all(sorted(f, key=lambda item: int(item['p'])) == items for f in found) or None
    await wait_for(index_changed, time.time() + 60)


# Check that the new table of an Alternator restore has the replication of the
# source table, and not the default one, if ALTER KEYSPACE changed it.
async def test_restored_alternator_replication(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, 3, config=alternator_config)
    cql = manager.get_cql()
    dynamodb = get_alternator(servers[0].ip_addr)
    client = dynamodb.meta.client
    source = await asyncio.to_thread(dynamodb.create_table, TableName='src', BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}], AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])

    async def replicas(table: str) -> set[str]:
        tablets = await get_all_tablet_replicas(manager, servers[0], f'alternator_{table}', table)
        return {host for tablet in tablets for host, _ in tablet.replicas}
    assert len(await replicas('src')) == 3
    await cql.run_async("ALTER KEYSPACE alternator_src WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2']}")
    assert len(await replicas('src')) == 2

    await enable_alternator_backup(client, 'src')
    await asyncio.to_thread(source.put_item, Item={'p': 'hello'})
    await asyncio.to_thread(client.restore_table_to_point_in_time, SourceTableName='src', TargetTableName='dst', UseLatestRestorableTime=True)
    await wait_for_status(cql, 'alternator_dst', None, 'DONE')
    assert await replicas('dst') == await replicas('src')
    assert await asyncio.to_thread(full_scan, dynamodb.Table('dst')) == [{'p': 'hello'}]
