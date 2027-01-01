#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for the backups that a point-in-time restore starts from, the "bases":
# cluster backups of tables with continuous backup. They check what the manifest
# of such a backup says about the commitlog, how much of the data is stored,
# that Scylla takes these backups on its own, and that restores use them.

import asyncio
import json
import shutil
import time
from pathlib import Path

import pytest
from cassandra.cluster import ConsistencyLevel
from cassandra.protocol import InvalidRequest
from cassandra.query import SimpleStatement

from test.alternator.util import full_scan
from test.cluster.test_alternator import alternator_config, get_alternator
from test.cluster.test_pitr_archive import backup_objects, read_node_object
from test.cluster.util import disable_schema_agreement_wait, ensure_group0_leader_on, get_coordinator_host, mark_logs, move_group0_leader, new_test_keyspace, wait_for_any_log
from test.pylib.object_storage import Storage
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_count
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts, wait_for_first_completed

PREFIX = 'cluster1'


async def add_servers(manager: ScyllaClusterManager, storage: Storage, racks: list[str], config: dict | None = None):
    """Adds a node in each of these racks, and sets continuous_backup_location"""
    config = {'object_storage_endpoints': storage.create_endpoint_conf(), 'hinted_handoff_enabled': False} | (config or {})
    servers = await manager.servers_add(len(racks), config=config, property_file=[{'dc': 'dc1', 'rack': rack} for rack in racks])
    location = {'endpoint': storage.address, 'bucket': storage.bucket_name, 'prefix': PREFIX}
    await manager.get_cql().run_async(f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location)}'")
    return servers


async def write(cql, table: str, rows: dict[int, int]) -> None:
    statement = cql.prepare(f'INSERT INTO {table} (p, v) VALUES (?, ?)')
    statement.consistency_level = ConsistencyLevel.QUORUM
    await asyncio.gather(*[cql.run_async(statement, row) for row in rows.items()])


async def contents(cql, table: str, host=None, consistency_level=ConsistencyLevel.QUORUM) -> list[tuple]:
    rows = await cql.run_async(SimpleStatement(f'SELECT p, v FROM {table}', consistency_level=consistency_level), host=host)
    return sorted((row.p, row.v) for row in rows)


async def wait_for_restore(cql, ks: str, table: str):
    """Waits until the restore into this table ends, returns its row in system.table_restores"""
    async def ended():
        [row] = await cql.run_async(f"SELECT * FROM system.table_restores WHERE keyspace_name = '{ks}' AND table_name = '{table}'")
        return row if row.status != 'RESTORING' else None
    return await wait_for(ended, time.time() + 60, period=0.05)


async def restore(cql, ks: str, source: str, target: str, timestamp: int | None = None, target_ks: str | None = None):
    """Restores a table, waits until this is done, returns the row in system.table_restores"""
    using = f' USING TIMESTAMP {timestamp}' if timestamp else ''
    await cql.run_async(f'RESTORE TABLE {target_ks or ks}.{target} FROM TABLE {ks}.{source}{using}')
    row = await wait_for_restore(cql, target_ks or ks, target)
    assert row.status == 'DONE', row.error
    return row


def is_base(snapshot_name: str | None) -> bool:
    return snapshot_name is not None and snapshot_name.startswith('continuous_backup-')


async def back_up(manager: ScyllaClusterManager, storage: Storage, server, ks: str, tag: str) -> dict:
    """Backs up all the tables of the keyspace, returns the manifest of each"""
    await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag)
    task = await manager.api.backup_cluster_snapshot(server.ip_addr, ks, tag, 'dc1', storage.address, storage.bucket_name, PREFIX)
    status = await manager.api.wait_task(server.ip_addr, task)
    assert status['state'] == 'done', status
    bucket = storage.get_resource().Bucket(storage.bucket_name)
    manifests = {}
    for o in bucket.objects.filter(Prefix=f'{PREFIX}/snapshots/{ks}/'):
        parts = o.key.split('/')
        if parts[-2:] == [tag, 'manifest.json']:
            manifests[parts[-3]] = json.loads(o.get()['Body'].read())
    return manifests


def positions(manifest: dict) -> dict[str, list[tuple[int, int]]]:
    """For each node, the position in the commitlog of each of its shards"""
    return {n['host_id']: list(zip(n['segment_ids'], n['positions'], strict=True)) for n in manifest['continuous_backup']['nodes']}


def now_us() -> int:
    return time.time_ns() // 1000


# Check what the manifest has for a restore to a point in time: the position in
# the commitlog of every shard of every node, also of a node with no replica of
# the table, the time of the backup, the latest write and the last truncate, and
# which nodes had left the cluster or can never return to it.
async def test_manifest(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1'] * 4)
    hosts = [await manager.get_host_id(s.server_id) for s in servers]
    await manager.decommission_node(servers[3].server_id)
    # The test depends on where the tablets are.
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f'CREATE TABLE {ks}.with_pitr (p int PRIMARY KEY, v int) WITH continuous_backup_enabled = true')
        await cql.run_async(f'CREATE TABLE {ks}.without_pitr (p int PRIMARY KEY, v int)')

        # A backup of an empty table.
        before = now_us()
        manifests = await back_up(manager, object_storage, servers[0], ks, 'empty')
        assert 'continuous_backup' not in manifests['without_pitr']
        first = manifests['with_pitr']
        info = first['continuous_backup']
        assert before - 1000 <= info['cut_time'] <= now_us()
        assert 'max_write_timestamp' not in info
        assert 'last_truncate_time' not in info
        assert info['left_nodes'] == [hosts[3]]
        assert positions(first).keys() == set(hosts[:3])
        for shards in positions(first).values():
            assert len(shards) == 2

        # The times are of the last write and of the last truncate. The table
        # has one tablet, so only one shard of one node wrote to it, but its
        # position isn't lower than before anywhere.
        write_time = now_us() - 1_000_000
        await cql.run_async(f'INSERT INTO {ks}.with_pitr (p, v) VALUES (1, 1)')
        truncate_after = now_us()
        await cql.run_async(f'TRUNCATE {ks}.with_pitr')
        truncate_before = now_us()
        await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.with_pitr (p, v) VALUES ({i}, 1) USING TIMESTAMP {write_time - i}') for i in range(10)])
        second = (await back_up(manager, object_storage, servers[0], ks, 'full'))['with_pitr']
        info = second['continuous_backup']
        assert info['max_write_timestamp'] == write_time
        assert truncate_after - 1000 <= info['last_truncate_time'] <= truncate_before
        assert info['cut_time'] > first['continuous_backup']['cut_time']
        assert len(second['sstables']) > 0
        for host, shards in positions(second).items():
            for old, new in zip(positions(first)[host], shards, strict=True):
                assert new >= old

        # A snapshot can't be taken while a node is down, unless it was marked as
        # permanently down. Then it's like a node that already left. Use a node
        # that has no replica. The other table is dropped because its replica
        # may be on this node.
        await cql.run_async(f'DROP TABLE {ks}.without_pitr')
        replica = next(iter({s['node'] for s in second['sstables']}))
        down = next(i for i in range(3) if hosts[i] != replica)
        up = next(i for i in range(3) if i != down)
        await manager.server_stop_gracefully(servers[down].server_id)
        await manager.others_not_see_server(servers[down].ip_addr)
        await manager.api.exclude_node(servers[up].ip_addr, [hosts[down]])
        third = (await back_up(manager, object_storage, servers[up], ks, 'excluded'))['with_pitr']
        assert set(third['continuous_backup']['left_nodes']) == {hosts[3], hosts[down]}
        assert positions(third).keys() == set(hosts[:3]) - {hosts[down]}
        assert third['continuous_backup']['max_write_timestamp'] == write_time


# A backup stores the sstables that were already repaired by incremental repair
# from one replica only, and the others from all of them. Check that this is
# also so when the replicas got their repaired data in different ways: one was
# down during the writes, and got it from the repair.
#
# Also check what the next backup uploads: when a repair marks an sstable as
# repaired it gets a new id, so data that was uploaded before it was repaired is
# uploaded again, once.
async def test_repaired_data_is_stored_once(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'])
    hosts = [await manager.get_host_id(s.server_id) for s in servers]
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int) WITH continuous_backup_enabled = true')
        await asyncio.gather(*[manager.api.disable_autocompaction(s.ip_addr, ks, 't') for s in servers])

        async def write(keys, cl) -> None:
            stmt = cql.prepare(f'INSERT INTO {ks}.t (p, v) VALUES (?, ?)')
            stmt.consistency_level = cl
            await asyncio.gather(*[cql.run_async(stmt, [k, k]) for k in keys])

        async def repair() -> None:
            await manager.api.tablet_repair(servers[0].ip_addr, ks, 't', 'all', incremental_mode='incremental')

        def stored(manifest) -> tuple[dict, dict]:
            """The ids of the repaired sstables and of the others, by node"""
            repaired_at = {t['id']: t['repaired_at'] for t in manifest['tablets']}
            repaired, unrepaired = {}, {}
            for s in manifest['sstables']:
                is_repaired = 0 < s['repaired_at'] <= repaired_at[s['tablet_id']]
                (repaired if is_repaired else unrepaired).setdefault(s['node'], set()).add(s['id'])
            return repaired, unrepaired

        await manager.server_stop_gracefully(servers[2].server_id)
        await manager.others_not_see_server(servers[2].ip_addr)
        await write(range(100), ConsistencyLevel.QUORUM)
        await manager.server_start(servers[2].server_id, wait_others=2)
        await repair()
        await write(range(100, 200), ConsistencyLevel.ALL)

        repaired1, unrepaired1 = stored((await back_up(manager, object_storage, servers[0], ks, 'first'))['t'])
        assert len(repaired1) == 1
        assert unrepaired1.keys() == set(hosts)

        await repair()
        repaired2, unrepaired2 = stored((await back_up(manager, object_storage, servers[0], ks, 'second'))['t'])
        assert len(repaired2) == 1
        assert not unrepaired2
        ids1 = set().union(*repaired1.values(), *unrepaired1.values())
        ids2 = set().union(*repaired2.values())
        # What was repaired before the first backup isn't uploaded again.
        assert repaired1.keys() == repaired2.keys()
        assert set().union(*repaired1.values()) < ids2
        assert ids2 - ids1
        assert not ids2 & set().union(*unrepaired1.values())


# Notice soon that a table needs a base, also when nothing tells the scheduler,
# and try again soon after a failure.
FAST_SCHEDULER = {'error_injections_at_startup': [{'name': 'pitr_base_check_interval_ms', 'value': '100'}]}
RF1 = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}"
RF3 = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 1}"
PITR = 'WITH continuous_backup_enabled = true'


async def get_period(manager: ScyllaClusterManager, ks: str, table: str):
    """The last backup period of the table, as every node knows it"""
    rows = await manager.get_cql().run_async(
        f"SELECT * FROM system.continuous_backup_periods WHERE keyspace_name = '{ks}' AND table_name = '{table}'")
    return rows[-1]


async def wait_for_base(manager: ScyllaClusterManager, ks: str, table: str, after: int = 0):
    """Waits until the table has a base from after this time, returns its backup period"""
    async def has_base():
        period = await get_period(manager, ks, table)
        return period if (period.last_base_writetime or 0) > after else None
    return await wait_for(has_base, time.time() + 60, period=0.05)


def list_bases(storage: Storage, ks: str, table: str) -> dict[str, dict]:
    """The manifests of the bases of the table, by the names of the snapshots"""
    return {o.key.split('/')[-2]: json.loads(o.get()['Body'].read()) for o in backup_objects(storage, f'snapshots/{ks}/{table}/')}


def latest_base(storage: Storage, ks: str, table: str) -> dict:
    """Returns the manifest of the last base of the table"""
    return max(list_bases(storage, ks, table).values(), key=lambda manifest: manifest['continuous_backup']['cut_time'])


async def wait_for_no_snapshots(manager: ScyllaClusterManager, servers) -> None:
    """Checks that the snapshots of the bases are deleted from the nodes"""
    async def deleted():
        for s in servers:
            snapshots = await manager.api.client.get_json('/storage_service/snapshots', host=s.ip_addr)
            if any(snapshot['key'].startswith('continuous_backup-') for snapshot in snapshots):
                return None
        rows = await manager.get_cql().run_async('SELECT tag FROM system_distributed.snapshot_attempts')
        return True if not rows else None
    await wait_for(deleted, time.time() + 60, period=0.05)


async def get_metric(manager: ScyllaClusterManager, server, name: str) -> float:
    return (await manager.metrics.query(server.ip_addr, names=[f'scylla_pitr_{name}'])).get(f'scylla_pitr_{name}') or 0


async def sum_metric(manager: ScyllaClusterManager, servers, name: str) -> float:
    """For what only the leader counts: the leader can change"""
    return sum([await get_metric(manager, s, name) for s in servers])


# Check when Scylla takes a base of a table: immediately if the table had data
# when its continuous backup was enabled, or if it was truncated, but not if it
# was empty; and then every continuous_backup_snapshot_interval_seconds. Also
# check that the base has the data, that it is recorded, and that the snapshot
# doesn't stay on the nodes.
async def test_scheduled_bases(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.was_empty (p int PRIMARY KEY, v int) {PITR}')
        await cql.run_async(f'CREATE TABLE {ks}.had_data (p int PRIMARY KEY, v int)')
        await cql.run_async(f'CREATE TABLE {ks}.without_pitr (p int PRIMARY KEY, v int)')
        for table in ['was_empty', 'had_data', 'without_pitr']:
            await asyncio.gather(*[cql.run_async(f'INSERT INTO {ks}.{table} (p, v) VALUES ({i}, 1)') for i in range(10)])

        before = now_us()
        await cql.run_async(f'ALTER TABLE {ks}.had_data {PITR}')
        period = await wait_for_base(manager, ks, 'had_data')
        assert before - 1000 <= period.first_base_writetime == period.last_base_writetime <= now_us()
        [(first_name, manifest)] = list_bases(object_storage, ks, 'had_data').items()
        assert manifest['continuous_backup']['cut_time'] == period.first_base_writetime
        assert len(positions(manifest)) == 3
        assert len(manifest['sstables']) >= 3
        await wait_for_no_snapshots(manager, servers)

        # A new period, without a base, begins when the table is truncated.
        before = now_us()
        await cql.run_async(f'TRUNCATE {ks}.had_data')
        period = await wait_for_base(manager, ks, 'had_data', before)
        assert period.start_writetime >= before - 1000
        assert len(list_bases(object_storage, ks, 'had_data')) == 2
        assert 'sstables' not in latest_base(object_storage, ks, 'had_data')

        # The other tables got nothing until now.
        assert (await get_period(manager, ks, 'was_empty')).last_base_writetime is None
        assert not list_bases(object_storage, ks, 'was_empty')
        # The snapshot is counted only after it is deleted from the nodes.
        async def two_snapshots():
            return await sum_metric(manager, servers, 'snapshots') == 2 or None
        await wait_for(two_snapshots, time.time() + 60, period=0.05)
        # Only the leader shows this.
        async def one_shows_age():
            return sum([await get_metric(manager, s, 'oldest_snapshot_age_seconds') > 0 for s in servers]) == 1 or None
        await wait_for(one_shows_age, time.time() + 60, period=0.05)

        # When the interval passes, the tables should soon be in the same
        # snapshot.
        before = now_us()
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, 'pitr_base_interval_seconds', one_shot=False, parameters={'value': '1'}) for s in servers])
        for table in ['was_empty', 'had_data']:
            await wait_for_base(manager, ks, table, before)

        # Not always the first one: a table whose last base is less than half
        # the interval old isn't included.
        async def same_snapshot():
            return set(list_bases(object_storage, ks, 'was_empty')) & set(list_bases(object_storage, ks, 'had_data')) or None
        await wait_for(same_snapshot, time.time() + 60, period=0.05)
        await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, 'pitr_base_interval_seconds') for s in servers])
        period = await get_period(manager, ks, 'was_empty')
        assert period.first_base_writetime >= before - 1000
        assert not list_bases(object_storage, ks, 'without_pitr')
        assert await sum_metric(manager, servers, 'snapshot_errors') == 0
        await wait_for_no_snapshots(manager, servers)


# Check that while a node is down there are no new bases, that this is reported,
# and that a base is taken when it is up again.
async def test_no_base_while_node_is_down(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        await cql.run_async(f'INSERT INTO {ks}.t (p, v) VALUES (1, 1)')
        down = await manager.get_host_id(servers[2].server_id)
        await manager.server_stop_gracefully(servers[2].server_id)
        await manager.others_not_see_server(servers[2].ip_addr)
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_any_log(manager, servers[:2], f'Failed to take a snapshot .* These nodes are down: {down}')
        assert await sum_metric(manager, servers[:2], 'snapshot_errors') > 0
        assert not list_bases(object_storage, ks, 't')
        await manager.server_start(servers[2].server_id)
        await wait_for_base(manager, ks, 't')
        assert len(list_bases(object_storage, ks, 't')) == 1


async def count_snapshots(manager: ScyllaClusterManager, servers) -> int:
    """How many snapshots the nodes began to take for bases"""
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    return sum([len(await log.grep('pitr_base - Taking the snapshot')) for log in logs])


# Check that if the leader dies before the snapshot it took is uploaded, the next
# leader uploads the same snapshot. But it can't be used for a table that was
# truncated after it, and this table needs another one. Also check that a base
# of several tables succeeds although one of them was dropped after the snapshot.
async def test_interrupted_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    pause = 'pitr_base_pause_before_upload'
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        await cql.run_async(f'CREATE TABLE {ks}.dropped (p int PRIMARY KEY, v int)')
        await cql.run_async(f'CREATE TABLE {ks}.truncated (p int PRIMARY KEY, v int)')
        for table in ['t', 'truncated']:
            await cql.run_async(f'INSERT INTO {ks}.{table} (p, v) VALUES (1, 1)')
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, pause, one_shot=False) for s in servers])
        await cql.run_async(f'ALTER KEYSPACE {ks} {PITR}')
        await wait_for_first_completed([manager.api.wait_for_injection_enter(s.ip_addr, pause) for s in servers])
        leader = await get_coordinator_host(manager)
        others = [s for s in servers if s != leader]
        marks = await mark_logs(manager, others)
        await manager.server_stop(leader.server_id, convict=True)
        # Not the same node again.
        await ensure_group0_leader_on(manager, others[0])
        assert (await get_period(manager, ks, 't')).last_base_writetime is None
        before_truncate = now_us()
        await manager.server_start(leader.server_id, wait_others=2)
        # Another node continues, and also stops here.
        await wait_for_any_log(manager, others, f'{pause}: waiting for message', marks)
        await cql.run_async(f'DROP TABLE {ks}.dropped')
        await cql.run_async(f'TRUNCATE {ks}.truncated')
        await cql.run_async(f'INSERT INTO {ks}.truncated (p, v) VALUES (2, 2)')
        await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, pause) for s in others])
        await wait_for_base(manager, ks, 't')
        [(name, manifest)] = list_bases(object_storage, ks, 't').items()
        assert manifest['continuous_backup']['cut_time'] < before_truncate
        assert len(manifest['sstables']) >= 3
        period = await wait_for_base(manager, ks, 'truncated')
        assert period.first_base_writetime > period.start_writetime > before_truncate
        assert max(list_bases(object_storage, ks, 'truncated')) > name
        await wait_for_no_snapshots(manager, servers)
        assert await count_snapshots(manager, servers) == 2
        for table, expected in [('t', [(1, 1)]), ('truncated', [(2, 2)])]:
            await restore(cql, ks, table, f'restored_{table}')
            assert await contents(cql, f'{ks}.restored_{table}') == expected


# Check that a base is complete: that each sstable in its manifest has all its
# components in the bucket, and the reference that keeps them there.
def check_base_objects(object_storage: Storage, name: str, manifest) -> None:
    for sst in manifest['sstables']:
        prefix = f'/sstables/{sst["id"]}/'
        objects = {o.key.split(prefix)[1]: o for o in backup_objects(object_storage, prefix[1:])}
        toc = sst['toc_name']
        assert toc in objects
        components = objects[toc].get()['Body'].read().decode().split()
        assert len(components) > 1
        expected = {toc.replace('TOC.txt', component) for component in components}
        # The generation is the second part of me-{generation}-big-TOC.txt
        expected.add(f'refs/backups/{name}/{toc.split("-")[1]}')
        assert expected <= objects.keys()


# Check that if the leader changes while the snapshot of a base waits in the
# queue of topology operations, is uploaded, or was just uploaded, the new leader
# continues it, and doesn't take another one. When it continues an upload, the
# nodes may still be uploading for the previous leader, especially if that leader
# died and couldn't tell them to stop. The base must be complete anyway.
@pytest.mark.parametrize('pause, leader_dies', [
    ('snapshot_table_wait', False),
    ('backup_task_pre_upload', False),
    ('backup_task_pre_upload', True),
    ('pitr_base_pause_after_upload', False),
])
async def test_new_leader_continues_base(manager: ScyllaClusterManager, object_storage: Storage, pause: str, leader_dies: bool) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        await cql.run_async(f'INSERT INTO {ks}.t (p, v) VALUES (1, 1)')
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, pause, one_shot=False) for s in servers])
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        uploading = pause == 'backup_task_pre_upload'
        if uploading:
            await asyncio.gather(*[manager.api.wait_for_injection_enter(s.ip_addr, pause) for s in servers])
        else:
            await wait_for_first_completed([manager.api.wait_for_injection_enter(s.ip_addr, pause) for s in servers])
        marks = await mark_logs(manager, servers)
        if leader_dies:
            old = await get_coordinator_host(manager)
            await manager.server_stop(old.server_id, convict=True)
            await ensure_group0_leader_on(manager, next(s for s in servers if s != old))
            await manager.server_start(old.server_id, wait_others=2)
        else:
            await move_group0_leader(manager, servers)
        if pause != 'snapshot_table_wait':
            await wait_for_any_log(manager, servers, 'Continuing to back up the snapshot', marks)
        if uploading:
            await wait_for_any_log(manager, servers, 'Got backup request', marks)
        await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, pause) for s in servers])
        await wait_for_base(manager, ks, 't')
        await wait_for_no_snapshots(manager, servers)
        assert await count_snapshots(manager, servers) == 1
        [(name, manifest)] = list_bases(object_storage, ks, 't').items()
        assert len(manifest['sstables']) >= 3
        check_base_objects(object_storage, name, manifest)


# Check that if a node dies in the middle of a snapshot for a base, it can be
# removed. The snapshot is a topology operation, and waits for all the nodes.
async def test_removenode_during_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3', 'r3'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        await cql.run_async(f'INSERT INTO {ks}.t (p, v) VALUES (1, 1)')
        pause = 'snapshot_table_wait'
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, pause, one_shot=False) for s in servers])
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_first_completed([manager.api.wait_for_injection_enter(s.ip_addr, pause) for s in servers])
        await manager.server_stop(servers[3].server_id, convict=True)
        await manager.others_not_see_server(servers[3].ip_addr)
        await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, pause) for s in servers[:3]])
        await manager.remove_node(servers[0].server_id, servers[3].server_id)
        await wait_for_base(manager, ks, 't')
        [manifest] = list_bases(object_storage, ks, 't').values()
        assert len(positions(manifest)) == 3


# Check that a new leader deletes a snapshot that the previous leader left, even
# if no table needs a base. Snapshots with other names must stay.
async def test_new_leader_deletes_old_snapshot(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    await ensure_group0_leader_on(manager, servers[0])
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF1) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        old, other = 'continuous_backup-20260102T030405.678Z-0123abcd', 'continuous_backup-mine'
        for tag in [old, other]:
            await manager.api.take_cluster_snapshot(servers[0].ip_addr, ks, tag=tag)

        async def snapshots():
            return {row.tag for row in await cql.run_async('SELECT tag FROM system_distributed.snapshot_attempts')}
        assert await snapshots() == {old, other}
        await ensure_group0_leader_on(manager, servers[1])

        async def deleted():
            return old not in await snapshots() or None
        await wait_for(deleted, time.time() + 60, period=0.05)
        assert await snapshots() == {other}


# If the backup of one table fails every time, the other tables must still have
# bases, although the first bases are of all of them together.
async def test_base_of_one_table_fails(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    [server] = await add_servers(manager, object_storage, ['r1'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF1) as ks:
        good = [f'good{i}' for i in range(5)]
        for table in good + ['bad']:
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY, v int)')
            await cql.run_async(f'INSERT INTO {ks}.{table} (p, v) VALUES (1, 1)')
        await manager.api.enable_injection(server.ip_addr, 'pitr_base_fail_table', one_shot=False, parameters={'value': 'bad'})
        await cql.run_async(f'ALTER KEYSPACE {ks} {PITR}')
        for table in good:
            await wait_for_base(manager, ks, table)
        assert (await get_period(manager, ks, 'bad')).last_base_writetime is None
        assert await get_metric(manager, server, 'snapshot_errors') > 0
        await manager.api.disable_injection(server.ip_addr, 'pitr_base_fail_table')
        await wait_for_base(manager, ks, 'bad')


# Check that if a table is dropped while its base is taken, and this base fails,
# the other tables get a base immediately, and this isn't counted as an error.
async def test_drop_table_while_taking_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    [server] = await add_servers(manager, object_storage, ['r1'])
    cql = manager.get_cql()
    pause = 'pitr_base_pause_before_upload'
    async with new_test_keyspace(manager, RF1) as ks:
        for table in ['dropped', 'other']:
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY, v int)')
            await cql.run_async(f'INSERT INTO {ks}.{table} (p, v) VALUES (1, 1)')
        await manager.api.enable_injection(server.ip_addr, 'pitr_base_fail_table', one_shot=False, parameters={'value': 'dropped'})
        await manager.api.enable_injection(server.ip_addr, pause, one_shot=True)
        # Both tables are in the same base.
        await cql.run_async(f'ALTER KEYSPACE {ks} {PITR}')
        await manager.api.wait_for_injection_enter(server.ip_addr, pause)
        await cql.run_async(f'DROP TABLE {ks}.dropped')
        await manager.api.message_injection(server.ip_addr, pause)
        await wait_for_base(manager, ks, 'other')
        assert await get_metric(manager, server, 'snapshot_errors') == 0


# Scylla waits before it tries again to take a base that failed. Check that if the
# tables of this base are dropped, other tables don't need to wait.
async def test_drop_table_after_failed_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    [server] = await add_servers(manager, object_storage, ['r1'])
    log = await manager.server_open_log(server.server_id)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF1) as ks:
        for table in ['bad', 'other']:
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY, v int)')
        await manager.api.enable_injection(server.ip_addr, 'pitr_base_fail_table', one_shot=False, parameters={'value': 'bad'})
        await cql.run_async(f'ALTER TABLE {ks}.bad {PITR}')
        await log.wait_for('Failed to take a snapshot of the tables with continuous backup')
        await cql.run_async(f'DROP TABLE {ks}.bad')
        await cql.run_async(f'ALTER TABLE {ks}.other {PITR}')
        await wait_for_base(manager, ks, 'other')
        assert await log.grep('Not waiting before the snapshot of other tables')


async def copy_to_upload_dir(manager: ScyllaClusterManager, server, ks: str, source: str, table: str) -> None:
    """Copies the sstables of the source to where "nodetool refresh" of the table looks for them"""
    await manager.api.flush_keyspace(server.ip_addr, ks)
    data = Path(await manager.server_get_workdir(server.server_id)) / 'data' / ks
    [source_dir] = data.glob(f'{source}-*')
    [table_dir] = data.glob(f'{table}-*')
    for file in source_dir.glob('*-*'):
        shutil.copy(file, table_dir / 'upload')


# Data that is loaded into a table as sstables isn't written to the commitlog,
# so only a base can have it. Check that a base is taken after "nodetool
# refresh", and that a restore to a later time has this data and what was
# written after it, but one to an earlier time doesn't. Loading nothing changes
# nothing.
async def test_base_after_loading_sstables(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    [server] = await add_servers(manager, object_storage, ['r1'], FAST_SCHEDULER)
    # The sstables should not move while the test copies them.
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF1) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.source (p int PRIMARY KEY, v int)')
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int) {PITR}')
        await cql.run_async(f'INSERT INTO {ks}.source (p, v) VALUES (1, 1)')
        await manager.api.load_new_sstables(server.ip_addr, ks, 't')
        period = await get_period(manager, ks, 't')
        assert period.starts_empty and period.end_writetime is None

        await copy_to_upload_dir(manager, server, ks, 'source', 't')
        before = now_us()
        await manager.api.load_new_sstables(server.ip_addr, ks, 't')
        assert await cql.run_async(f'SELECT * FROM {ks}.t') == [(1, 1)]
        await wait_for_base(manager, ks, 't', before)
        # There may also be a base that was taken just before the load.
        assert latest_base(object_storage, ks, 't')['sstables']

        await cql.run_async(f'INSERT INTO {ks}.t (p, v) VALUES (2, 2)')
        assert (await restore(cql, ks, 't', 'latest')).warnings is None
        assert await contents(cql, f'{ks}.latest') == [(1, 1), (2, 2)]
        await restore(cql, ks, 't', 'before', before)
        assert await contents(cql, f'{ks}.before') == []


# If the node crashes in the middle of loading sstables, some of the data may
# have been loaded, and it isn't known when this ended. Check that a restore is
# still possible, but has a warning.
async def test_crash_while_loading_sstables(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    [server] = await add_servers(manager, object_storage, ['r1'], FAST_SCHEDULER)
    # The sstables should not move while the test copies them.
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    pause = 'load_and_stream_before_streaming_batch'
    async with new_test_keyspace(manager, RF1) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.source (p int PRIMARY KEY, v int)')
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int) {PITR}')
        await cql.run_async(f'INSERT INTO {ks}.source (p, v) VALUES (1, 1)')
        await copy_to_upload_dir(manager, server, ks, 'source', 't')
        await manager.api.enable_injection(server.ip_addr, pause, one_shot=False)
        load = asyncio.create_task(manager.api.load_new_sstables(server.ip_addr, ks, 't'))
        await manager.api.wait_for_injection_enter(server.ip_addr, pause)
        await manager.server_stop(server.server_id, convict=False)
        with pytest.raises(Exception):
            await load
        await manager.server_start(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        await wait_for_base(manager, ks, 't')
        await cql.run_async(f'INSERT INTO {ks}.t (p, v) VALUES (2, 2)')
        assert 'may have only some of their data' in (await restore(cql, ks, 't', 'restored')).warnings
        assert (2, 2) in await contents(cql, f'{ks}.restored')


# The same for an Alternator table that is deleted after sstables were loaded into
# it, before there is a base that has them. Check that it still has a system
# backup, which restores it to its state before the load, with a warning.
async def test_delete_alternator_table_after_loading_sstables(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    [server] = await add_servers(manager, object_storage, ['r1'], FAST_SCHEDULER | alternator_config)
    # The sstables should not move while the test copies them.
    await manager.disable_tablet_balancing()
    alternator = get_alternator(server.ip_addr)
    client = alternator.meta.client
    ks = 'alternator_source'
    table = await asyncio.to_thread(alternator.create_table, TableName='source', BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}], AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])
    await asyncio.to_thread(client.update_continuous_backups, TableName='source', PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True})
    await wait_for_base(manager, ks, 'source')
    await manager.api.enable_injection(server.ip_addr, 'pitr_base_fail_table', one_shot=False, parameters={'value': 'source'})
    await asyncio.to_thread(table.put_item, Item={'p': 'before'})
    # Any sstables will do, also those of the same table.
    await copy_to_upload_dir(manager, server, ks, 'source', 'source')
    await manager.api.load_new_sstables(server.ip_addr, ks, 'source')
    await asyncio.to_thread(table.put_item, Item={'p': 'after'})
    await asyncio.to_thread(table.delete)
    [backup] = (await asyncio.to_thread(client.list_backups, BackupType='SYSTEM'))['BackupSummaries']
    await asyncio.to_thread(client.restore_table_from_backup, BackupArn=backup['BackupArn'], TargetTableName='target')
    row = await wait_for_restore(manager.get_cql(), 'alternator_target', 'target')
    assert row.status == 'DONE', row.error
    assert 'missing data from these sstables' in row.warnings
    assert await asyncio.to_thread(full_scan, alternator.Table('target')) == [{'p': 'before'}]


# A restore of a backup into an existing table also loads sstables into it. Check
# that then too a base is taken, and that a point-in-time restore has this data.
@pytest.mark.parametrize('tablet_aware', [False, True])
async def test_base_after_restoring_backup(manager: ScyllaClusterManager, object_storage: Storage, tablet_aware: bool) -> None:
    [server] = await add_servers(manager, object_storage, ['r1'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF1) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.source (p int PRIMARY KEY, v int)')
        await cql.run_async(f'INSERT INTO {ks}.source (p, v) VALUES (1, 1)')
        [manifest] = (await back_up(manager, object_storage, server, ks, 'backup')).values()
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int) {PITR}')
        before = now_us()
        if tablet_aware:
            task = await manager.api.restore_tablets(server.ip_addr, ks, 't', 'backup', 'dc1', object_storage.address, object_storage.bucket_name,
                                                     [f'snapshots/{ks}/source/backup/manifest.json'], PREFIX)
        else:
            [sstable] = manifest['sstables']
            task = await manager.api.restore(server.ip_addr, ks, 't', object_storage.address, object_storage.bucket_name,
                                             f'{PREFIX}/sstables/{sstable["id"]}', [sstable['toc_name']])
        status = await manager.api.wait_task(server.ip_addr, task)
        assert status['state'] == 'done', status
        assert await cql.run_async(f'SELECT * FROM {ks}.t') == [(1, 1)]
        await wait_for_base(manager, ks, 't', before)
        await restore(cql, ks, 't', 'restored')
        assert await contents(cql, f'{ks}.restored') == [(1, 1)]


# Check that a table that had data when its continuous backup was enabled can be
# restored to any time since its first base, and so can a table that was
# truncated. Restore to times just before and after each base and each change.
# One restore is in the middle, to check that the backup of the source continues
# as usual during it and after it. The rest are at the end.
async def test_restore_from_bases(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    cql, hosts = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, RF3) as ks:
        options = "tablets = {'min_tablet_count': '2', 'min_per_shard_tablet_count': '0.5'}"
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int) WITH {options}')
        await write(cql, f'{ks}.t', {p: 1 for p in range(100)})
        before_enabled = now_us()
        # The expected contents of the table at different times.
        times = {}

        async def remember() -> None:
            times[now_us()] = await contents(cql, f'{ks}.t')

        async def base() -> None:
            await wait_for_base(manager, ks, 't', now_us())
            await remember()

        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_base(manager, ks, 't')
        await remember()
        await write(cql, f'{ks}.t', {p: 2 for p in range(50, 150)})
        await remember()
        await cql.run_async(f'DELETE FROM {ks}.t WHERE p = 0')
        middle = max(times)
        assert is_base((await restore(cql, ks, 't', 'in_the_middle', middle)).snapshot_name)
        assert await contents(cql, f'{ks}.in_the_middle') == times[middle]
        await remember()
        # Delete, and then purge both the data and the tombstone before the next
        # base. Only a restore that begins with the previous base can have them.
        await cql.run_async(f"ALTER TABLE {ks}.t WITH tombstone_gc = {{'mode': 'immediate'}}")
        await cql.run_async(f'DELETE FROM {ks}.t WHERE p = 1')
        await remember()
        await asyncio.sleep(1)
        for server in servers:
            await manager.api.keyspace_compaction(server.ip_addr, ks, 't')
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, 'pitr_base_interval_seconds', one_shot=False, parameters={'value': '0'}) for s in servers])
        await base()
        await write(cql, f'{ks}.t', {p: 3 for p in range(200, 210)})
        await remember()
        await write(cql, f'{ks}.t', {p: 4 for p in range(205, 215)})
        await base()
        await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, 'pitr_base_interval_seconds') for s in servers])
        await write(cql, f'{ks}.t', {200: 4})
        await remember()
        await cql.run_async(f'TRUNCATE {ks}.t')
        after_truncate = now_us()
        period = await wait_for_base(manager, ks, 't', after_truncate)
        await remember()
        await write(cql, f'{ks}.t', {p: 5 for p in range(10)})
        await remember()

        async def restore_and_check(i: int, time: int, expected) -> str:
            row = await restore(cql, ks, 't', f'at{i}', time)
            assert is_base(row.snapshot_name)
            assert row.warnings is None
            for host in hosts:
                assert await contents(cql, f'{ks}.at{i}', host, ConsistencyLevel.ONE) == expected
            return row.snapshot_name
        bases = await asyncio.gather(*[restore_and_check(i, time, expected) for i, (time, expected) in enumerate(times.items())])
        # A later time never uses an earlier base. There are at least the first
        # base, two more, and the one after TRUNCATE.
        assert bases == sorted(bases)
        assert len(set(bases)) >= 4
        # The restored table has the tablet options of the source.
        rows = await cql.run_async(f"SELECT table_name, tablets FROM system_schema.scylla_tables WHERE keyspace_name = '{ks}'")
        assert {row.table_name for row in rows} == {'t', 'in_the_middle'} | {f'at{i}' for i in range(len(times))}
        assert all(row.tablets == {'min_tablet_count': '2', 'min_per_shard_tablet_count': '0.5'} for row in rows)
        with pytest.raises(InvalidRequest, match='the earliest time'):
            await cql.run_async(f'RESTORE TABLE {ks}.refused FROM TABLE {ks}.t USING TIMESTAMP {before_enabled}')
        # Between the TRUNCATE and the base that it caused.
        row = await restore(cql, ks, 't', 'truncated', period.start_writetime + 1)
        assert row.snapshot_name is None
        assert 'the table was truncated' in row.warnings
        assert await contents(cql, f'{ks}.truncated') == []


# A base with writes that have later timestamps than the time to restore to
# can't be used without having them in the new table. Check that an earlier base
# is used instead, and if there is none, that the table is restored with a
# warning, or only from the archived commitlog if this has everything.
async def test_restore_with_future_timestamps(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    [server] = await add_servers(manager, object_storage, ['r1'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF1) as ks:
        future = now_us() + 2 * 24 * 3600 * 10**6
        for table in ['good', 'bad']:
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY, v int)')
            await write(cql, f'{ks}.{table}', {1: 1})
        await cql.run_async(f'INSERT INTO {ks}.bad (p, v) VALUES (2, 2) USING TIMESTAMP {future}')
        await cql.run_async(f'ALTER KEYSPACE {ks} {PITR}')
        await cql.run_async(f'CREATE TABLE {ks}.was_empty (p int PRIMARY KEY, v int)')
        await cql.run_async(f'INSERT INTO {ks}.was_empty (p, v) VALUES (1, 1)')
        await cql.run_async(f'INSERT INTO {ks}.was_empty (p, v) VALUES (2, 2) USING TIMESTAMP {future}')
        first = (await wait_for_base(manager, ks, 'good')).first_base_writetime
        await wait_for_base(manager, ks, 'bad')
        await cql.run_async(f'INSERT INTO {ks}.good (p, v) VALUES (2, 2) USING TIMESTAMP {future}')
        await manager.api.enable_injection(server.ip_addr, 'pitr_base_interval_seconds', one_shot=False, parameters={'value': '0'})
        for table in ['good', 'bad', 'was_empty']:
            await wait_for_base(manager, ks, table, now_us())
        await manager.api.disable_injection(server.ip_addr, 'pitr_base_interval_seconds')
        for table in ['good', 'bad', 'was_empty']:
            await write(cql, f'{ks}.{table}', {3: 3})

        row = await restore(cql, ks, 'good', 'good_restored')
        assert row.warnings is None
        assert list_bases(object_storage, ks, 'good')[row.snapshot_name]['continuous_backup']['cut_time'] == first
        assert await contents(cql, f'{ks}.good_restored') == [(1, 1), (3, 3)]

        row = await restore(cql, ks, 'was_empty', 'was_empty_restored')
        assert (row.snapshot_name, row.warnings) == (None, None)
        assert await contents(cql, f'{ks}.was_empty_restored') == [(1, 1), (3, 3)]

        row = await restore(cql, ks, 'bad', 'bad_restored')
        assert 'later timestamp than the requested time' in row.warnings
        assert await contents(cql, f'{ks}.bad_restored') == [(1, 1), (2, 2), (3, 3)]
        # The client that sent the statement also gets the warning.
        future = cql.execute_async(f'RESTORE TABLE {ks}.bad_again FROM TABLE {ks}.bad')
        await asyncio.get_running_loop().run_in_executor(None, future.result)
        assert any('later timestamp than the requested time' in w for w in future.warnings)


# A base has the sstables of each replica. Check that the restored table has all
# the data also if the replicas were different and the new table has fewer
# replicas, in other racks, or in other nodes of the same racks.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize('replication', ["['r1', 'r2', 'r3']", "['r4']", "['r4', 'r1']"])
async def test_restore_base_to_other_racks(manager: ScyllaClusterManager, object_storage: Storage, replication: str) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3', 'r4'], FAST_SCHEDULER)
    cql = manager.get_cql()
    source_rf = "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2', 'r3']} AND tablets = {'initial': 4}"
    target_rf = f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': {replication}}} AND tablets = {{'initial': 1}}"
    async with new_test_keyspace(manager, source_rf) as ks, new_test_keyspace(manager, target_rf) as target_ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        expected = {}
        # Each part of the data is missing from another replica.
        for i, server in enumerate(servers[:3]):
            await manager.api.enable_injection(server.ip_addr, 'database_apply', one_shot=False,
                                               parameters={'ks_name': ks, 'cf_name': 't', 'what': 'throw'})
            rows = {p: i for p in range(i * 100, i * 100 + 150)}
            await write(cql, f'{ks}.t', rows)
            expected.update(rows)
            await manager.api.disable_injection(server.ip_addr, 'database_apply')
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        for host in hosts[:3]:
            assert await contents(cql, f'{ks}.t', host, ConsistencyLevel.ONE) != sorted(expected.items())
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_base(manager, ks, 't')
        await restore(cql, ks, 't', 't', target_ks=target_ks)
        for host in hosts:
            assert await contents(cql, f'{target_ks}.t', host, ConsistencyLevel.ONE) == sorted(expected.items())


# Check that a table can be restored with more replicas than it had, also with
# two in each rack, from a base and without one, and that each of them gets all
# the data.
async def test_restore_to_more_replicas(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r1', 'r2'],
                                FAST_SCHEDULER | {'rf_rack_valid_keyspaces': False, 'enforce_rack_list': False})
    cql, hosts = await manager.get_ready_cql(servers)
    rf4 = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 4} AND tablets = {'initial': 2}"

    # The driver waits about 2 seconds after each change of the schema, until it
    # sees the same schema version on all the nodes. A read barrier is faster.
    async def change_schema(statement: str) -> None:
        await cql.run_async(statement)
        await asyncio.gather(*[read_barrier(manager.api, server.ip_addr) for server in servers])
    with disable_schema_agreement_wait(cql):
        ks, target_ks = 'source', 'target'
        await change_schema(f'CREATE KEYSPACE {ks} {RF1}')
        await change_schema(f'CREATE KEYSPACE {target_ks} {rf4}')
        for table, pitr in [('without_base', PITR), ('with_base', '')]:
            await change_schema(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY, v int) {pitr}')
            rows = {p: p for p in range(100)}
            await write(cql, f'{ks}.{table}', rows)
            if not pitr:
                await cql.run_async(f'ALTER TABLE {ks}.{table} {PITR}')
                await wait_for_base(manager, ks, table)
            row = await restore(cql, ks, table, table, target_ks=target_ks)
            assert is_base(row.snapshot_name) == (not pitr)
            assert {len(tablet.replicas) for tablet in await get_all_tablet_replicas(manager, servers[0], target_ks, table)} == {4}
            for host in hosts:
                assert await contents(cql, f'{target_ks}.{table}', host, ConsistencyLevel.ONE) == list(rows.items())


# Check that tablets that split, merged and moved between the bases, and after
# the last one, don't matter.
async def test_restore_bases_after_tablet_changes(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r1'], FAST_SCHEDULER | {
        'rf_rack_valid_keyspaces': False, 'enforce_rack_list': False, 'tablet_load_stats_refresh_interval_in_seconds': 1})
    host_ids = [await manager.get_host_id(server.server_id) for server in servers]
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF1) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (p int PRIMARY KEY, v int) WITH tablets = {{'min_tablet_count': 2, 'max_tablet_count': 2}}")
        times = {}

        async def resize(count: int) -> None:
            await cql.run_async(f"ALTER TABLE {ks}.t WITH tablets = {{'min_tablet_count': {count}, 'max_tablet_count': {count}}}")

            async def resized():
                return await get_tablet_count(manager, servers[0], ks, 't') == count or None
            await wait_for(resized, time.time() + 60)

        async def move_all() -> None:
            await manager.disable_tablet_balancing()
            for tablet in await get_all_tablet_replicas(manager, servers[0], ks, 't'):
                [(host, shard)] = tablet.replicas
                other = next(h for h in host_ids if h != host)
                await manager.api.move_tablet(servers[0].ip_addr, ks, 't', host, shard, other, 0, tablet.last_token)
            await manager.enable_tablet_balancing()

        async def next_base() -> None:
            await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, 'pitr_base_interval_seconds', one_shot=False, parameters={'value': '0'}) for s in servers])
            await wait_for_base(manager, ks, 't', now_us())
            await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, 'pitr_base_interval_seconds') for s in servers])

        version = 0

        async def write_more() -> None:
            nonlocal version
            version += 1
            await write(cql, f'{ks}.t', {p: version for p in range(version * 50, version * 50 + 100)})
            times[now_us()] = await contents(cql, f'{ks}.t')

        await write(cql, f'{ks}.t', {p: 0 for p in range(100)})
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_base(manager, ks, 't')
        for change in [lambda: resize(8), move_all, lambda: resize(4), move_all]:
            await write_more()
            await change()
            await write_more()
            await next_base()
        await write_more()
        await move_all()
        await resize(1)
        await write_more()

        async def restore_and_check(i: int, time: int, expected) -> None:
            assert is_base((await restore(cql, ks, 't', f'at{i}', time)).snapshot_name)
            assert await contents(cql, f'{ks}.at{i}') == expected
        await asyncio.gather(*[restore_and_check(i, time, expected) for i, (time, expected) in enumerate(times.items())])


# Check that a restore survives crashes while the base is loaded: of the leader,
# and of a node that downloads a part of it, for which the restore waits.
async def test_crash_while_loading_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    cql, _ = await manager.get_ready_cql(servers)
    pause = 'pause_tablet_restore'
    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        rows = {p: 1 for p in range(100)}
        await write(cql, f'{ks}.t', rows)
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_base(manager, ks, 't')
        await write(cql, f'{ks}.t', {p: 2 for p in range(100, 110)})
        for i, crashes in enumerate([servers[0], servers[1]]):
            await ensure_group0_leader_on(manager, servers[0])
            await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, pause, one_shot=False) for s in servers])
            await cql.run_async(f'RESTORE TABLE {ks}.restored{i} FROM TABLE {ks}.t')
            await asyncio.gather(*[manager.api.wait_for_injection_enter(s.ip_addr, pause) for s in servers])
            await manager.server_stop(crashes.server_id, convict=True)
            await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, pause) for s in servers if s != crashes])
            await manager.server_start(crashes.server_id)
            cql, hosts = await manager.get_ready_cql(servers)
            row = await wait_for_restore(cql, ks, f'restored{i}')
            assert row.status == 'DONE'
            for host in hosts:
                assert await contents(cql, f'{ks}.restored{i}', host, ConsistencyLevel.ONE) == sorted((rows | {p: 2 for p in range(100, 110)}).items())


# Check that if the load of the snapshot is stuck, the restore shows this, and
# not after it continued.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_stuck_while_loading_base(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    pause = 'pause_tablet_restore'
    config = {'error_injections_at_startup': FAST_SCHEDULER['error_injections_at_startup'] + [{'name': 'pitr_restore_stuck_after_ms', 'value': '100'}]}
    [server] = await add_servers(manager, s3_storage, ['r1'], config)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF1) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        rows = {p: 1 for p in range(100)}
        await write(cql, f'{ks}.t', rows)
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_base(manager, ks, 't')
        await manager.api.enable_injection(server.ip_addr, pause, one_shot=False)
        await cql.run_async(f'RESTORE TABLE {ks}.restored FROM TABLE {ks}.t')

        async def error():
            [row] = await cql.run_async(f"SELECT error FROM system.table_restores WHERE keyspace_name = '{ks}' AND table_name = 'restored'")
            return row.error
        assert 'still trying: to load the snapshot continuous_backup-' in await wait_for(error, time.time() + 60)
        await manager.api.disable_injection(server.ip_addr, pause)
        row = await wait_for_restore(cql, ks, 'restored')
        assert row.status == 'DONE' and row.error is None
        assert await contents(cql, f'{ks}.restored') == sorted(rows.items())


# Check that dropping the new table while a base is being loaded into it aborts
# the restore, and that the table can be restored again with the same name.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_while_loading_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    cql = manager.get_cql()
    pause = 'pause_tablet_restore'
    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        rows = {p: 1 for p in range(100)}
        await write(cql, f'{ks}.t', rows)
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_base(manager, ks, 't')
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, pause, one_shot=False) for s in servers])
        await cql.run_async(f'RESTORE TABLE {ks}.restored FROM TABLE {ks}.t')
        await asyncio.gather(*[manager.api.wait_for_injection_enter(s.ip_addr, pause) for s in servers])
        marks = [await log.mark() for log in logs]
        await cql.run_async(f'DROP TABLE {ks}.restored')
        assert (await wait_for_restore(cql, ks, 'restored')).status == 'ABORTED'
        await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, pause) for s in servers])
        await restore(cql, ks, 't', 'restored')
        assert await contents(cql, f'{ks}.restored') == sorted(rows.items())
        # There may be a warning that the table doesn't exist.
        for log, mark in zip(logs, marks):
            assert not await log.grep('^ERROR', from_mark=mark)


# Check that if the leader changes after the base was loaded, the new leader
# doesn't load it again, and that the table is repaired only once, at the end.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_new_leader_after_loading_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    # Otherwise a tablet of the new table may move, and then everything is
    # downloaded again.
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        rows = {p: 1 for p in range(100)}
        await write(cql, f'{ks}.t', rows)
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_base(manager, ks, 't')
        await write(cql, f'{ks}.t', {p: 2 for p in range(100, 110)})
        pause = 'pitr_restore_pause_after_base'
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, pause, one_shot=False) for s in servers])
        await cql.run_async(f'RESTORE TABLE {ks}.restored FROM TABLE {ks}.t')
        await wait_for_first_completed([manager.api.wait_for_injection_enter(s.ip_addr, pause) for s in servers])
        await move_group0_leader(manager, servers)
        await wait_for_any_log(manager, servers, 'was already loaded into table')
        await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, pause) for s in servers])
        assert (await wait_for_restore(cql, ks, 'restored')).status == 'DONE'
        assert sum([len(await log.grep('Repairing the restored table')) for log in logs]) == 1
        for host in await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60):
            assert await contents(cql, f'{ks}.restored', host, ConsistencyLevel.ONE) == sorted((rows | {p: 2 for p in range(100, 110)}).items())


# After a base is loaded, a node may have the only copy of some data until the
# repair at the end of the restore. Check that if a node with a replica is
# removed before that, the base is loaded again.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_removenode_while_loading_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r2'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        rows = {p: 1 for p in range(100)}
        await write(cql, f'{ks}.t', rows)
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_base(manager, ks, 't')
        pause = 'pitr_restore_pause_after_base'
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, pause, one_shot=False) for s in servers])
        await cql.run_async(f'RESTORE TABLE {ks}.restored FROM TABLE {ks}.t')
        await wait_for_first_completed([manager.api.wait_for_injection_enter(s.ip_addr, pause) for s in servers])
        # If the leader is removed, the next one may not know that the base was
        # loaded.
        leader = await get_coordinator_host(manager)
        removed = next(s for s in servers[1:] if s != leader)
        others = [s for s in servers if s != removed]
        marks = await mark_logs(manager, others)
        await manager.server_stop(removed.server_id, convict=True)
        await manager.remove_node(others[0].server_id, removed.server_id)
        cql, hosts = await manager.get_ready_cql(others)
        await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, pause) for s in others])
        row = await wait_for_restore(cql, ks, 'restored')
        assert row.status == 'DONE'
        # The base was loaded again, by the same leader or by a new one. If the
        # leader also changed during this, the last one found it loaded.
        await wait_for_any_log(manager, others, r'Loaded \d+ sstables of the base|The base .* was already loaded', marks)
        for host in hosts:
            assert await contents(cql, f'{ks}.restored', host, ConsistencyLevel.ONE) == sorted(rows.items())


# Check when there is a warning that the last writes of a node that left the
# cluster may be missing. A decommissioned node uploaded all its writes before it
# left, so there is no warning about it. There is one about a node that was
# removed while it was down, until a snapshot is taken after that.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_warning_about_removed_node(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    servers = await add_servers(manager, s3_storage, ['r1'] * 4, config=FAST_SCHEDULER | {'rf_rack_valid_keyspaces': False, 'enforce_rack_list': False})
    leader, other, decommissioned, removed = servers
    ids = {server: await manager.get_host_id(server.server_id) for server in servers}
    cql = manager.get_cql()
    await ensure_group0_leader_on(manager, leader)
    # Each node uploads only when it is asked to.
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 8}") as ks:
        await cql.run_async(f'CREATE TABLE {ks}.src (p int PRIMARY KEY, v int) {PITR}')
        rows = {p: p * 10 for p in range(200)}
        await write(cql, f'{ks}.src', rows)
        await manager.decommission_node(decommissioned.server_id)
        cql, _ = await manager.get_ready_cql([leader, other, removed])
        assert (await restore(cql, ks, 'src', 'dst1')).warnings is None
        assert read_node_object(s3_storage, ids[decommissioned])['complete']
        # The restore asked this node to upload, but it will not do so again.
        assert not read_node_object(s3_storage, ids[removed])['complete']

        await manager.server_stop(removed.server_id, convict=True)
        await manager.remove_node(leader.server_id, removed.server_id)
        cql, _ = await manager.get_ready_cql([leader, other])
        warnings = (await restore(cql, ks, 'src', 'dst2')).warnings
        assert warnings.startswith(f'Node {ids[removed]}, which was removed ') and '\n' not in warnings

        # This is a way to get a snapshot immediately.
        await cql.run_async(f'ALTER TABLE {ks}.src WITH continuous_backup_enabled = false')
        await cql.run_async(f'ALTER TABLE {ks}.src {PITR}')
        await wait_for_base(manager, ks, 'src')
        assert (await restore(cql, ks, 'src', 'dst3')).warnings is None
        for table in ('dst1', 'dst2', 'dst3'):
            assert await contents(cql, f'{ks}.{table}') == sorted(rows.items())


# The same, for a node that joined only after the base was loaded, and got a
# replica. Check also that this isn't forgotten when the replay begins again
# because this node went down.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_removenode_that_joined_after_base(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    # Only one object of each shard is replayed before the progress is saved.
    config = {'error_injections_at_startup': FAST_SCHEDULER['error_injections_at_startup'] + ['pitr_restore_save_often', 'pitr_replay_short_requests']}
    servers = await add_servers(manager, s3_storage, ['r1', 'r2'], config)
    first, moved_from = servers
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        rows = {p: 1 for p in range(100)}
        await write(cql, f'{ks}.t', rows)
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_base(manager, ks, 't')
        for i in range(4):
            part = {p: 2 for p in range(100 + i * 10, 110 + i * 10)}
            rows |= part
            await write(cql, f'{ks}.t', part)
            await asyncio.gather(*[manager.api.client.post('/storage_service/continuous_backup/sync', host=s.ip_addr) for s in servers])
        pause_replay, pause_save = 'pitr_replay_pause', 'pitr_restore_pause_after_save'
        for server in servers:
            await manager.api.enable_injection(server.ip_addr, pause_replay, one_shot=False)
        await cql.run_async(f'RESTORE TABLE {ks}.restored FROM TABLE {ks}.t')
        await wait_for_any_log(manager, servers, f'{pause_replay}: waiting for message')

        # The base is already loaded. Give one of its two replicas to a new node.
        joined = await manager.server_add(config={'object_storage_endpoints': s3_storage.create_endpoint_conf()} | config,
                property_file={'dc': 'dc1', 'rack': 'r2'})
        [tablet] = await get_all_tablet_replicas(manager, first, ks, 'restored')
        from_host = await manager.get_host_id(moved_from.server_id)
        [from_shard] = [shard for host, shard in tablet.replicas if host == from_host]
        await manager.api.move_tablet(first.ip_addr, ks, 'restored', from_host, from_shard,
                await manager.get_host_id(joined.server_id), 0, tablet.last_token)
        # With three nodes, the leader can change.
        for server in [*servers, joined]:
            await manager.api.enable_injection(server.ip_addr, pause_save, one_shot=False)
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, pause_replay)
        await wait_for_first_completed([manager.api.wait_for_injection_enter(server.ip_addr, pause_save) for server in [*servers, joined]])
        await manager.server_stop(joined.server_id, convict=True)
        await manager.remove_node(first.server_id, joined.server_id)
        cql, hosts = await manager.get_ready_cql(servers)
        for server in servers:
            await manager.api.disable_injection(server.ip_addr, pause_save)
        row = await wait_for_restore(cql, ks, 'restored')
        assert row.status == 'DONE'
        await wait_for_any_log(manager, servers, 'left the cluster before the restored table was repaired, loading the base again')
        for host in hosts:
            assert await contents(cql, f'{ks}.restored', host, ConsistencyLevel.ONE) == sorted(rows.items())


# Check that the columns that the table had at the requested time are restored
# from a base and from the writes after it, also if a column was dropped later.
# If it was added again, it must not get its old data.
async def test_restore_dropped_column_from_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    await add_servers(manager, object_storage, ['r1'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF1) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int, w int)')
        await cql.run_async(f'INSERT INTO {ks}.t (p, v, w) VALUES (1, 1, 1)')
        await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
        await wait_for_base(manager, ks, 't')
        await cql.run_async(f'INSERT INTO {ks}.t (p, v, w) VALUES (2, 2, 2)')
        before = now_us()
        await cql.run_async(f'ALTER TABLE {ks}.t DROP w')
        await cql.run_async(f'INSERT INTO {ks}.t (p, v) VALUES (3, 3)')
        dropped = now_us()
        await cql.run_async(f'ALTER TABLE {ks}.t ADD w int')
        expected = [(1, 1, 1), (2, 2, 2)]
        for name, time in [('before', before), ('dropped', dropped), ('added', None)]:
            row = await restore(cql, ks, 't', name, time)
            assert is_base(row.snapshot_name) and row.warnings is None
        assert sorted(await cql.run_async(f'SELECT p, v, w FROM {ks}.before')) == expected
        assert sorted(await cql.run_async(f'SELECT * FROM {ks}.dropped')) == [(1, 1), (2, 2), (3, 3)]
        assert sorted(await cql.run_async(f'SELECT p, v, w FROM {ks}.added')) == [(1, 1, None), (2, 2, None), (3, 3, None)]


# Check that a table that was dropped is restored from its bases, also after a
# new table with the same name got bases of its own.
async def test_restore_dropped_table_from_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF3) as ks:
        history = []
        for version in range(2):
            await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
            await write(cql, f'{ks}.t', {p: version for p in range(version * 50, 100)})
            await cql.run_async(f'ALTER TABLE {ks}.t {PITR}')
            period = await wait_for_base(manager, ks, 't')
            await write(cql, f'{ks}.t', {p: version for p in range(100, 120)})
            history.append((now_us(), period.table_id, await contents(cql, f'{ks}.t')))
            await cql.run_async(f'DROP TABLE {ks}.t')
        for i, (time, table_id, expected) in enumerate(history):
            row = await restore(cql, ks, 't', f'restored{i}', time)
            assert row.source_table_id == table_id
            assert is_base(row.snapshot_name) and row.warnings is None
            assert await contents(cql, f'{ks}.restored{i}') == expected


# A restore should read only the part of the archived commitlog that is after
# the base. Also check that a base that can't be read is ignored.
async def test_restore_reads_only_after_base(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    [server] = await add_servers(manager, s3_storage, ['r1'], FAST_SCHEDULER)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF1) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int) {PITR}')
        await write(cql, f'{ks}.t', {p: 1 for p in range(100)})
        await manager.api.enable_injection(server.ip_addr, 'pitr_base_interval_seconds', one_shot=False, parameters={'value': '0'})
        await wait_for_base(manager, ks, 't', now_us())
        await manager.api.disable_injection(server.ip_addr, 'pitr_base_interval_seconds')
        await write(cql, f'{ks}.t', {p: 2 for p in range(100, 105)})
        expected = await contents(cql, f'{ks}.t')
        assert len(expected) == 105
        assert is_base((await restore(cql, ks, 't', 'restored')).snapshot_name)
        assert await contents(cql, f'{ks}.restored') == expected
        assert await get_metric(manager, server, 'restored_writes') == 5

        for o in backup_objects(s3_storage, f'snapshots/{ks}/t/'):
            o.put(Body=b'{"bad": 1}')
        assert (await restore(cql, ks, 't', 'without_base')).snapshot_name is None
        assert await contents(cql, f'{ks}.without_base') == expected
        assert await get_metric(manager, server, 'restored_writes') == 110
