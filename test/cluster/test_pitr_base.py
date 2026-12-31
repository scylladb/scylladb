#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for the backups that a point-in-time restore starts from: cluster
# backups of tables with continuous backup. They check what the manifest of such
# a backup says about the commitlog, how much of the data is stored, and that
# Scylla takes these backups on its own.

import asyncio
import json
import shutil
import time
from pathlib import Path

import pytest
from cassandra.cluster import ConsistencyLevel
from cassandra.protocol import InvalidRequest

from test.cluster.test_pitr_archive import backup_objects
from test.cluster.util import ensure_group0_leader_on, new_test_keyspace, wait_for_any_log
from test.pylib.object_storage import Storage
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for, wait_for_first_completed

PREFIX = 'cluster1'


async def add_servers(manager: ScyllaClusterManager, storage: Storage, racks: list[str], config: dict | None = None):
    """Adds a node in each of these racks, and sets continuous_backup_location"""
    config = {'object_storage_endpoints': storage.create_endpoint_conf(), 'hinted_handoff_enabled': False} | (config or {})
    servers = [await manager.server_add(config=config,
                                        property_file={'dc': 'dc1', 'rack': rack}) for rack in racks]
    location = {'endpoint': storage.address, 'bucket': storage.bucket_name, 'prefix': PREFIX}
    await manager.get_cql().run_async(f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location)}'")
    return servers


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


# Check that if the leader dies while it takes a base, the next leader deletes
# the snapshot and takes another base. Also check that a base of several tables
# succeeds although one of them was dropped after the snapshot.
async def test_interrupted_base(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    servers = await add_servers(manager, object_storage, ['r1', 'r2', 'r3'], FAST_SCHEDULER)
    await ensure_group0_leader_on(manager, servers[0])
    pause = 'pitr_base_pause_before_upload'
    cql = manager.get_cql()
    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY, v int)')
        await cql.run_async(f'CREATE TABLE {ks}.dropped (p int PRIMARY KEY, v int)')
        await cql.run_async(f'INSERT INTO {ks}.t (p, v) VALUES (1, 1)')
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, pause, one_shot=False) for s in servers])
        await cql.run_async(f'ALTER KEYSPACE {ks} {PITR}')
        await manager.api.wait_for_injection_enter(servers[0].ip_addr, pause)
        await manager.server_stop(servers[0].server_id, convict=True)
        await ensure_group0_leader_on(manager, servers[1])
        await manager.server_start(servers[0].server_id, wait_others=2)
        await manager.api.wait_for_injection_enter(servers[1].ip_addr, pause)
        assert (await get_period(manager, ks, 't')).last_base_writetime is None
        await cql.run_async(f'DROP TABLE {ks}.dropped')
        await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, pause) for s in servers[1:]])
        await wait_for_base(manager, ks, 't')
        [manifest] = list_bases(object_storage, ks, 't').values()
        assert len(manifest['sstables']) >= 3
        await wait_for_no_snapshots(manager, servers)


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


# Data that is loaded into a table as sstables isn't written to the commitlog, so
# only a base can have it. Check that a base is taken after "nodetool refresh",
# and that until restores use bases, a restore that would miss this data is
# refused. Loading nothing changes nothing.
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

        with pytest.raises(InvalidRequest, match='sstables were loaded into it'):
            await cql.run_async(f'RESTORE TABLE {ks}.restored FROM TABLE {ks}.t')
        await cql.run_async(f'RESTORE TABLE {ks}.restored FROM TABLE {ks}.t USING TIMESTAMP {before}')
        await cql.run_async(f'DROP TABLE {ks}.restored')


# If the node crashes in the middle of loading sstables, a restore must be
# refused as if the load ended, because some of the data may have been loaded.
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
        with pytest.raises(InvalidRequest, match='sstables were loaded into it'):
            await cql.run_async(f'RESTORE TABLE {ks}.restored FROM TABLE {ks}.t')


# A restore of a backup into an existing table also loads sstables into it. Check
# that then too a base is taken, and that a restore that would miss this data is
# refused.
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
        with pytest.raises(InvalidRequest, match='sstables were loaded into it'):
            await cql.run_async(f'RESTORE TABLE {ks}.restored FROM TABLE {ks}.t')
