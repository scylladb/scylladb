#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for the backups that a point-in-time restore starts from: cluster
# backups of tables with continuous backup. They check what the manifest of such
# a backup says about the commitlog, and how much of the data is stored.

import asyncio
import json
import time

import pytest
from cassandra.cluster import ConsistencyLevel

from test.cluster.util import new_test_keyspace
from test.pylib.object_storage import Storage
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

PREFIX = 'cluster1'


async def add_servers(manager: ScyllaClusterManager, storage: Storage, racks: list[str]):
    """Adds a node in each of these racks, and sets continuous_backup_location"""
    servers = [await manager.server_add(config={'object_storage_endpoints': storage.create_endpoint_conf(), 'hinted_handoff_enabled': False},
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
