#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
#
from test.pylib.manager_client import ManagerClient
from test.pylib.tablets import get_tablet_replica
from test.pylib.util import wait_for
from test.cluster.util import create_new_test_keyspace, get_topology_coordinator
from test.cluster.conftest import skip_mode
import pytest
import logging
import asyncio
import os
import glob
import requests
import time

logger = logging.getLogger(__name__)

def disable_auto_compaction(ip_addr, ks_name, cf_name):
    api_path = f'/column_family/autocompaction/{ks_name}:{cf_name}'
    ret = requests.delete(f'http://{ip_addr}:10000{api_path}')
    if not ret.ok:
        raise RuntimeError(f'failed to disable autocompaction using {api_path}: {ret.text}')

@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_resurrection_while_file_streaming(manager: ManagerClient):
    '''
    When tablets are migrated with file-based streaming, we can have a situation where a tombstone is garbage
    collected before the data it shadows lands. For instance, if we have a tablet replica with 3 sstables:
    1: sstable containing an expired tombstone
    2: sstable with additional data
    3: sstable containing data which is shadowed by the expired tombstone in sstable 1
    If this tablet is migrated, and the sstables are streamed in the order listed above, the first two
    sstables can be compacted before the third sstable arrives. In that case, the expired tombstone will
    be garbage collected, and data in the third sstable will be resurrected after it arrives to the
    pending replica.
    The fix for this problem is to disables tombstone garbage collection for pending replicas. 
    '''
    logger.info('Bootstrapping cluster')
    cfg = {'enable_tablets': True}
    servers = [await manager.server_add(config=cfg)]
    servers.append(await manager.server_add(config=cfg))

    await manager.disable_tablet_balancing()

    s0_host_id = await manager.get_host_id(servers[0].server_id)
    s1_host_id = await manager.get_host_id(servers[1].server_id)

    cql = manager.get_cql()
    await cql.run_async("CREATE KEYSPACE test WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1};")
    await cql.run_async("CREATE TABLE test.test (pk int PRIMARY KEY, c int) WITH gc_grace_seconds = 0;")

    # select source and destination replica
    src_replica = await get_tablet_replica(manager, servers[0], 'test', 'test', 0)
    if src_replica[0] == s1_host_id:
        dst_replica = (s0_host_id, 0)
        src_server = servers[1]
        dst_server = servers[0]
    else:
        dst_replica = (s1_host_id, 0)
        src_server = servers[0]
        dst_server = servers[1]

    disable_auto_compaction(src_server.ip_addr, 'test', 'test')

    logger.info(f'src replica {src_replica}')
    logger.info(f'dst replica {dst_replica}')
    logger.info(f'src server ID {src_server.server_id}')
    logger.info(f'dst server ID {dst_server.server_id}')

    async def get_sstable_data_files(server_id):
        files = set()
        node_workdir = await manager.server_get_workdir(server_id)
        table_dir = glob.glob(os.path.join(node_workdir, 'data', 'test', 'test-*'))[0]
        for f in glob.glob(os.path.join(table_dir, '*-Data.db')):
            files.add(os.path.basename(f))
        return files

    # add data which will be deleted below, then flush to make an sstable
    await cql.run_async('INSERT INTO test.test (pk, c) VALUES (1, 1);')
    await manager.api.flush_keyspace(src_server.ip_addr, 'test')

    sst_files = await get_sstable_data_files(src_server.server_id)
    [shadowed_file] = sst_files
    
    # add the tombstone and flush
    await cql.run_async('DELETE FROM test.test WHERE pk = 1;')
    await manager.api.flush_keyspace(src_server.ip_addr, 'test')

    sst_with_tombstone = await get_sstable_data_files(src_server.server_id)
    [tombstone_file] = sst_with_tombstone.difference(sst_files)

    # add another record for the third sstable, which will be
    # compacted with the sstable containing the tombstone
    await cql.run_async(f'INSERT INTO test.test (pk, c) VALUES (100, 100);')
    await manager.api.flush_keyspace(src_server.ip_addr, 'test')

    all_files = await get_sstable_data_files(src_server.server_id)
    [additional_file] = all_files.difference(sst_with_tombstone)

    logger.info(f'tombstone file:       {tombstone_file}')
    logger.info(f'additional data file: {additional_file}')
    logger.info(f'shadowed file:        {shadowed_file}')

    # make sure gc grace has elapsed, so that the tombstone can be garbage collected
    await asyncio.sleep(1)

    # send the name of the file which needs to be streamed last
    await manager.api.enable_injection(src_server.ip_addr, 'order_sstables_for_streaming', one_shot=False, parameters={'shadowed_file': shadowed_file})

    logger.info(f'moving tablet: {src_replica} to {dst_replica}')
    await manager.api.move_tablet(src_server.ip_addr, 'test', 'test', src_replica[0], src_replica[1],
                                                                      dst_replica[0], dst_replica[1], 0)

    rows = await cql.run_async(f'SELECT pk FROM test.test WHERE pk = 1;')
    assert(len(rows) == 0)



@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_resurrection_while_file_streaming_after_pending_replica_restart(manager: ManagerClient):
    '''
    Like test_resurrection_while_file_streaming, but the pending replica restarts in the streaming
    stage, before the stream starts. A tablet keeps its stage across the restart, so no
    effective_replication_map update follows it, and the pending replica must disable tombstone
    GC already when it builds the tablet's storage group on boot. The test compacts the pending
    replica after the tombstone arrives and before the shadowed data does.

    Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-7702.
    '''
    # The coordinator resumes the migration after stream_tablet_wait is lifted on its next wakeup.
    cfg = {'enable_tablets': True, 'tablet_load_stats_refresh_interval_in_seconds': 1}
    # The injection which holds the migration works only on the topology coordinator, so keep
    # that on the first server. The others never stand for election: the restarted replica could
    # otherwise win one before it hears from the leader.
    coord_server = await manager.server_add(config=cfg)
    followers = await manager.servers_add(2, config=cfg | {'error_injections_at_startup': ['avoid_being_raft_leader']})
    servers = [coord_server, *followers]
    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}")
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH gc_grace_seconds = 0")

    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    src_replica = await get_tablet_replica(manager, servers[0], ks, 'test', 0)
    assert await get_topology_coordinator(manager) == host_ids[0]
    src_server = servers[host_ids.index(src_replica[0])]
    # The pending replica restarts, so it can't be the topology coordinator.
    dst_server = next(s for s in followers if s != src_server)
    dst_replica = (host_ids[servers.index(dst_server)], 0)
    logger.info(f'src {src_server} dst {dst_server} coordinator {coord_server}')

    disable_auto_compaction(src_server.ip_addr, ks, 'test')

    async def get_sstable_data_files(server_id):
        node_workdir = await manager.server_get_workdir(server_id)
        table_dir = glob.glob(os.path.join(node_workdir, 'data', ks, 'test-*'))[0]
        return {os.path.basename(f) for f in glob.glob(os.path.join(table_dir, '*-Data.db'))}

    # The same three sstables as in test_resurrection_while_file_streaming: shadowed data,
    # the tombstone, and data to compact the tombstone with.
    await cql.run_async(f'INSERT INTO {ks}.test (pk, c) VALUES (1, 1)')
    await manager.api.flush_keyspace(src_server.ip_addr, ks)
    [shadowed_file] = await get_sstable_data_files(src_server.server_id)
    await cql.run_async(f'DELETE FROM {ks}.test WHERE pk = 1')
    await manager.api.flush_keyspace(src_server.ip_addr, ks)
    await cql.run_async(f'INSERT INTO {ks}.test (pk, c) VALUES (100, 100)')
    await manager.api.flush_keyspace(src_server.ip_addr, ks)

    # Hold the migration in the streaming stage, before the stream starts.
    await manager.api.enable_injection(coord_server.ip_addr, 'stream_tablet_wait', one_shot=False)
    migration = asyncio.create_task(manager.api.move_tablet(src_server.ip_addr, ks, 'test', *src_replica, *dst_replica, 0))

    async def migration_reached_streaming():
        rows = await cql.run_async(f"SELECT stage FROM system.tablets WHERE keyspace_name='{ks}' ALLOW FILTERING")
        return all(r.stage == 'streaming' for r in rows) or None
    await wait_for(migration_reached_streaming, time.time() + 60)

    await manager.server_stop_gracefully(dst_server.server_id)
    await manager.server_start(dst_server.server_id)

    # Make sure gc grace has elapsed, so that the tombstone can be garbage collected.
    await asyncio.sleep(1)

    # Hold the stream before the shadowed sstable, which goes last.
    src_log = await manager.server_open_log(src_server.server_id)
    mark = await src_log.mark()
    await manager.api.enable_injection(src_server.ip_addr, 'order_sstables_for_streaming', one_shot=False, parameters={'shadowed_file': shadowed_file})
    await manager.api.enable_injection(src_server.ip_addr, 'tablet_stream_files_wait_after_sstables', one_shot=False,
                                       parameters={'count': '2'})
    await manager.api.disable_injection(coord_server.ip_addr, 'stream_tablet_wait')
    await src_log.wait_for('tablet_stream_files_wait_after_sstables: waiting', from_mark=mark)

    # The pending replica holds the tombstone and the unrelated data, but not yet the shadowed data.
    await manager.api.keyspace_compaction(dst_server.ip_addr, ks)

    await manager.api.disable_injection(src_server.ip_addr, 'tablet_stream_files_wait_after_sstables')
    await migration

    rows = await cql.run_async(f'SELECT pk FROM {ks}.test WHERE pk = 1')
    assert len(rows) == 0, 'deleted row resurrected'
