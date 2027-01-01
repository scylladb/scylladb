#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import logging
import os
import json

import pytest

from test.cluster.util import new_test_keyspace
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.internal_types import ServerInfo
from test.pylib.rest_client import HTTPError
from test.cluster.object_store.test_backup import do_test_snapshot_on_all_nodes

logger = logging.getLogger(__name__)


async def get_snapshot_path(manager:ScyllaClusterManager, server, keyspace:str, table:str, snapshot_name:str):
    """Gets snapshot path files for server and snapshot"""
    workdir = await manager.server_get_workdir(server.server_id)
    data_path = os.path.join(workdir, 'data', keyspace)
    cf_dirs = os.listdir(data_path)
    # Assumes that there is only one column family directory for table under the keyspace.
    for cf_dir in cf_dirs:
        if cf_dir.startswith(table):
            snapshot_path = os.path.join(data_path, cf_dir, 'snapshots', snapshot_name)
            return snapshot_path
    raise RuntimeError(f"No column family directories found in {data_path} for {table}")

async def get_snapshot_files(manager:ScyllaClusterManager, server, keyspace:str, table:str, snapshot_name:str):
    """Gets TOC files from server"""
    snapshot_path = await get_snapshot_path(manager, server, keyspace, table, snapshot_name)
    return [
        f.name for f in os.scandir(snapshot_path)
        if f.is_file() and f.name.endswith('TOC.txt')
    ]

async def get_snapshot_manifest(manager:ScyllaClusterManager, server, keyspace:str, table:str, snapshot_name:str):
    """Gets TOC files from server"""
    snapshot_path = await get_snapshot_path(manager, server, keyspace, table, snapshot_name)
    with open(os.path.join(snapshot_path, 'manifest.json'), encoding='utf-8') as f:
        return json.load(f)


async def test_snapshot_on_all_nodes(manager: ScyllaClusterManager):
    """
    Tests that a topology operation snapshot is done on all nodes,
    not just the initiator.
    """
    async def check(manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str, servers: list[ServerInfo]):
        cql = manager.get_cql()
        # A cluster snapshot writes its catalog rows under the committed
        # attempt's name, "{tag}/{attempt}"; the marker keeps the tag.
        committed = [r.attempt for r in cql.execute(
            f"SELECT attempt, committed FROM system_distributed.snapshot_attempts WHERE tag = '{snapshot_name}'") if r.committed]
        assert len(committed) == 1, f'expected one committed attempt for {snapshot_name}, got {committed}'
        rows_name = f'{snapshot_name}/{committed[0]}'
        # Collect snapshot files from each server
        for s in servers:
            files = await get_snapshot_files(manager, s, ks, cf, snapshot_name)
            assert len(files) > 0
            manifest = await get_snapshot_manifest(manager, s, ks, cf, snapshot_name)

            assert len(manifest['tablets'])
            tablets = { t['id']: t for t in manifest['tablets'] }
            for sst in manifest['sstables']:
                assert sst['tablet_id'] is not None
                assert tablets[sst['tablet_id']]

            # check sstables were added to sys_dist
            sstables = list(cql.execute(f"""
                        SELECT * FROM system_distributed.snapshot_sstables WHERE 
                        snapshot_name = '{rows_name}' AND \"keyspace\" = '{ks}' AND
                        \"table\" = '{cf}' AND datacenter = '{s.datacenter}' AND
                        rack = '{s.rack}'
                        """))
            assert len(sstables) >= len(files)
            tocs = set([t.toc_name for t in sstables])
            for f in files:
                assert f in tocs
            # todo: filter by actual host

        snap = list(cql.execute(f"""
                                SELECT * FROM system_distributed.snapshots WHERE 
                                name = '{snapshot_name}'
                                """))
        assert len(snap) == 1
        snap_ks = list(cql.execute(f"""
                                SELECT * FROM system_distributed.snapshot_keyspaces WHERE 
                                snapshot_name = '{rows_name}' AND keyspace_name = '{ks}'
                                """))
        assert len(snap_ks) == 1

        snap_cf = list(cql.execute(f"""
                                SELECT * FROM system_distributed.snapshot_tables WHERE 
                                snapshot_name = '{rows_name}' AND keyspace_name = '{ks}' AND
                                table_name = '{cf}'
                                """))
        assert len(snap_cf) == 1

    await do_test_snapshot_on_all_nodes(manager, check)


# Check that if a table is dropped while a cluster snapshot flushes it, the
# snapshot fails with an error that explains why, and not an internal error, and
# that a snapshot of the other tables can then be taken.
# Reproduces SCYLLADB-7966.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_during_snapshot(manager: ScyllaClusterManager):
    server = await manager.server_add()
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          "AND tablets = {'initial': 1}") as ks:
        for table in ['kept', 'dropped']:
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY)')
            await cql.run_async(f'INSERT INTO {ks}.{table} (p) VALUES (1)')
        log = await manager.server_open_log(server.server_id)
        injection = 'flush_memtable_to_sstable_wait'
        mark = await log.mark()
        await manager.api.enable_injection(server.ip_addr, injection, one_shot=False)
        snapshot = asyncio.create_task(manager.api.take_cluster_snapshot(server.ip_addr, ks, tag='snap', tables=['kept', 'dropped']))
        # Both tables are being flushed.
        for _ in range(2):
            mark, _ = await log.wait_for(f'{injection}: waiting for message', from_mark=mark, timeout=60)
        drop = cql.run_async(f'DROP TABLE {ks}.dropped')
        await log.wait_for(f'Dropping {ks}.dropped without snapshot', timeout=60)
        await manager.api.disable_injection(server.ip_addr, injection)
        await drop
        with pytest.raises(HTTPError, match='was dropped during the operation'):
            await snapshot
        await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag='snap2', tables=['kept'])
        assert await get_snapshot_files(manager, server, ks, 'kept', 'snap2')
