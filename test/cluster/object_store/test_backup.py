#!/usr/bin/env python3
import glob
import json
import os
import logging
import asyncio
import re
import uuid
import subprocess
import tempfile
import itertools
import aiohttp
import codecs

import pytest
import time
import random
import re

from typing import Callable, Awaitable
from dataclasses import dataclass
from functools import partial
from test import DEBUG_MODES
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.internal_types import ServerInfo
from test.cluster.util import wait_for_cql_and_get_hosts, get_replication, new_test_keyspace, new_test_table, reconnect_driver, get_topology_coordinator
from test.pylib.object_storage import keyspace_options
from test.pylib.rest_client import read_barrier, HTTPError
from test.pylib.util import unique_name, wait_all, wait_for_view
from test.pylib.tablets import get_tablet_replica, get_all_tablet_replicas, get_tablet_count
from test.pylib.repair import load_tablet_repair_time
from cassandra import ReadFailure
from cassandra.cluster import ConsistencyLevel
from cassandra.query import SimpleStatement
from collections import Counter, defaultdict
from test.pylib.util import wait_for
from test.pylib.rest_client import HTTPError
from test.cluster.tasks.task_manager_client import TaskManagerClient
from test.cluster.util import wait_for_token_ring_and_group0_consistency
from test.pylib.repair import load_tablet_repair_task_infos, load_tablet_sstables_repaired_at
from test.cluster.test_incremental_repair import get_incremental_repair_sst_read_bytes
from test.cqlpy import nodetool
import statistics

logger = logging.getLogger(__name__)




async def take_snapshot(ks, servers, manager, logger):
    logger.info(f'Take snapshot and collect sstables lists')
    snap_name = unique_name('backup_')
    sstables = dict()
    await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
    await asyncio.gather(*(manager.api.take_snapshot(s.ip_addr, ks, snap_name) for s in servers))
    for s in servers:
        workdir = await manager.server_get_workdir(s.server_id)
        cf_dir = os.listdir(f'{workdir}/data/{ks}')[0]
        tocs = [ f.name for f in os.scandir(f'{workdir}/data/{ks}/{cf_dir}/snapshots/{snap_name}') if f.is_file() and f.name.endswith('TOC.txt') ]
        logger.info(f'Collected sstables from {s.ip_addr}:{cf_dir}/snapshots/{snap_name}: {tocs}')
        sstables[s] = tocs

    return snap_name,sstables

async def take_snapshot_on_one_server(ks, server, manager, logger):
    snap_name, sstables = await take_snapshot(ks, [server], manager, logger)
    return snap_name, sstables[server]


@pytest.mark.parametrize("move_files", [False, True])
async def test_simple_backup(manager: ScyllaClusterManager, object_storage, move_files):
    '''check that backing up a snapshot for a keyspace works'''

    objconf = object_storage.create_endpoint_conf()
    cfg = {'enable_user_defined_functions': False,
           'object_storage_endpoints': objconf,
           'task_ttl_in_seconds': 300
           }
    cmd = ['--logger-log-level', 'snapshots=trace:task_manager=trace:api=info']
    server = await manager.server_add(config=cfg, cmdline=cmd)
    cql = manager.get_cql()
    cf = 'test_cf'
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');") for name, value in [('0', 'zero'), ('1', 'one'), ('2', 'two')]))
        snap_name, files = await take_snapshot_on_one_server(ks, server, manager, logger)
        assert len(files) > 0
        workdir = await manager.server_get_workdir(server.server_id)
        cf_dir = os.listdir(f'{workdir}/data/{ks}')[0]

        print('Backup snapshot')
        prefix = f'{cf}/backup'
        tid = await manager.api.backup(server.ip_addr, ks, cf, snap_name, object_storage.address, object_storage.bucket_name, prefix, move_files=move_files)
        print(f'Started task {tid}')
        status = await manager.api.get_task_status(server.ip_addr, tid)
        print(f'Status: {status}, waiting to finish')
        status = await manager.api.wait_task(server.ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done')
        assert (status['progress_total'] > 0) and (status['progress_completed'] == status['progress_total'])

        # all components in the "backup" snapshot should have been moved into bucket if move_files
        assert len(os.listdir(f'{workdir}/data/{ks}/{cf_dir}/snapshots/{snap_name}')) == 0 if move_files else len(files)

        objects = set(o.key for o in object_storage.get_resource().Bucket(object_storage.bucket_name).objects.all())
        for f in files:
            print(f'Check {f} is in backup')
            assert f'{prefix}/{f}' in objects

        # Check that task runs in the backup sched group
        log = await manager.server_open_log(server.server_id)
        res = await log.grep(r'INFO.*\[shard [0-9]:([a-z]+)\] .* Backup sstables from .* to')
        assert len(res) == 1 and res[0][1].group(1) == 'bckp'


@pytest.mark.parametrize("ne_parameter", [ "endpoint", "bucket", "snapshot" ])
async def test_backup_with_non_existing_parameters(manager: ScyllaClusterManager, object_storage, ne_parameter):
    '''backup should fail if either of the parameters does not exist'''

    objconf = object_storage.create_endpoint_conf()
    cfg = {'enable_user_defined_functions': False,
           'object_storage_endpoints': objconf,
           'task_ttl_in_seconds': 300
           }
    cmd = ['--logger-log-level', 'snapshots=trace:task_manager=trace:api=info']
    server = await manager.server_add(config=cfg, cmdline=cmd)
    cql = manager.get_cql()
    cf = 'test_cf'
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');") for name, value in [('0', 'zero'), ('1', 'one'), ('2', 'two')]))
        backup_snap_name, files = await take_snapshot_on_one_server(ks, server, manager, logger)
        assert len(files) > 0

        prefix = f'{cf}/backup'
        if ne_parameter == 'snapshot':
            # The snapshot's existence on disk is validated synchronously by the
            # backup API: the request fails and no task is created.
            with pytest.raises(HTTPError, match='no-such-snapshot not found'):
                await manager.api.backup(server.ip_addr, ks, cf, 'no-such-snapshot',
                        object_storage.address, object_storage.bucket_name, prefix)
            return

        tid = await manager.api.backup(server.ip_addr, ks, cf, backup_snap_name,
                object_storage.address if ne_parameter != 'endpoint' else 'no-such-endpoint',
                object_storage.bucket_name if ne_parameter != 'bucket' else 'no-such-bucket',
                prefix)
        status = await manager.api.wait_task(server.ip_addr, tid)
        assert status is not None
        assert status['state'] == 'failed'
        if ne_parameter == 'endpoint':
            assert status['error'] == 'std::invalid_argument: endpoint no-such-endpoint not found'


async def test_backup_endpoint_config_is_live_updateable(manager: ScyllaClusterManager, object_storage):
    '''backup should fail if the endpoint is invalid/inaccessible
       after updating the config, it should succeed'''

    cfg = {'enable_user_defined_functions': False,
           'task_ttl_in_seconds': 300
           }
    cmd = ['--logger-log-level', 'sstables_manager=debug']
    server = await manager.server_add(config=cfg, cmdline=cmd)
    cql = manager.get_cql()
    cf = 'test_cf'
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');") for name, value in [('0', 'zero'), ('1', 'one'), ('2', 'two')]))
        snap_name, files = await take_snapshot_on_one_server(ks, server, manager, logger)

        prefix = f'{cf}/backup'

        tid = await manager.api.backup(server.ip_addr, ks, cf, snap_name, object_storage.address, object_storage.bucket_name, prefix)
        status = await manager.api.wait_task(server.ip_addr, tid)
        assert status is not None
        assert status['state'] == 'failed'
        assert status['error'] == f'std::invalid_argument: endpoint {object_storage.address} not found'

        objconf = object_storage.create_endpoint_conf()
        await manager.server_update_config(server.server_id, 'object_storage_endpoints', objconf)

        async def endpoint_appeared_in_config():
            await read_barrier(manager.api, server.ip_addr)
            resp = await manager.api.get_config(server.ip_addr, 'object_storage_endpoints')
            for ep in objconf:
                if ep['name'] not in resp:
                    return None
            return True
        await wait_for(endpoint_appeared_in_config, deadline=time.time() + 60)

        tid = await manager.api.backup(server.ip_addr, ks, cf, snap_name, object_storage.address, object_storage.bucket_name, prefix)
        status = await manager.api.wait_task(server.ip_addr, tid)
        assert status is not None
        assert status['state'] == 'done'

async def do_test_backup_helper(manager: ScyllaClusterManager, object_storage,
                                breakpoint_name, handler, num_servers: int = 1):
    '''helper for backup abort testing'''

    objconf = object_storage.create_endpoint_conf()
    cfg = {'enable_user_defined_functions': False,
           'object_storage_endpoints': objconf,
           'task_ttl_in_seconds': 300
           }
    cmd = ['--logger-log-level', 'snapshots=trace:task_manager=trace:api=info']
    server = (await manager.servers_add(num_servers, config=cfg, cmdline=cmd))[0]
    cql = manager.get_cql()
    cf = 'test_cf'
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');") for name, value in [('0', 'zero'), ('1', 'one'), ('2', 'two')]))
        snap_name, files = await take_snapshot_on_one_server(ks, server, manager, logger)

        await manager.api.enable_injection(server.ip_addr, breakpoint_name, one_shot=True)

        print('Backup snapshot')
        # use a unique path, because we're running more than one test using the same S3 server and ks/cf name.
        # If we just use {cf}/backup, files like "schema.cql" and "manifest.json" will remain after previous test
        # case, and we will count these erroneously.
        prefix = unique_name('backup_')
        tid = await manager.api.backup(server.ip_addr, ks, cf, snap_name, object_storage.address, object_storage.bucket_name, prefix)

        print(f'Started task {tid}, aborting it early')
        await manager.api.wait_for_injection_enter(server.ip_addr, breakpoint_name)
        await handler(server, prefix, files, tid)

async def do_test_backup_abort(manager: ScyllaClusterManager, object_storage,
                               breakpoint_name, min_files, max_files = None):
    '''helper for backup abort testing'''

    async def abort_and_check(server, prefix, files, tid):
        assert len(files) > 1
        await manager.api.abort_task(server.ip_addr, tid)
        await manager.api.message_injection(server.ip_addr, breakpoint_name)
        status = await manager.api.wait_task(server.ip_addr, tid)
        print(f'Status: {status}')
        assert (status is not None) and (status['state'] == 'failed')
        assert "seastar::abort_requested_exception: abort requested" in status['error']

        objects = set(o.key for o in object_storage.get_resource().Bucket(object_storage.bucket_name).objects.all())
        uploaded_count = 0
        for f in files:
            in_backup = f'{prefix}/{f}' in objects
            print(f'Check {f} is in backup: {in_backup}')
            if in_backup:
                uploaded_count += 1
        # Note: since s3 client is abortable and run async, we might fail even the first file
        # regardless of if we set the abort status before or after the upload is initiated.
        # Parallelism is a pain.
        assert min_files <= uploaded_count < len(files)
        assert max_files is None or uploaded_count < max_files

    await do_test_backup_helper(manager, object_storage, breakpoint_name, abort_and_check)

@pytest.mark.requires_error_injection
async def test_backup_is_abortable(manager: ScyllaClusterManager, object_storage):
    '''check that backing up a snapshot for a keyspace works'''
    await do_test_backup_abort(manager, object_storage, breakpoint_name="backup_task_pause", min_files=0)



@pytest.mark.requires_error_injection
async def test_backup_is_abortable_in_s3_client(manager: ScyllaClusterManager, object_storage):
    '''check that backing up a snapshot for a keyspace works'''
    await do_test_backup_abort(manager, object_storage, breakpoint_name="backup_task_pre_upload", min_files=0, max_files=1)


@pytest.mark.requires_error_injection
async def test_backup_waits_for_sstable_deletion_notification(manager: ScyllaClusterManager, object_storage):
    '''a backup worker must outlive the sstable-deletion notifications it started

    The sstables_manager signal has a void result, so the slot's future is dropped and
    worker::deleted_sstable() runs detached. sharded<worker>::stop() therefore destroys
    the worker while a notification is still on its way to the backup shard, and the
    cross-shard continuation dereferences freed memory (CUSTOMER-714, SCYLLADB-3029).
    '''

    objconf = object_storage.create_endpoint_conf()
    cfg = {'enable_user_defined_functions': False,
           'object_storage_endpoints': objconf,
           'task_ttl_in_seconds': 300
           }
    cmd = ['--logger-log-level', 'snapshots=trace:task_manager=trace:api=info']
    server = await manager.server_add(config=cfg, cmdline=cmd)
    cql = manager.get_cql()
    cf = 'test_cf'
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');") for name, value in [('0', 'zero'), ('1', 'one'), ('2', 'two')]))
        snap_name, files = await take_snapshot_on_one_server(ks, server, manager, logger)
        assert len(files) > 0

        # Keep the upload loop parked so the workers stay alive and subscribed,
        # and park the first deletion notification that refers to a snapshot sstable.
        await manager.api.enable_injection(server.ip_addr, "backup_task_pre_upload", one_shot=True)
        await manager.api.enable_injection(server.ip_addr, "backup_task_deleted_sstable", one_shot=True)

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        prefix = unique_name('backup_')
        tid = await manager.api.backup(server.ip_addr, ks, cf, snap_name, object_storage.address, object_storage.bucket_name, prefix)
        await manager.api.wait_for_injection_enter(server.ip_addr, "backup_task_pre_upload")

        # Retire the snapshotted sstables: add a second one and compact them together.
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');") for name, value in [('3', 'three'), ('4', 'four')]))
        await manager.api.flush_keyspace(server.ip_addr, ks)
        await manager.api.keyspace_compaction(server.ip_addr, ks, cf)
        await manager.api.wait_for_injection_enter(server.ip_addr, "backup_task_deleted_sstable")

        # Tear the backup down while that notification is still in flight.
        await manager.api.abort_task(server.ip_addr, tid)
        await manager.api.message_injection(server.ip_addr, "backup_task_pre_upload")

        # Wait until the task is about to destroy its workers, rather than sleeping.
        # From here on, stopping the workers must wait for the parked notification.
        await log.wait_for('backup_task: stopping workers', from_mark=mark)
        status = await manager.api.get_task_status(server.ip_addr, tid)
        assert status['state'] == 'running', \
            f"backup task reached {status['state']} while a deletion notification was still in flight"

        await manager.api.message_injection(server.ip_addr, "backup_task_deleted_sstable")
        status = await manager.api.wait_task(server.ip_addr, tid)
        assert (status is not None) and (status['state'] == 'failed')



@pytest.mark.parametrize("flavor", ['plain', 'abort', 'encrypt', 'view'])
async def test_simple_backup_and_restore(manager: ScyllaClusterManager, object_storage, tmpdir, flavor):
    '''check that restoring from backed up snapshot for a keyspace:table works'''

    do_abort = flavor == 'abort'
    do_encrypt = flavor == 'encrypt'
    with_view = flavor == 'view'

    objconf = object_storage.create_endpoint_conf()
    cfg = {'enable_user_defined_functions': False,
           'object_storage_endpoints': objconf,
           'task_ttl_in_seconds': 300
           }
    if do_encrypt:
        d = tmpdir / "system_keys"
        d.mkdir()
        cfg = cfg | {
            'system_key_directory': str(d),
            'user_info_encryption': { 'enabled': True, 'key_provider': 'LocalFileSystemKeyProviderFactory' }
        }
    cmd = ['--logger-log-level', 'sstables_loader=debug:sstable_directory=trace:snapshots=trace:s3=trace:sstable=debug:http=debug:encryption=debug:api=info']
    server = await manager.server_add(config=cfg, cmdline=cmd)

    cql = manager.get_cql()
    workdir = await manager.server_get_workdir(server.server_id)

    # This test is sensitive not to share the bucket with any other test
    # that can run in parallel, so generate some unique name for the snapshot
    cf = 'test_cf'
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');") for name, value in [('0', 'zero'), ('1', 'one'), ('2', 'two')]))

        snap_name, toc_names = await take_snapshot_on_one_server(ks, server, manager, logger)

        cf_dir = os.listdir(f'{workdir}/data/{ks}')[0]

        # A backup only ever captures the base table's sstables -- a view has no sstables
        # of its own worth backing up, since it can always be rebuilt from the base table.
        # So restoring the base table alone must eventually repopulate the view too.
        # The view is created only after the snapshot/cf_dir are captured above, since
        # otherwise it would create a second column-family directory under data/{ks} and
        # make the os.listdir(...)[0] picks above racy/ambiguous.
        view = 'test_cf_by_value'
        if with_view:
            await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.{view} AS SELECT * FROM {ks}.{cf} "
                            "WHERE value IS NOT NULL AND name IS NOT NULL PRIMARY KEY (value, name)")
            await wait_for_view(cql, view, 1)

        def list_sstables(include_staging=False):
            table_dir = f'{workdir}/data/{ks}/{cf_dir}'
            dirs = [table_dir, f'{table_dir}/staging'] if include_staging else [table_dir]
            return [f for d in dirs for f in os.scandir(d) if f.is_file()]

        orig_res = cql.execute(f"SELECT * FROM {ks}.{cf}")
        orig_rows = {x.name: x.value for x in orig_res}

        # include a "suffix" in the key to mimic the use case where scylla-manager
        # 1. backups sstables of multiple snapshots, and deduplicate the backup'ed
        #    sstables by only upload the new sstables
        # 2. restore a given snapshot by collecting all sstables of this snapshot from
        #    multiple places
        #
        # in this test, we:
        # 1. upload:
        #    prefix: {some}/{objects}/{path}
        #    sstables:
        #    - 1-TOC.txt
        #    - 2-TOC.txt
        #    - ...
        # 2. download:
        #    prefix = {some}/{objects}/{path}
        #    sstables:
        #    - 1-TOC.txt
        #    - 2-TOC.txt
        #    - ...

        prefix = f'{cf}/{snap_name}'
        tid = await manager.api.backup(server.ip_addr, ks, cf, snap_name, object_storage.address, object_storage.bucket_name, f'{prefix}')
        status = await manager.api.wait_task(server.ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done')

        print('Drop the table data and validate it\'s gone')
        cql.execute(f"TRUNCATE TABLE {ks}.{cf};")
        files = list_sstables()
        assert len(files) == 0
        res = cql.execute(f"SELECT * FROM {ks}.{cf};")
        assert not res
        objects = set(o.key for o in object_storage.get_resource().Bucket(object_storage.bucket_name).objects.filter(Prefix=prefix))
        assert len(objects) > 0

        print('Try to restore')
        tid = await manager.api.restore(server.ip_addr, ks, cf, object_storage.address, object_storage.bucket_name, prefix, toc_names)

        if do_abort:
            await manager.api.abort_task(server.ip_addr, tid)

        status = await manager.api.wait_task(server.ip_addr, tid)
        if not do_abort:
            assert status is not None
            assert status['state'] == 'done'
            assert status['progress_units'] == 'batches'
            assert status['progress_completed'] == status['progress_total']
            assert status['progress_completed'] > 0

        print('Check that sstables came back')
        # A restore into a table that has a view streams the sstables with
        # stream_reason::repair, so they land in staging/ and only move into the table's
        # own directory once the view update generator has processed them, which is after
        # the restore task reports done.
        files = list_sstables(include_staging=with_view)

        sstable_names = [f'{entry.name}' for entry in files if entry.name.endswith('.db')]
        db_objects = [object for object in objects if object.endswith('.db')]

        if do_abort:
            assert len(files) >= 0
            # These checks can be viewed as dubious. We restore (atm) on a mutation basis mostly.
            # There is no guarantee we'll generate the same amount of sstables as was in the original
            # backup (?). But, since we are not stressing the server here (not provoking memtable flushes),
            # we should in principle never generate _more_ sstables than originated the backup.
            tocs = [f'{entry.name}' for entry in files if entry.name.endswith('TOC.txt')]
            assert len(toc_names) >= len(tocs)
            assert len(sstable_names) <= len(db_objects)
        else:
            assert len(files) > 0
            assert (status is not None) and (status['state'] == 'done')
            print(f'Check that data came back too')
            res = cql.execute(f"SELECT * FROM {ks}.{cf};")
            rows = { x.name: x.value for x in res }
            assert rows == orig_rows, "Unexpected table contents after restore"

            if with_view:
                print('Check that the view eventually gets repopulated from the restored base table')
                async def view_repopulated():
                    res = await cql.run_async(f"SELECT * FROM {ks}.{view};")
                    got = {x.name: x.value for x in res}
                    return got == orig_rows or None
                await wait_for(view_repopulated, time.time() + 60)

        print('Check that backup files are still there')  # regression test for #20938
        post_objects = set(o.key for o in object_storage.get_resource().Bucket(object_storage.bucket_name).objects.filter(Prefix=prefix))
        assert objects == post_objects


async def do_abort_restore(manager: ScyllaClusterManager, object_storage):
    # Define configuration for the servers.
    objconf = object_storage.create_endpoint_conf()
    config = {'enable_user_defined_functions': False,
              'object_storage_endpoints': objconf,
              'task_ttl_in_seconds': 300,
              }

    servers = await manager.servers_add(servers_num=3, config=config, auto_rack_dc='dc1')

    # Obtain the CQL interface from the manager.
    cql = manager.get_cql()

    # Create keyspace, table, and fill data
    logger.info("Creating keyspace and table, then inserting data...")

    table = 'test_cf'
    async with new_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as keyspace:
        create_table_query = f"CREATE TABLE {keyspace}.{table} (name text PRIMARY KEY, value text);"
        await cql.run_async(create_table_query)

        insert_stmt = cql.prepare(f"INSERT INTO {keyspace}.{table} (name, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL

        num_keys = 10000
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), str(i))) for i in range(num_keys)))

        snapshot_name, sstables = await take_snapshot(keyspace, servers, manager, logger)

        # Backup the keyspace on each server to S3
        prefix = f"{table}/{snapshot_name}"
        logger.info(f"Backing up keyspace using prefix '{prefix}' on all servers...")
        for server in servers:
            backup_tid = await manager.api.backup(
                server.ip_addr,
                keyspace,
                table,
                snapshot_name,
                object_storage.address,
                object_storage.bucket_name,
                prefix
            )
            backup_status = await manager.api.wait_task(server.ip_addr, backup_tid)
            assert backup_status is not None and backup_status.get('state') == 'done', \
                f"Backup task failed on server {server.server_id}"

        # Truncate data and start restore
        logger.info("Dropping table data...")
        await cql.run_async(f"TRUNCATE TABLE {keyspace}.{table};")
        logger.info("Initiating restore operations...")

        injection = "stream_mutation_fragments" # "block_load_and_stream"
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, injection, True) for s in servers))

        restore_task_ids = {}
        for server in servers:
            restore_tid = await manager.api.restore(
                server.ip_addr,
                keyspace,
                table,
                object_storage.address,
                object_storage.bucket_name,
                prefix,
                sstables[server]
            )
            restore_task_ids[server.server_id] = restore_tid

        await wait_all([manager.api.wait_for_injection_enter(s.ip_addr, injection) for s in servers])

        logger.info("Aborting restore tasks...")
        await asyncio.gather(*(manager.api.abort_task(server.ip_addr, restore_task_ids[server.server_id]) for server in servers))

        await asyncio.gather(*(manager.api.message_injection(s.ip_addr, injection) for s in servers))

        # Check final status of restore tasks
        failed = False
        for server in servers:
            final_status = await manager.api.wait_task(server.ip_addr, restore_task_ids[server.server_id])
            logger.info(f"Restore task status on server {server.server_id}: {final_status}")
            assert (final_status is not None)
            failed |= final_status['state'] == 'failed'
        assert failed, "Expected at least one restore task to fail after aborting"

@pytest.mark.requires_error_injection
async def test_abort_restore_with_rpc_error(manager: ScyllaClusterManager, object_storage):
    await do_abort_restore(manager, object_storage)


# Helper class to parametrize the test below
class topo:
    def __init__(self, rf, nodes, racks, dcs):
        self.rf = rf
        self.nodes = nodes
        self.racks = racks
        self.dcs = dcs

async def create_cluster(topology, manager, logger, object_storage=None, extra_config=None, extra_cmdline=None):
    rf_rack_valid_keyspaces = (topology.rf <= topology.racks)
    logger.info(f'Start cluster with {topology.nodes} nodes in {topology.dcs} DCs, {topology.racks} racks, rf_rack_valid_keyspaces: {rf_rack_valid_keyspaces}')

    cfg = {'task_ttl_in_seconds': 300, 'rf_rack_valid_keyspaces': rf_rack_valid_keyspaces}
    if object_storage:
        objconf = object_storage.create_endpoint_conf()
        cfg['object_storage_endpoints'] = objconf
    if extra_config:
        cfg |= extra_config

    cmd = [ '--logger-log-level', 'sstables_loader=debug:sstable_directory=trace:snapshots=trace:s3=debug:sstable=debug:http=debug:api=info' ]
    if extra_cmdline:
        cmd += extra_cmdline

    property_files = []
    cur_dc = 0
    cur_rack = 0
    for i in range(topology.nodes):
        dc = f"dc{cur_dc}"
        rack = f"rack{cur_rack}"
        cur_dc += 1
        if cur_dc >= topology.dcs:
            cur_dc = 0
            cur_rack += 1
            if cur_rack >= topology.racks:
                cur_rack = 0
        property_files.append({'dc': dc, 'rack': rack})

    servers = await manager.servers_add(
        servers_num=topology.nodes,
        config=cfg,
        cmdline=cmd,
        property_file=property_files
    )

    host_id_results = await asyncio.gather(*(manager.get_host_id(s.server_id) for s in servers))

    host_ids = {}
    for s, host_id in zip(servers, host_id_results):
        host_ids[s.server_id] = host_id
        logger.info(f'Created node {s.ip_addr} in {s.datacenter}.{s.rack}')

    return servers,host_ids

async def do_restore_server(manager, logger, ks, cf, s, toc_names, scope, primary_replica_only, prefix, object_storage):
    logger.info(f'Restore {s.ip_addr} with {toc_names}, scope={scope}')
    tid = await manager.api.restore(s.ip_addr, ks, cf, object_storage.address, object_storage.bucket_name, prefix, toc_names, scope, primary_replica_only=primary_replica_only)
    status = await manager.api.wait_task(s.ip_addr, tid)
    assert (status is not None) and (status['state'] == 'done')

async def check_streaming_directions(logger, servers, topology, host_ids, scope, primary_replica_only, log_marks, ks, cf):
    host_ids_per_dc = defaultdict(list)
    host_ids_per_dc_rack = dict()
    servers_by_host_id = dict()
    for s in servers:
        host = host_ids[s.server_id]
        host_ids_per_dc[s.datacenter].append(host)
        host_ids_per_dc_rack.setdefault(s.datacenter, defaultdict(list))[s.rack].append(host)
        servers_by_host_id[host] = s

    logger.info(f'Validate streaming directions')
    for s in servers:
        streamed_to = defaultdict(int)
        log, mark = log_marks[s.server_id]
        direct_downloads = await log.grep(rf'sstables_loader - Adding downloaded SSTable.*to the table {re.escape(ks)}\.{re.escape(cf)} ', from_mark=mark)
        res = await log.grep(rf'sstables_loader - load_and_stream:.*ks={re.escape(ks)}, table={re.escape(cf)}, target_node=(?P<target_host_id>[0-9a-f-]+)', from_mark=mark)
        for r in res:
            target_host_id = r[1].group('target_host_id')
            if scope == 'all':
                assert target_host_id in servers_by_host_id.keys()
            elif scope == 'dc':
                assert servers_by_host_id[target_host_id].datacenter == s.datacenter
            elif scope == 'rack':
                assert servers_by_host_id[target_host_id].datacenter == s.datacenter
                assert servers_by_host_id[target_host_id].rack == s.rack
            elif scope == 'node':
                assert target_host_id == str(host_ids[s.server_id])
            streamed_to[target_host_id] += 1

        # validate balance only when rf == #racks
        if topology.rf != topology.racks:
            logger.info(f'Skipping balance checks since rf != racks ({topology.rf} != {topology.racks})')
            continue

        if scope == 'all':
            assert set(streamed_to.keys()).issubset(set(host_ids.values()))
            assert len(streamed_to) == topology.rf * topology.dcs
        elif scope == 'dc':
            # it's guaranteed the node replicated only within the datacenter by asserts above
            assert set(streamed_to.keys()).issubset(set(host_ids_per_dc[s.datacenter]))
            assert len(streamed_to) == topology.rf
        elif scope == 'rack' and topology.rf == topology.racks:
            assert set(streamed_to.keys()).issubset(set(host_ids_per_dc_rack[s.datacenter][s.rack]))
            assert len(streamed_to) == 1

        # asses balance
        streamed_to_counts = streamed_to.values()
        if scope == 'node' and len(streamed_to_counts) == 0:
            assert len(direct_downloads) > 0
        else:
            assert len(streamed_to_counts) > 0
            mean_count = statistics.mean(streamed_to_counts)
            max_deviation = max(abs(count - mean_count) for count in streamed_to_counts)
            if not primary_replica_only:
                assert max_deviation == 0, f'if primary_replica_only is False, streaming should be perfectly balanced: {streamed_to}'
                continue

            assert max_deviation < 0.1 * mean_count, f'node {s.ip_addr} streaming to primary replicas was unbalanced: {streamed_to}'

def distribute_sstables(sstables, servers, topology, scope):
    sstables_per_server = defaultdict(list)
    # rf_rack_valid can be True also with rack lists
    rf_rack_valid = topology.rf == topology.racks
    if scope == 'all' or scope == 'dc' or not rf_rack_valid:
        sstables_per_dc = defaultdict(list)
        for s, sstables_list in sstables.items():
            sstables_per_dc[s.datacenter].extend(sstables_list)
        servers_per_dc = defaultdict(list)
        for s in servers:
            servers_per_dc[s.datacenter].append(s)
        
        for dc, sstables_in_dc in sstables_per_dc.items():
            for s in servers_per_dc[dc]:
                if scope == 'node':
                    # If not rf_rack_valid, each node should load data from all sstables in the DC
                    # Otherwise, as done in the case below, each node load data from all sstables in its rack
                    # (since it is ensured that every rack has a replica of each mutation)
                    sstables_per_server[s] = sstables_in_dc
                else:
                    sstables_per_server[s] = sstables[s]
    elif scope == 'rack' or scope == 'node':
        servers_per_dc_rack = dict()
        sstables_per_dc_rack = dict()
        for s, sstables_list in sstables.items():
            servers_per_dc_rack.setdefault(s.datacenter, defaultdict(list))[s.rack].append(s)
            sstables_per_dc_rack.setdefault(s.datacenter, defaultdict(list))[s.rack].extend(sstables_list)
        for dc, racks in sstables_per_dc_rack.items(): 
            for rack, sstables_in_rack in racks.items():
                if scope == 'rack':
                    assert topology.rf == topology.racks
                    for s in servers_per_dc_rack[dc][rack]:
                        sstables_per_server[s] = sstables[s]
                else:
                    assert scope == 'node'
                    for s in servers_per_dc_rack[dc][rack]:
                        sstables_per_server[s] = sstables_in_rack
    else:
        raise f"distribute_sstables: {scope=} not supported"
    return sstables_per_server


async def do_backup(s, snap_name, prefix, ks, cf, object_storage, manager, logger):
    logger.info(f'Backup to {snap_name}')
    tid = await manager.api.backup(s.ip_addr, ks, cf, snap_name, object_storage.address, object_storage.bucket_name, prefix)
    status = await manager.api.wait_task(s.ip_addr, tid)
    assert (status is not None) and (status['state'] == 'done')

async def populate_and_backup(manager, cql, servers, object_storage, ks, cf, cf_opts, num_keys):
    '''Create ks.cf with the given table options, fill it with num_keys rows and back it up from
    every node. Returns the snapshot name and the manifests for a tablet-aware restore of it.'''
    await cql.run_async(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int ) {cf_opts};")
    insert_stmt = cql.prepare(f"INSERT INTO {ks}.{cf} (pk, value) VALUES (?, ?)")
    insert_stmt.consistency_level = ConsistencyLevel.ALL
    await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))

    snap_name, _ = await take_snapshot(ks, servers, manager, logger)
    await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, cf, object_storage, manager, logger) for s in servers))
    return snap_name, [f'{s.server_id}/{snap_name}/manifest.json' for s in servers]

async def collect_mutations(cql, server, manager, ks, cf):
    host = await wait_for_cql_and_get_hosts(cql, [server], time.time() + 30)
    await read_barrier(manager.api, server.ip_addr)  # scylladb/scylladb#18199
    ret = defaultdict(list)
    for frag in await cql.run_async(f"SELECT * FROM MUTATION_FRAGMENTS({ks}.{cf})", host=host[0]):
        ret[frag.pk].append({'mutation_source': frag.mutation_source, 'partition_region': frag.partition_region, 'node': server.ip_addr})
    return ret

async def check_mutation_replicas(cql, manager, servers, keys, topology, logger, ks, cf, expected_replicas = None):
    '''Check that each mutation is replicated to the expected number of replicas'''
    if expected_replicas is None:
        expected_replicas = topology.rf * topology.dcs

    mutations = defaultdict(list)
    by_node = await asyncio.gather(*(collect_mutations(cql, s, manager, ks, cf) for s in servers))
    for node_frags in by_node:
        for pk, frags in node_frags.items():
            mutations[pk].append(frags)

    for k in random.sample(keys, min(10, len(keys))):
        if not str(k) in mutations:
            logger.info(f'Mutations: {mutations}')
            assert False, f"Key '{k}' not found in mutations. {topology=}"

        if len(mutations[str(k)]) != expected_replicas:
            logger.info(f'Mutations: {mutations}')
            assert False, f"'{k}' is replicated {len(mutations[str(k)])} times, expected {expected_replicas}"

async def mark_all_logs(manager, servers):
    log_marks = dict()
    for s in servers:
        log = await manager.server_open_log(s.server_id)
        log_marks[s.server_id] = (log, await log.mark())
    return log_marks



class SSTablesOnObjectStorage:
    def __init__(self, object_storage):
        self.object_storage = object_storage

    async def save(self, manager, servers, snap_name, prefix, ks, cf, logger):
        await asyncio.gather(*(do_backup(s, snap_name, prefix, ks, cf, self.object_storage, manager, logger) for s in servers))

    async def restore(self, manager, sstables_per_server, prefix, ks, cf, scope, primary_replica_only, logger):
        await asyncio.gather(*(do_restore_server(manager, logger, ks, cf, s, sstables, scope, primary_replica_only, prefix, self.object_storage) for s, sstables in sstables_per_server.items()))


@pytest.mark.parametrize("topology", [
        topo(rf = 1, nodes = 3, racks = 1, dcs = 1),
        topo(rf = 3, nodes = 5, racks = 1, dcs = 1),
        topo(rf = 1, nodes = 4, racks = 2, dcs = 1),
        topo(rf = 3, nodes = 6, racks = 2, dcs = 1),
        topo(rf = 2, nodes = 8, racks = 4, dcs = 2)
    ])
async def test_restore_with_streaming_scopes(build_mode: str, manager: ScyllaClusterManager, object_storage, topology):
    '''Check that restoring of a cluster with stream scopes works'''
    await do_test_streaming_scopes(build_mode, manager, topology, SSTablesOnObjectStorage(object_storage))


async def do_test_streaming_scopes(build_mode: str, manager: ScyllaClusterManager, topology, sstables_storage):
    '''
    This test creates a cluster specified by the topology parameter above,
    configurable number of nodes, tacks, datacenters, and replication factor.

    It creates a dataset, takes a snapshot and copies the sstables of all nodes to a temporary
    location. It then truncates the table so all sstables are gone, copies all the sstables into
    each node's upload directory, and refreshes the nodes given the scope passed as the test parameter.

    The test then performs two types of checks:
    1) Check that the data is back in the table by getting all mutations from the nodes and checking
    that a random sample of them contains the expected key and that they are replicated according to RF * DCS factor.
    2) Check that the streaming communication between nodes is as expected according to the scope parameter of the test.
    This stage parses the logs and checks that the data was streamed to nodes within the configured scope.
    '''

    servers, host_ids = await create_cluster(topology, manager, logger, sstables_storage.object_storage)

    await manager.disable_tablet_balancing()
    cql = manager.get_cql()

    num_keys = 10
    original_min_tablet_count=5

    scopes = ['rack', 'dc'] if build_mode in DEBUG_MODES else ['all', 'dc', 'rack', 'node']
    pros = [ True, False ] # Primary Replica Only
    restored_min_tablet_counts = [original_min_tablet_count] if (build_mode in DEBUG_MODES or sstables_storage.object_storage is None) else [2, original_min_tablet_count, 10]
    
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {original_min_tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))

        # validate replicas assertions hold on fresh dataset
        await check_mutation_replicas(cql, manager, servers, range(num_keys), topology, logger, ks, 'test')

        snap_name, sstables = await take_snapshot(ks, servers, manager, logger)
        prefix = f'test/{snap_name}'

        await sstables_storage.save(manager, servers, snap_name, prefix, ks, 'test', logger)

        # One keyspace and one DDL batch for all restore targets: every DDL pays a schema agreement wait
        restore_tables = {c: f'restored_{c}' for c in restored_min_tablet_counts}
        await asyncio.gather(*(cql.run_async(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {c}}};") for c, cf in restore_tables.items()))

        for restored_min_tablet_count, cf in restore_tables.items():
            for scope, pro in itertools.product(scopes, pros):
                if scope == 'node' and pro == True:
                    continue
                # We can support rack-aware restore with rack lists, if we restore the rack-list per dc as it was at backup time.
                # Otherwise, with numeric replication_factor we'd pick arbitrary subset of the racks when the keyspace
                # is initially created and an arbitrary subset or the rack at restore time.
                if scope == 'rack' and topology.rf != topology.racks:
                    logger.info(f'Skipping scope={scope} test since rf={topology.rf} != racks={topology.racks} and it cannot be supported with numeric replication_factor')
                    continue

                log_marks = await mark_all_logs(manager, servers)

                logger.info(f'Loading {servers=} with {sstables=} scope={scope}')
                sstables_per_server = distribute_sstables(sstables, servers, topology, scope)
                await sstables_storage.restore(manager, sstables_per_server, prefix, ks, cf, scope, pro, logger)
                if pro:
                    await manager.api.tablet_repair(servers[0].ip_addr, ks, cf, 'all', timeout=600)
                await check_mutation_replicas(cql, manager, servers, range(num_keys), topology, logger, ks, cf)
                if restored_min_tablet_count == original_min_tablet_count:
                    await check_streaming_directions(logger, servers, topology, host_ids, scope, pro, log_marks, ks, cf)

                await cql.run_async(f"TRUNCATE {ks}.{cf}")

@pytest.mark.parametrize("topology", [
        topo(rf = 1, nodes = 2, racks = 1, dcs = 1),
        topo(rf = 2, nodes = 2, racks = 2, dcs = 1),
        topo(rf = 1, nodes = 2, racks = 1, dcs = 2),
        topo(rf = 2, nodes = 8, racks = 2, dcs = 2),
    ])
@pytest.mark.parametrize("num_tables, num_restore_nodes", [
        (1, 1),  # single table via a single node
        (2, 1),  # multiple tables via a single node
        (2, 2),  # multiple tables dispatched from multiple nodes
    ])
async def test_restore_tablets(build_mode: str, manager: ScyllaClusterManager, object_storage, topology, num_tables, num_restore_nodes):
    '''Check that tablet-aware restore works for multiple tables backed up from multiple nodes and datacenters'''
    await do_test_restore_tablets(build_mode, manager, object_storage, topology, num_tables, num_restore_nodes)


@pytest.mark.parametrize("topology", [topo(rf = 2, nodes = 2, racks = 2, dcs = 1)])
async def test_restore_tablets_completions_do_not_collide(build_mode: str, manager: ScyllaClusterManager,
                                                          s3_storage, topology):
    '''Restoring several tables at once must leave ongoing_restore_requests empty.

    Completions landing in the same balancer pass used to overwrite the set one at a time,
    and several overwrites at one write timestamp merge as their union, so no removal
    stuck: the plan never emptied and quiescing the topology never converged.
    test_set_removals_in_one_batch_need_a_single_overwrite covers that mechanism
    deterministically; this is only the end-to-end check that a real multi-table restore
    leaves nothing behind, so it is kept deliberately light: two nodes and three tables.
    CI runs a new test many times in parallel and the restores are serialised on the
    coordinator, so an eight-node, eight-table variant exceeded the REST client's 300 s
    wait_task() timeout under that load with no coordinator stall behind it.

    The invariant is in the topology coordinator and has nothing to do with the storage
    backend, so this runs on s3 only.
    '''
    await do_test_restore_tablets(build_mode, manager, s3_storage, topology, 3, 2)

    cql = manager.get_cql()
    rows = await cql.run_async(
        "SELECT ongoing_restore_requests FROM system.topology WHERE key = 'topology'")
    leftover = rows[0].ongoing_restore_requests if rows else None
    assert not leftover, (
        f"{len(leftover)} restore request(s) still listed in ongoing_restore_requests after every "
        f"restore finished, so their removal did not stick: {leftover}")


async def do_test_restore_tablets(build_mode: str, manager: ScyllaClusterManager, object_storage, topology, num_tables, num_restore_nodes, with_views=False,
                                  repair=None):
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)

    cql = manager.get_cql()

    num_keys = 10
    tablet_count=5
    tables = [f'test{i}' for i in range(num_tables)]
    # A view over the first table only -- one is enough to prove the point, and it
    # keeps this helper's cost down when with_views isn't what the caller is after.
    view = 'test0_by_value'

    # Create the keyspace, populate multiple tables, and back them all up
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as src_ks:
        async def create_table(cf):
            # Restore copies the sstable components as they are, so leave every table
            # but the first uncompressed: the multi-table cases then restore both a
            # compressed Data.db and a plain one with its CRC.db in the same run.
            compression = '' if cf == tables[0] else " AND compression = {}"
            await cql.run_async(f"CREATE TABLE {src_ks}.{cf} ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}}}{compression};")
            insert_stmt = cql.prepare(f"INSERT INTO {src_ks}.{cf} (pk, value) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.ALL
            await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))

        await asyncio.gather(*(create_table(cf) for cf in tables))

        # A backup only ever captures the base table's sstables -- a view has no sstables
        # of its own worth backing up, since it can always be rebuilt from the base table.
        if with_views:
            await cql.run_async(f"CREATE MATERIALIZED VIEW {src_ks}.{view} AS SELECT * FROM {src_ks}.{tables[0]} "
                            "WHERE value IS NOT NULL AND pk IS NOT NULL PRIMARY KEY (value, pk)")
            await wait_for_view(cql, view, len(servers))

        snap_name, _ = await take_snapshot(src_ks, servers, manager, logger)

        # Use a common prefix across all backup locations so the tablet-aware-restore
        # API's own 'prefix' parameter (relative to which manifests are resolved) is
        # exercised, not just the degenerate empty-prefix case.
        restore_prefix = f'restore-prefix/{snap_name}'
        await asyncio.gather(*(do_backup(s, snap_name, f'{restore_prefix}/{s.server_id}/{cf}', src_ks, cf, object_storage, manager, logger) for cf in tables for s in servers))

        # Restore all tables into a fresh keyspace and under a differently named table,
        # distributing restore calls round-robin across num_restore_nodes nodes. The API names
        # only the destination, the source is addressed by the manifests, so the source keyspace
        # is kept around to assert that the restore leaves it alone. The first destination table
        # declares a column on top of the backed up ones, which the sstables do not carry and
        # which therefore stays null.
        async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as dst_ks:
            async def create_dst_table(idx, cf):
                extra_col = ', extra int' if idx == 0 else ''
                await cql.run_async(f"CREATE TABLE {dst_ks}.{cf}_restored ( pk text primary key, value int{extra_col} );")

            await asyncio.gather(*(create_dst_table(i, cf) for i, cf in enumerate(tables)))
            for cf in tables:
                assert not await cql.run_async(f"SELECT pk FROM {dst_ks}.{cf}_restored;"), f'{dst_ks}.{cf}_restored is not empty before the restore'

            # The view is re-created here too, before any data exists, so its initial build
            # is trivially over an empty table -- this is what distinguishes checking for
            # eventual repopulation from merely checking the view's initial build succeeds.
            if with_views:
                await cql.run_async(f"CREATE MATERIALIZED VIEW {dst_ks}.{view} AS SELECT * FROM {dst_ks}.{tables[0]} "
                                "WHERE value IS NOT NULL AND pk IS NOT NULL PRIMARY KEY (value, pk)")
                await wait_for_view(cql, view, len(servers))

            restore_nodes = servers[:num_restore_nodes]

            servers_per_dc = defaultdict(list)
            for s in servers:
                servers_per_dc[s.datacenter].append(s)

            async def restore_table(idx, cf):
                node = restore_nodes[idx % len(restore_nodes)]
                logger.info(f'Restore table {cf} into {dst_ks}.{cf}_restored via {node.ip_addr}')
                locations = [
                    {
                        "datacenter": dc,
                        "endpoint": object_storage.address,
                        "bucket": object_storage.bucket_name,
                        "prefix": restore_prefix,
                        "manifests": [f'{s.server_id}/{cf}/manifest.json' for s in dc_servers]
                    } for dc, dc_servers in servers_per_dc.items()
                ]
                if topology.dcs > 1:
                    # The locations must cover all the DCs the keyspace replicates to
                    with pytest.raises(HTTPError, match="don't match the datacenters"):
                        await manager.api.restore_tablets_multidc(node.ip_addr, dst_ks, f'{cf}_restored', snap_name, locations[:1])
                tid = await manager.api.restore_tablets_multidc(node.ip_addr, dst_ks, f'{cf}_restored', snap_name, locations, repair=repair)
                status = await manager.api.wait_task(node.ip_addr, tid)
                assert (status is not None) and (status['state'] == 'done'), f"Restore of {cf} via {node.ip_addr} failed: {status}"
                assert status['progress_total'] > 0
                assert status['progress_completed'] == status['progress_total']

            await asyncio.gather(*(restore_table(i, cf) for i, cf in enumerate(tables)))

            # Restore reverts the tablet hints it forced on the table, which lets the
            # balancer resize and rebalance it. Wait for that to settle: a migration in
            # flight would double-count the moving replica in check_mutation_replicas()
            await manager.api.quiesce_topology(servers[0].ip_addr)

            await asyncio.gather(*(check_mutation_replicas(cql, manager, servers, range(num_keys), topology, logger, dst_ks, f'{cf}_restored') for cf in tables))

            for cf in tables:
                restored, repaired, failed = await restore_repair_log(manager, servers, dst_ks, f'{cf}_restored')
                assert restored, f'No tablet of {cf}_restored was restored'
                assert not failed, f'The repair of a tablet of {cf}_restored failed: {failed}'
                if repair == 'disabled':
                    assert not repaired, f'{cf}_restored was repaired despite repair=disabled: {repaired}'
                else:
                    assert repaired == restored, f'Not every tablet of {cf}_restored was repaired: restored {restored}, repaired {repaired}'
                assert not await repair_requests(manager, cql, servers[0], dst_ks, f'{cf}_restored'), \
                    f'The restore left repair requests on {cf}_restored'

            res = await cql.run_async(f"SELECT extra FROM {dst_ks}.{tables[0]}_restored;")
            assert res and all(x.extra is None for x in res), f'{dst_ks}.{tables[0]}_restored has {len(res)} rows and a non-null extra after restore'

            expected = {str(i): i for i in range(num_keys)}
            for cf in tables:
                # check_mutation_replicas() above compares partition keys and replica counts, so
                # the values are only checked here
                restored = {x.pk: x.value for x in await cql.run_async(f"SELECT pk, value FROM {dst_ks}.{cf}_restored;")}
                assert restored == expected, f'Unexpected contents of {dst_ks}.{cf}_restored after restore: {len(restored)} rows'

                kept = {x.pk: x.value for x in await cql.run_async(f"SELECT pk, value FROM {src_ks}.{cf};")}
                assert kept == expected, f'Restore into {dst_ks} modified the source table {src_ks}.{cf}: {len(kept)} rows'

            if with_views:
                print('Check that the view eventually gets repopulated from the restored base table')
                async def view_repopulated():
                    res = await cql.run_async(f"SELECT COUNT(*) FROM {dst_ks}.{view}")
                    return (res[0][0] == num_keys) or None
                await wait_for(view_repopulated, time.time() + 60)


@pytest.mark.xfail(reason="download_tablet_sstables()'s attach_sstable() hardcodes "
                           "sstables::sstable_state::normal for restored sstables, so neither "
                           "the view update generator nor view_building_worker is ever told "
                           "about the newly-restored data")
async def test_restore_tablets_repopulates_view(build_mode: str, manager: ScyllaClusterManager, object_storage):
    '''Check that tablet-aware restore repopulates a view over the restored base table.

    A backup only ever captures the base table's sstables -- a view has no sstables of
    its own worth backing up, since it can always be rebuilt from the base table.'''
    await do_test_restore_tablets(build_mode, manager, object_storage,
                                   topo(rf=1, nodes=2, racks=1, dcs=1), num_tables=1, num_restore_nodes=1,
                                   with_views=True)


@pytest.mark.requires_error_injection
async def test_restore_tablets_parallel(build_mode: str, manager: ScyllaClusterManager, object_storage):
    '''Verify that the tablets of a single table are restored in parallel, not one by one.
    Pause one tablet download per node with a one-shot injection and assert that the remaining
    tablets keep downloading (restore progress advances above zero) while those are blocked.
    If tablet downloads were serialized, a blocked tablet would stall all progress.'''

    topology = topo(rf = 1, nodes = 2, racks = 1, dcs = 1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)

    cql = manager.get_cql()

    # Enough keys to populate a few tablets across the nodes: we need at least two
    # tablets with sstables so that pausing one still leaves others to make progress.
    num_keys = 500
    tablet_count = 4

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))
        snap_name, _ = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}, 'max_tablet_count': {tablet_count}}};")

        # Pause the first tablet download to reach the injection on each node; the
        # remaining tablets proceed (one_shot consumes the injection after one pause).
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, "pause_tablet_restore", one_shot=True) for s in servers))

        manifests = [f'{s.server_id}/{snap_name}/manifest.json' for s in servers]
        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests)

        # Wait until a tablet download is parked on at least one node.
        waiters = [asyncio.create_task(manager.api.wait_for_injection_enter(s.ip_addr, "pause_tablet_restore")) for s in servers]
        done, pending = await asyncio.wait(waiters, timeout=30, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        assert done, "Restore did not reach the tablet-download pause on any node"

        # While that tablet is blocked, the others must keep downloading: restore
        # progress advances above zero without reaching completion (the blocked tablet's
        # sstables stay pending). Progress refreshes on a 5s timer.
        st = None
        deadline = time.time() + 30
        while time.time() < deadline:
            st = await manager.api.get_task_status(servers[0].ip_addr, tid)
            if 0 < st['progress_completed'] < st['progress_total']:
                break
            await asyncio.sleep(1)
        assert st is not None and 0 < st['progress_completed'] < st['progress_total'], \
            f"Expected other tablets to download while one was paused, got progress {st}"
        logger.info(f"Cross-tablet parallelism confirmed: {st['progress_completed']}/{st['progress_total']} "
                    f"sstables downloaded while a tablet was paused")

        # Release the paused tablet and let the restore finish.
        await asyncio.gather(*(manager.api.message_injection(s.ip_addr, "pause_tablet_restore") for s in servers))

        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done'), f"Restore failed: {status}"
        assert status['progress_completed'] == status['progress_total']

        await manager.api.quiesce_topology(servers[0].ip_addr)
        await check_mutation_replicas(cql, manager, servers, range(num_keys), topology, logger, ks, 'test')

@pytest.mark.requires_error_injection
async def test_restore_tablets_vs_migration(build_mode: str, manager: ScyllaClusterManager, object_storage):
    '''Check that restore handles tablets migrating around'''

    topology = topo(rf = 1, nodes = 2, racks = 1, dcs = 1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)

    await manager.disable_tablet_balancing()
    cql = manager.get_cql()

    num_keys = 10
    tablet_count=4
    tablet_count_for_restore=4

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))
        snap_name, sstables = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count_for_restore}, 'max_tablet_count': {tablet_count_for_restore}}};")

        s0_host_id = await manager.get_host_id(servers[0].server_id)
        s1_host_id = await manager.get_host_id(servers[1].server_id)
        tablet = (await get_all_tablet_replicas(manager, servers[0], ks, 'test'))[0]
        current = tablet.replicas[0]
        target = s1_host_id if current[0] == s0_host_id else s0_host_id
        await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, "block_tablet_streaming", False, parameters={'keyspace': ks, 'table': 'test'}) for s in servers])

        target_server = servers[1] if target == s1_host_id else servers[0]
        log = await manager.server_open_log(target_server.server_id)
        mark = await log.mark()

        migration_task = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, "test", current[0], current[1], target, 0, tablet.last_token))
        await log.wait_for("block_tablet_streaming: waiting", from_mark=mark, timeout=30)

        logger.info(f'Restore cluster via {servers[1].ip_addr}')
        manifests = [ f'{s.server_id}/{snap_name}/manifest.json' for s in servers ]
        tid = await manager.api.restore_tablets(servers[1].ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests)

        await asyncio.gather(*[manager.api.message_injection(s.ip_addr, f"block_tablet_streaming") for s in servers])

        status = await manager.api.wait_task(servers[1].ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done')

        await migration_task
        await manager.api.quiesce_topology(servers[1].ip_addr)
        await check_mutation_replicas(cql, manager, servers, range(num_keys), topology, logger, ks, 'test')


@pytest.mark.requires_error_injection
async def test_restore_tablets_download_failure(build_mode: str, manager: ScyllaClusterManager, object_storage):
    '''Check that failure to download an sstable propagates back to API'''

    topology = topo(rf = 1, nodes = 2, racks = 1, dcs = 1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)

    await manager.disable_tablet_balancing()
    cql = manager.get_cql()

    num_keys = 12
    tablet_count=4

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))
        snap_name, sstables = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))

    await manager.api.enable_injection(servers[1].ip_addr, "fail_download_sstable", one_shot=True)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}, 'max_tablet_count': {tablet_count}}};")

        logger.info(f'Restore cluster via {servers[0].ip_addr}')
        manifests = [ f'{s.server_id}/{snap_name}/manifest.json' for s in servers ]
        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert 'state' in status and status['state'] == 'failed'
        assert 'error' in status and 'Failing sstable download' in status['error']
        # Partial progress: some SSTables were downloaded before the failure
        assert status['progress_total'] > 0
        assert status['progress_completed'] < status['progress_total']


@pytest.mark.parametrize("stage", ['download', 'repair'])
@pytest.mark.requires_error_injection
async def test_restore_tablets_abort(build_mode: str, manager: ScyllaClusterManager, object_storage, stage):
    '''Verify that aborting a tablet restore task interrupts it without crashing the node.

    download: pause the restore inside download_sstable (after the sstables are opened, so the
    abort exercises the per-shard download abort sources), abort the restore task and wait (via a
    read barrier) for the session removal to reach every node, then release the pause. No download
    must have completed.

    repair: hold the tablets in the repair that follows their restore, and abort then. Every
    tablet must leave its transition. While the tablets are held, a second restore of the table
    asking for a different repair choice must be rejected rather than join this one.'''

    # A repair needs a second replica.
    topology = topo(rf = 1, nodes = 2, racks = 1, dcs = 1) if stage == 'download' else topo(rf = 2, nodes = 2, racks = 2, dcs = 1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)

    await manager.disable_tablet_balancing()
    cql = manager.get_cql()

    num_keys = 12
    tablet_count = 4

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))
        snap_name, sstables = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}, 'max_tablet_count': {tablet_count}}};")

        if stage == 'download':
            # Park every download inside download_sstable (after the sstables are opened),
            # so the abort below has to interrupt the object store reads themselves.
            pause = "pause_download_sstable"
        else:
            pause = "repair_shard_repair_task_impl_do_repair_ranges"
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, pause, one_shot=False) for s in servers))

        logger.info(f'Restore cluster via {servers[0].ip_addr}')
        manifests = [ f'{s.server_id}/{snap_name}/manifest.json' for s in servers ]
        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests)

        # Wait until the restore is parked on at least one node.
        enter_waiters = [asyncio.create_task(manager.api.wait_for_injection_enter(s.ip_addr, pause)) for s in servers]
        done, pending = await asyncio.wait(enter_waiters, timeout=60, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        assert done, f"Restore did not reach {pause} on any node"
        for t in done:
            t.result()

        if stage == 'repair':
            other = await manager.api.restore_tablets(servers[1].ip_addr, ks, 'test', snap_name, servers[0].datacenter,
                                                      object_storage.address, object_storage.bucket_name, manifests, repair='disabled')
            status = await manager.api.wait_task(servers[1].ip_addr, other)
            assert status is not None and status['state'] == 'failed', f'A restore with a different repair choice joined: {status}'
            assert 'already being restored with repair=full' in status['error'], f'Unexpected error: {status["error"]}'

        coordinator_log = await manager.server_open_log(servers[0].server_id)
        log_mark = await coordinator_log.mark()

        logger.info('Aborting restore task')
        await manager.api.abort_task(servers[0].ip_addr, tid)

        # Wait for the abort to delete the restore session before releasing the pause, so
        # the resumed downloads observe the closed session and abort their object store reads.
        await coordinator_log.wait_for("Aborted tablet restore for table_id", from_mark=log_mark)

        # The coordinator commits the session removal to group0, but the other nodes apply it
        # asynchronously. Issue a read barrier on the non-coordinator nodes so that, by the time
        # we release the pause, every node has applied the removal and armed its download abort.
        await asyncio.gather(*(read_barrier(manager.api, s.ip_addr) for s in servers[1:]))

        # Release the parked downloads; disabling also prevents any retry from re-parking.
        await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, pause) for s in servers))

        status = await asyncio.wait_for(manager.api.wait_task(servers[0].ip_addr, tid), timeout=60)
        assert status is not None and status['state'] == 'failed', f"Expected task to fail after abort, got: {status}"
        assert 'abort' in status['error'].lower(), f"Expected abort error, got: {status['error']}"
        logger.info(f'Restore task aborted as expected: {status["error"]}')

        if stage == 'download':
            # Every node had its session closed before the pause was released, so no download could
            # complete: none of the sstables must be marked as downloaded.
            dc = servers[0].datacenter
            rack = 'rack0'
            rows = list(await cql.run_async(f"SELECT downloaded FROM system_distributed.snapshot_sstables "
                                            f"WHERE snapshot_name = '{snap_name}' AND \"keyspace\" = '{ks}' AND \"table\" = 'test' "
                                            f"AND datacenter = '{dc}' AND rack = '{rack}'"))
            total = len(rows)
            downloaded = sum(1 for row in rows if row.downloaded)
            assert total > 0, "No sstables were recorded for the snapshot"
            assert downloaded == 0, f"Expected no downloads to complete after abort, but {downloaded} of {total} sstables were downloaded"
            return

        await wait_for_no_transitions(manager, cql, ks)
        assert not await repair_requests(manager, cql, servers[0], ks), 'The restore left repair requests behind'


# The tests below cover repairing each tablet after it is restored (SCYLLADB-1997).
# rf=2 across two racks: a repair needs a second replica to compare against.
restore_repair_topology = topo(rf = 2, nodes = 2, racks = 2, dcs = 1)
restore_repair_num_keys = 12
restore_repair_tablet_count = 4


async def backup_for_restore_repair(manager: ScyllaClusterManager, object_storage, topology=restore_repair_topology, extra_config=None,
                                    deleted_keys=()):
    servers, _ = await create_cluster(topology, manager, logger, object_storage, extra_config)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {restore_repair_tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(restore_repair_num_keys)))
        delete_stmt = cql.prepare(f"DELETE FROM {ks}.test WHERE pk = ?")
        delete_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(delete_stmt, (k,)) for k in deleted_keys))
        snap_name, _ = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))
    manifests = [f'{s.server_id}/{snap_name}/manifest.json' for s in servers]
    return servers, cql, snap_name, manifests


async def start_restore_for_repair(manager: ScyllaClusterManager, object_storage, servers, cql, ks, snap_name, manifests, repair=None):
    await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int );")
    return await manager.api.restore_tablets(servers[0].ip_addr, ks, 'test', snap_name, servers[0].datacenter,
                                             object_storage.address, object_storage.bucket_name, manifests, repair=repair)


async def repair_requests(manager: ScyllaClusterManager, cql, server, ks, cf='test'):
    """The repair requests on the tablets of ks.cf, as seen by `server`."""
    table_id = await manager.get_table_id(ks, cf)
    host = (await wait_for_cql_and_get_hosts(cql, [server], time.time() + 30))[0]
    # A tablet merge can store an empty task info, with request_type 'none'; it is no request.
    return {k: v for k, v in (await load_tablet_repair_task_infos(cql, host, table_id)).items() if v.request_type != 'none'}


async def grep_logs(manager: ScyllaClusterManager, servers, pattern):
    logs = await asyncio.gather(*(manager.server_open_log(s.server_id) for s in servers))
    matches = await asyncio.gather(*(log.grep(pattern) for log in logs))
    return [m for ms in matches for m in ms]


async def restore_repair_log(manager: ScyllaClusterManager, servers, ks, cf='test'):
    """The tablets of ks.cf the topology coordinator restored, repaired after restoring them, and
    failed to repair, from the coordinator's log; any node may have been the coordinator."""
    table_id = await manager.get_table_id(ks, cf)
    async def tablets(pattern):
        return {m[1].group(1) for m in await grep_logs(manager, servers, pattern)}
    restored = await tablets(rf'Restoring tablet={table_id}:(\d+) on')
    repaired = await tablets(rf'Repaired tablet {table_id}:(\d+) after restoring it')
    failed = await tablets(rf'Repair of tablet {table_id}:(\d+) after restoring it failed')
    return restored, repaired, failed


async def check_restored_data(cql, ks):
    restored = {x.pk: x.value for x in await cql.run_async(f"SELECT pk, value FROM {ks}.test;")}
    assert restored == {str(i): i for i in range(restore_repair_num_keys)}, f'Unexpected contents of {ks}.test after restore: {len(restored)} rows'


async def wait_for_all_tablets_downloaded(manager: ScyllaClusterManager, servers, cql, ks):
    """Wait until every tablet of ks.test has finished downloading: it is either in restore_repair,
    or waits in restore for room to repair. The coordinator logs the latter at debug level, so the
    caller sets raft_topology to debug before the restore."""
    table_id = await manager.get_table_id(ks, 'test')
    async def all_downloaded():
        # system.tablets lists a table's tablets in token order, so a row's index is its tablet id.
        rows = await tablet_stages(manager, cql, ks)
        repairing = {str(i) for i, r in enumerate(rows) if r.stage == 'restore_repair'}
        waiting = {m[1].group(1) for m in await grep_logs(manager, servers,
                   rf"Tablet {table_id}:(\d+) waits for its replicas' shards to have room")}
        return len(repairing | waiting) == len(rows) or None
    await wait_for(all_downloaded, time.time() + 60)


async def tablet_stages(manager: ScyllaClusterManager, cql, ks):
    """The stage and replicas of each tablet of ks.test."""
    table_id = await manager.get_table_id(ks, 'test')
    return await cql.run_async(f"SELECT last_token, stage, replicas FROM system.tablets WHERE table_id = {table_id}")


async def wait_for_no_transitions(manager: ScyllaClusterManager, cql, ks):
    table_id = await manager.get_table_id(ks, 'test')
    async def no_transitions():
        rows = await cql.run_async(f"SELECT transition FROM system.tablets WHERE table_id = {table_id}")
        return all(r.transition is None for r in rows) or None
    await wait_for(no_transitions, time.time() + 60)


@pytest.mark.requires_error_injection
async def test_restore_tablets_holds_tombstone_gc_until_repaired(manager: ScyllaClusterManager, object_storage):
    """A restored tablet purges no tombstone until its repair has finished: until then each replica
    holds only its own rack's backup, so a tombstone may shadow data that sits on another replica.
    The table's tombstone_gc mode 'immediate' would otherwise let compaction purge them at once."""
    deleted = {str(i) for i in range(0, restore_repair_num_keys, 2)}
    servers, cql, snap_name, manifests = await backup_for_restore_repair(manager, object_storage, deleted_keys=deleted)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {restore_repair_topology.rf}}}") as ks:
        hold = "repair_tablet_repair_task_impl_run"
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, hold, one_shot=False) for s in servers))
        await asyncio.gather(*(manager.api.set_logger_level(s.ip_addr, 'raft_topology', 'debug') for s in servers))
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tombstone_gc = {{'mode': 'immediate'}};")
        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, 'test', snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests)

        enter_waiters = [asyncio.create_task(manager.api.wait_for_injection_enter(s.ip_addr, hold)) for s in servers]
        done, pending = await asyncio.wait(enter_waiters, timeout=60, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        assert done, 'No tablet repair reached the hold point'
        for t in done:
            t.result()
        await wait_for_all_tablets_downloaded(manager, servers, cql, ks)

        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 30)
        async def compact_and_list_tombstoned_keys():
            await asyncio.gather(*(manager.api.keyspace_compaction(s.ip_addr, ks, 'test') for s in servers))
            result = {}
            for s, h in zip(servers, hosts):
                rows = await cql.run_async(f"SELECT pk, mutation_fragment_kind, metadata FROM MUTATION_FRAGMENTS({ks}.test)", host=h)
                result[s.server_id] = {r.pk for r in rows if r.mutation_fragment_kind == 'partition start'
                                       and json.loads(r.metadata).get('tombstone')}
            return result

        held = await compact_and_list_tombstoned_keys()
        assert all(keys == deleted for keys in held.values()), f'Tombstones were purged before the repair: {held}, expected {deleted}'

        await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, hold) for s in servers))
        status = await asyncio.wait_for(manager.api.wait_task(servers[0].ip_addr, tid), timeout=300)
        assert status is not None and status['state'] == 'done', f'Restore failed: {status}'
        await wait_for_no_transitions(manager, cql, ks)

        # The control: once the restore is over, the same compaction purges them.
        released = await compact_and_list_tombstoned_keys()
        assert all(not keys for keys in released.values()), f'Tombstones were not purged after the restore: {released}'

        rows = {x.pk: x.value for x in await cql.run_async(f"SELECT pk, value FROM {ks}.test;")}
        assert rows == {str(i): i for i in range(restore_repair_num_keys) if str(i) not in deleted}


async def test_restore_tablets_repair_disabled(build_mode: str, manager: ScyllaClusterManager, object_storage):
    """repair=disabled restores without repairing the tablets."""
    await do_test_restore_tablets(build_mode, manager, object_storage, restore_repair_topology, 1, 1, repair='disabled')


@pytest.mark.requires_error_injection
async def test_restore_tablets_repair_needs_feature(manager: ScyllaClusterManager, object_storage):
    """While the cluster does not support TABLET_RESTORE_REPAIR, the restore restores the data
    without repairing it, and then fails, saying that the table was not repaired."""
    suppress = {'error_injections_at_startup': [{'name': 'suppress_features', 'value': 'TABLET_RESTORE_REPAIR'}]}
    servers, cql, snap_name, manifests = await backup_for_restore_repair(manager, object_storage, extra_config=suppress)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {restore_repair_topology.rf}}}") as ks:
        tid = await start_restore_for_repair(manager, object_storage, servers, cql, ks, snap_name, manifests)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert status is not None and status['state'] == 'failed', f'A restore that could not repair did not fail: {status}'
        assert 'was restored, but not repaired: feature TABLET_RESTORE_REPAIR is not enabled' in status['error'], f'Unexpected error: {status["error"]}'

        restored, repaired, _ = await restore_repair_log(manager, servers, ks)
        assert restored, 'No tablet was restored'
        assert not repaired, f'A tablet was repaired: {repaired}'
        await check_restored_data(cql, ks)


@pytest.mark.requires_error_injection
async def test_restore_tablets_repair_failure(manager: ScyllaClusterManager, object_storage):
    """A failed repair leaves the tablet restored and fails the restore: the coordinator records
    the failure on the restore request, clears the transition, and leaves no repair request on
    the tablet."""
    servers, cql, snap_name, manifests = await backup_for_restore_repair(manager, object_storage)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {restore_repair_topology.rf}}}") as ks:
        # The coordinator sends the repair to one of the tablet's replicas, so arm it everywhere.
        fail = "repair_tablet_fail_on_rpc_call"
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, fail, one_shot=False) for s in servers))
        tid = await start_restore_for_repair(manager, object_storage, servers, cql, ks, snap_name, manifests)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert status is not None and status['state'] == 'failed', f'A failed repair did not fail the restore: {status}'
        assert 'was restored, but its repair failed' in status['error'], f'Unexpected error: {status["error"]}'

        restored, repaired, failed = await restore_repair_log(manager, servers, ks)
        assert restored and failed == restored, f'Not every repair failed: restored {restored}, failed {failed}'
        assert not repaired, f'A tablet was repaired although every repair failed: {repaired}'
        await wait_for_no_transitions(manager, cql, ks)
        assert not await repair_requests(manager, cql, servers[0], ks), 'A failed repair left a repair request'
        await check_restored_data(cql, ks)


@pytest.mark.requires_error_injection
async def test_restore_tablets_user_repair_during_restore(manager: ScyllaClusterManager, object_storage):
    """A user repair requested while the tablets are still downloading is accepted. It runs once
    the restore, with its own repair, is done, and its task completes."""
    servers, cql, snap_name, manifests = await backup_for_restore_repair(manager, object_storage)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {restore_repair_topology.rf}}}") as ks:
        hold = "pause_tablet_restore"
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, hold, one_shot=False) for s in servers))
        tid = await start_restore_for_repair(manager, object_storage, servers, cql, ks, snap_name, manifests)
        await asyncio.gather(*(manager.api.wait_for_injection_enter(s.ip_addr, hold) for s in servers))

        res = await manager.api.tablet_repair(servers[0].ip_addr, ks, 'test', 'all', await_completion=False)
        user_task = res['tablet_task_id']
        # Disabling the injection releases the parked downloads.
        await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, hold) for s in servers))

        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert status is not None and status['state'] == 'done', f'Restore failed: {status}'
        restored, repaired, _ = await restore_repair_log(manager, servers, ks)
        assert restored and repaired == restored, f'Not every tablet was repaired: restored {restored}, repaired {repaired}'

        user = await asyncio.wait_for(manager.api.wait_task(servers[0].ip_addr, user_task), timeout=60)
        assert user is not None and user['state'] == 'done', f'The user repair task did not complete: {user}'
        # The task's progress can lag behind its last tablet, so ask the coordinator instead.
        table_id = await manager.get_table_id(ks, 'test')
        user_repaired = {m[1].group(1) for m in await grep_logs(manager, servers,
                         rf'Finished tablet repair host=\S+ tablet={table_id}:(\d+) .* request_type=user_repair')}
        assert user_repaired == restored, f'Not every tablet was repaired by the user repair: restored {restored}, repaired {user_repaired}'
        assert not await repair_requests(manager, cql, servers[0], ks), 'Repair requests left behind'
        await check_restored_data(cql, ks)


@pytest.mark.requires_error_injection
async def test_restore_tablets_user_repair_during_restore_repair(manager: ScyllaClusterManager, object_storage):
    """A user repair requested while the restored tablets are being repaired is accepted, waits
    for the restore, and completes. The restore's repair task on the replica is internal, so the
    repair module does not list it as a user task, which is what Scylla Manager checks."""
    servers, cql, snap_name, manifests = await backup_for_restore_repair(manager, object_storage)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {restore_repair_topology.rf}}}") as ks:
        hold = "repair_shard_repair_task_impl_do_repair_ranges"
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, hold, one_shot=False) for s in servers))
        tid = await start_restore_for_repair(manager, object_storage, servers, cql, ks, snap_name, manifests)

        enter_waiters = [asyncio.create_task(manager.api.wait_for_injection_enter(s.ip_addr, hold)) for s in servers]
        done, pending = await asyncio.wait(enter_waiters, timeout=60, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        assert done, 'No tablet repair reached the hold point'
        for t in done:
            t.result()

        tm = TaskManagerClient(manager.api)
        # The tablet repair task names its keyspace, not its table.
        async def repair_tasks(internal):
            tasks = await asyncio.gather(*(tm.list_tasks(s.ip_addr, "repair", internal=internal, keyspace=ks) for s in servers))
            return [t for ts in tasks for t in ts]
        # The internal listing is the control: it shows that the held repair has a task to look for.
        assert await repair_tasks(internal=True), 'The held repair has no task in the repair module'
        user_tasks = await repair_tasks(internal=False)
        assert not user_tasks, f"The restore's repair is listed as a user task: {user_tasks}"

        res = await manager.api.tablet_repair(servers[0].ip_addr, ks, 'test', 'all', await_completion=False)
        user_task = res['tablet_task_id']
        await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, hold) for s in servers))

        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert status is not None and status['state'] == 'done', f'Restore failed: {status}'
        restored, repaired, _ = await restore_repair_log(manager, servers, ks)
        assert restored and repaired == restored, f'Not every tablet was repaired: restored {restored}, repaired {repaired}'

        user = await asyncio.wait_for(manager.api.wait_task(servers[0].ip_addr, user_task), timeout=60)
        assert user is not None and user['state'] == 'done', f'The user repair task did not complete: {user}'
        assert not await repair_requests(manager, cql, servers[0], ks), 'Repair requests left behind'
        await check_restored_data(cql, ks)


@pytest.mark.requires_error_injection
async def test_restore_tablets_repair_concurrency(manager: ScyllaClusterManager, object_storage):
    """A restored tablet enters restore_repair only while its replicas' shards have room under the
    per-shard streaming limits, so a restore does not repair every tablet at once. With the
    default limits, one tablet repair fits on a shard. Two nodes with two shards each can hold
    at most two of the four tablets in restore_repair."""
    servers, cql, snap_name, manifests = await backup_for_restore_repair(manager, object_storage)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {restore_repair_topology.rf}}}") as ks:
        hold = "repair_shard_repair_task_impl_do_repair_ranges"
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, hold, one_shot=False) for s in servers))
        # The coordinator logs a restored tablet that waits for room at debug level.
        await asyncio.gather(*(manager.api.set_logger_level(s.ip_addr, 'raft_topology', 'debug') for s in servers))
        tid = await start_restore_for_repair(manager, object_storage, servers, cql, ks, snap_name, manifests)

        enter_waiters = [asyncio.create_task(manager.api.wait_for_injection_enter(s.ip_addr, hold)) for s in servers]
        done, pending = await asyncio.wait(enter_waiters, timeout=60, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        assert done, 'No tablet repair reached the hold point'
        for t in done:
            t.result()

        # While the repairs are held, a tablet whose download finished waits for room.
        async def tablet_waiting():
            return await grep_logs(manager, servers, "waits for its replicas' shards to have room for its repair") or None
        await wait_for(tablet_waiting, time.time() + 60)
        rows = await tablet_stages(manager, cql, ks)
        repairing = [r for r in rows if r.stage == 'restore_repair']
        per_shard = Counter((h, shard) for r in repairing for h, shard in r.replicas)
        assert all(n == 1 for n in per_shard.values()), f'More than one restore repair on a shard: {per_shard}'
        assert len(repairing) < restore_repair_tablet_count, f'Every tablet entered restore_repair at once: {rows}'

        await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, hold) for s in servers))
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert status is not None and status['state'] == 'done', f'Restore failed: {status}'
        restored, repaired, _ = await restore_repair_log(manager, servers, ks)
        assert restored and repaired == restored, f'Not every tablet was repaired: restored {restored}, repaired {repaired}'


@pytest.mark.parametrize("repair", ['full', 'disabled'])
async def test_restore_tablets_repair_fixes_replicas(manager: ScyllaClusterManager, object_storage, repair):
    """The repair makes the restored replicas consistent. Each replica downloads only the
    sstables backed up in its own rack, so rows that one node missed before the backup are
    missing from its restored replica until the repair. repair=disabled is the control: the
    restored replica still misses them."""
    servers, _ = await create_cluster(restore_repair_topology, manager, logger, object_storage,
                                      extra_config={'hinted_handoff_enabled': False})
    cql = manager.get_cql()
    missed = [str(i) for i in range(restore_repair_num_keys, restore_repair_num_keys + 4)]
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {restore_repair_topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {restore_repair_tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(restore_repair_num_keys)))

        # servers[1] misses these writes, and with hinted handoff off nothing brings them to it.
        await manager.server_stop_gracefully(servers[1].server_id)
        insert_stmt.consistency_level = ConsistencyLevel.ONE
        await asyncio.gather(*(cql.run_async(insert_stmt, (pk, int(pk))) for pk in missed))
        await manager.server_start(servers[1].server_id)
        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        snap_name, _ = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))
    manifests = [f'{s.server_id}/{snap_name}/manifest.json' for s in servers]

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {restore_repair_topology.rf}}}") as ks:
        tid = await start_restore_for_repair(manager, object_storage, servers, cql, ks, snap_name, manifests, repair=repair)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert status is not None and status['state'] == 'done', f'Restore failed: {status}'

        # MUTATION_FRAGMENTS reads only the data of the node that coordinates the query.
        host = (await wait_for_cql_and_get_hosts(cql, [servers[1]], time.time() + 60))[0]
        rows = await cql.run_async(f"SELECT pk FROM MUTATION_FRAGMENTS({ks}.test)", host=host)
        local = {r.pk for r in rows}
        if repair == 'full':
            assert set(missed) <= local, f'The repair did not bring the missed rows to {servers[1].ip_addr}: missing {set(missed) - local}'
        else:
            assert not set(missed) & local, f'{servers[1].ip_addr} has rows it never received: {set(missed) & local}'


@pytest.mark.parametrize("repair", ['full', 'disabled'])
async def test_restore_tablets_resets_sstables_repaired_at(manager: ScyllaClusterManager, object_storage, repair):
    """The restore resets each tablet's sstables_repaired_at, so that nothing in the tablet counts as
    repaired. The backup is taken after an incremental repair, so the restored sstables carry a
    repaired_at that the target's sstables_repaired_at, which the truncate leaves in place, would
    otherwise cover. The next incremental repair must read them."""
    servers, _ = await create_cluster(restore_repair_topology, manager, logger, object_storage)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {restore_repair_topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {restore_repair_tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(restore_repair_num_keys)))
        await manager.api.tablet_repair(servers[0].ip_addr, ks, 'test', 'all', incremental_mode='incremental')

        table_id = await manager.get_table_id(ks, 'test')
        host = (await wait_for_cql_and_get_hosts(cql, [servers[0]], time.time() + 60))[0]
        async def repaired_at():
            return await load_tablet_sstables_repaired_at(manager, cql, servers[0], host, table_id)

        snap_name, _ = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))
        manifests = [f'{s.server_id}/{snap_name}/manifest.json' for s in servers]

        await cql.run_async(f"TRUNCATE {ks}.test")
        before = await repaired_at()
        assert before and all(v > 0 for v in before.values()), f'The truncated table has a tablet that was never repaired: {before}'

        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, 'test', snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests, repair=repair)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert status is not None and status['state'] == 'done', f'Restore failed: {status}'
        await check_restored_data(cql, ks)
        after = await repaired_at()
        assert after and all(v == 0 for v in after.values()), f'The restore left sstables_repaired_at set: {after}'

        read_before = sum(get_incremental_repair_sst_read_bytes(s) for s in servers)
        await manager.api.tablet_repair(servers[0].ip_addr, ks, 'test', 'all', incremental_mode='incremental')
        read_after = sum(get_incremental_repair_sst_read_bytes(s) for s in servers)
        assert read_after > read_before, 'The incremental repair after the restore skipped the restored sstables as repaired'


@pytest.mark.requires_error_injection
async def test_restore_tablets_repair_with_dead_node(manager: ScyllaClusterManager, object_storage):
    """A node that dies while the restored tablets are being repaired fails the repair of its
    tablets, and the restore fails rather than waiting for the node."""
    # Three nodes, so that group0 keeps its majority with one of them down.
    topology = topo(rf = 2, nodes = 3, racks = 2, dcs = 1)
    servers, cql, snap_name, manifests = await backup_for_restore_repair(manager, object_storage, topology=topology)
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        # Held before the repair contacts any peer, so no repair can finish before the node dies.
        hold = "repair_tablet_repair_task_impl_run"
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, hold, one_shot=False) for s in servers))
        await asyncio.gather(*(manager.api.set_logger_level(s.ip_addr, 'raft_topology', 'debug') for s in servers))
        tid = await start_restore_for_repair(manager, object_storage, servers, cql, ks, snap_name, manifests)

        enter_waiters = [asyncio.create_task(manager.api.wait_for_injection_enter(s.ip_addr, hold)) for s in servers]
        done, pending = await asyncio.wait(enter_waiters, timeout=60, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        assert done, 'No tablet repair reached the hold point'
        for t in done:
            t.result()

        # Every tablet must have finished downloading, or losing the node fails its download
        # rather than its repair.
        await wait_for_all_tablets_downloaded(manager, servers, cql, ks)

        # servers[1] is alone in its rack, so with rf=2 it is a replica of every tablet.
        victim = servers[1]
        alive = [servers[0], servers[2]]
        await manager.server_stop(victim.server_id, convict=True)
        await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, hold) for s in alive))

        status = await asyncio.wait_for(manager.api.wait_task(servers[0].ip_addr, tid), timeout=300)
        assert status is not None and status['state'] == 'failed', f'The restore did not fail without the dead node: {status}'

        restored, repaired, failed = await restore_repair_log(manager, servers, ks)
        assert failed, 'No repair failed although a replica died'
        assert repaired | failed <= restored, f'A tablet was repaired without being restored: restored {restored}, repaired {repaired}, failed {failed}'
        assert not await repair_requests(manager, cql, servers[0], ks), 'Repair requests left behind'


@pytest.mark.parametrize("repair", [False, True])
@pytest.mark.parametrize("target", ['coordinator', 'replica', 'api'])
@pytest.mark.requires_error_injection
async def test_restore_tablets_node_loss_resiliency(build_mode: str, manager: ScyllaClusterManager, object_storage, target, repair):
    '''Check how restore handler node loss in the middle of operation'''

    topology = topo(rf = 2, nodes = 4, racks = 2, dcs = 1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)
    log = await manager.server_open_log(servers[0].server_id)
    await log.wait_for("raft_topology - start topology coordinator fiber", timeout=10)

    await manager.disable_tablet_balancing()
    cql = manager.get_cql()

    num_keys = 24
    tablet_count=8

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))
        snap_name, sstables = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}, 'max_tablet_count': {tablet_count}}};")

        await manager.api.enable_injection(servers[2].ip_addr, "pause_tablet_restore", one_shot=True)

        manifests = [ f'{s.server_id}/{snap_name}/manifest.json' for s in servers ]
        tid = await manager.api.restore_tablets(servers[1].ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests, repair='full' if repair else 'disabled')
        await manager.api.wait_for_injection_enter(servers[2].ip_addr, "pause_tablet_restore")
        timeout = 300 if repair else 60

        if target == 'api':
            await manager.server_stop(servers[1].server_id, convict=True)
            with pytest.raises(aiohttp.client_exceptions.ClientConnectorError):
                await manager.api.wait_task(servers[1].ip_addr, tid)
            # The restore is still in flight on the coordinator. Re-issue it from
            # another node, which should join the in-flight restore rather than
            # fail or duplicate it. Release the pause and just make sure it finishes.
            tid = await manager.api.restore_tablets(servers[3].ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests, repair='full' if repair else 'disabled')
            await manager.api.message_injection(servers[2].ip_addr, "pause_tablet_restore")
            await asyncio.wait_for(manager.api.wait_task(servers[3].ip_addr, tid), timeout=timeout)
        else:
            if target == 'coordinator':
                await manager.server_stop(servers[0].server_id, convict=True)
                await manager.api.message_injection(servers[2].ip_addr, "pause_tablet_restore")
            elif target == 'replica':
                await manager.server_stop(servers[2].server_id, convict=True)

            # Sometimes killing nodes manage to restore tablets before being killed
            # So the best thing to do is to make sure restore task finishes at all
            await asyncio.wait_for(manager.api.wait_task(servers[1].ip_addr, tid), timeout=timeout)


@pytest.mark.parametrize("target", ['replica', 'coordinator'])
@pytest.mark.requires_error_injection
async def test_restore_tablets_unresponsive_replica(build_mode: str, manager: ScyllaClusterManager, object_storage, target):
    '''A node which stops serving requests without dropping its connections never answers a
    restore RPC sent to it afterwards, and the verb has no timeout, so such a restore used to
    stay in flight forever. Check that it fails instead, both the restore in progress when the
    node goes away and the one retried afterwards.

    The node is paused, not killed: killing it closes its sockets, so the RPCs fail on their
    own. With rf=1 the tablets it owns have no other replica, so their restore cannot succeed
    and the request has nothing left to wait for.'''

    topology = topo(rf = 1, nodes = 3, racks = 1, dcs = 1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)
    log = await manager.server_open_log(servers[0].server_id)
    await log.wait_for("raft_topology - start topology coordinator fiber", timeout=10)

    await manager.disable_tablet_balancing()
    cql = manager.get_cql()

    tablet_count = 4
    # servers[0] drives the topology coordinator, so losing it also exercises coordinator failover.
    victim = servers[0] if target == 'coordinator' else servers[2]
    survivors = [s for s in servers if s != victim]
    api = servers[1]

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        snap_name, manifests = await populate_and_backup(manager, cql, servers, object_storage, ks, 'test',
                                                         f"WITH tablets = {{'min_tablet_count': {tablet_count}}}", 12)

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}, 'max_tablet_count': {tablet_count}}};")

        await manager.api.enable_injection(victim.ip_addr, "pause_tablet_restore", one_shot=True)
        # This test is about the restore itself losing a node, so leave the repair out.
        tid = await manager.api.restore_tablets(api.ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests, repair='disabled')
        await manager.api.wait_for_injection_enter(victim.ip_addr, "pause_tablet_restore")

        await manager.server_pause(victim.server_id)
        # Skip the failure detector's delay, the same way server_stop(convict=True) does.
        await asyncio.gather(*(manager.api.convict(s.ip_addr, host_ids[victim.server_id]) for s in survivors))

        status = await asyncio.wait_for(manager.api.wait_task(api.ip_addr, tid), timeout=60)
        assert status['state'] == 'failed', f"restore should have failed after losing the only replica of a tablet: {status}"

        # The tablets of the paused node still have it as their only replica, so this restore
        # fails too. What matters is that it fails rather than waiting for an answer forever.
        tid = await manager.api.restore_tablets(api.ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests, repair='disabled')
        status = await asyncio.wait_for(manager.api.wait_task(api.ip_addr, tid), timeout=60)
        assert status['state'] == 'failed', f"restore of a tablet whose only replica is down should have failed: {status}"

        await manager.server_unpause(victim.server_id)


@pytest.mark.requires_error_injection
async def test_restore_tablets_duplicate_after_failed_api_node(build_mode: str, manager: ScyllaClusterManager, object_storage):
    '''Check that a new restore request does not hang after a previous restore failed due to API node loss,
    and that a subsequent restore of the same table after a *successful* one is actually executed rather than
    silently skipped.'''

    topology = topo(rf = 2, nodes = 4, racks = 2, dcs = 1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)
    log = await manager.server_open_log(servers[0].server_id)
    await log.wait_for("raft_topology - start topology coordinator fiber", timeout=10)

    await manager.disable_tablet_balancing()
    cql = manager.get_cql()

    num_keys = 24
    tablet_count=8

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))
        snap_name, sstables = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}, 'max_tablet_count': {tablet_count}}};")

        await manager.api.enable_injection(servers[1].ip_addr, "pause_tablet_restore", one_shot=True)

        manifests = [ f'{s.server_id}/{snap_name}/manifest.json' for s in servers ]
        # This test is about the restore itself losing a node, so leave the repair out.
        tid = await manager.api.restore_tablets(servers[1].ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests, repair='disabled')
        await manager.api.wait_for_injection_enter(servers[1].ip_addr, "pause_tablet_restore")

        await manager.server_stop(servers[1].server_id, convict=True)
        with pytest.raises(aiohttp.client_exceptions.ClientConnectorError):
            await manager.api.wait_task(servers[1].ip_addr, tid)

        # The task of the failed restore died with servers[1], so wait for the restore request itself to
        # finish: a new request for the same table issued before that would join it instead of starting anew.
        # The topology coordinator does not have to stay on servers[0] (a stalled leader is replaced), so read
        # the request state from group0 rather than looking for the coordinator's log messages on one node.
        # A node that is behind on group0 shows the request missing or not done yet, never done too early.
        table_id = (await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = 'test'"))[0].id

        async def failed_restore_done():
            rows = await cql.run_async(f"SELECT done, error FROM system.topology_requests WHERE restore_table_id = {table_id} ALLOW FILTERING")
            return rows if rows and all(r.done for r in rows) else None
        requests = await wait_for(failed_restore_done, deadline=time.time() + 60)
        assert len(requests) == 1 and requests[0].error, f"the restore should have failed after the loss of servers[1]: {requests}"

        tid = await manager.api.restore_tablets(servers[3].ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests, repair='disabled')
        await asyncio.wait_for(manager.api.wait_task(servers[3].ip_addr, tid), timeout=60)

        # The previous restore succeeded. Issue one more restore of the same table/tablets (same gid) and make
        # sure it actually runs the restore action instead of being silently skipped. Only the topology
        # coordinator logs it, and which server that is is known only once the restore is done, so mark
        # the log of every live server now and look in the coordinator's log afterwards.
        logs = {s.server_id: await manager.server_open_log(s.server_id) for s in (servers[0], servers[2], servers[3])}
        marks = {server_id: await server_log.mark() for server_id, server_log in logs.items()}
        tid = await manager.api.restore_tablets(servers[2].ip_addr, ks, 'test', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests, repair='disabled')
        await asyncio.wait_for(manager.api.wait_task(servers[2].ip_addr, tid), timeout=60)
        coordinator = await manager.find_server_by_host_id(servers, await get_topology_coordinator(manager))
        restored = await logs[coordinator.server_id].grep("Restoring tablet=", from_mark=marks[coordinator.server_id])
        assert len(restored) > 0, "Restore was skipped: coordinator reused stale _tablets state and did not restore any tablet"


@pytest.mark.parametrize(("min_tablet_count_before_backup", "max_tablet_count_before_backup", "min_tablet_count_before_restore", "max_tablet_count_before_restore"), [
    (1, 1, 2, 2),
    (4, 4, 2, 2),
])
async def test_restore_tablets_with_different_tablet_hints(build_mode: str, manager: ScyllaClusterManager, object_storage,
                                                           min_tablet_count_before_backup, max_tablet_count_before_backup,
                                                           min_tablet_count_before_restore, max_tablet_count_before_restore):
    '''This test checks:
    1. That restore with tablets works when the tablet count changes between backup and restore (currently by
    altering the table with tablets hints set to the tablet count from the backup manifest).
    2. The restore code is well equipped to handle potential shards not owning any tablets, or nodes not owning any tablets,
    thus verifying that the tablet count written in the manifest is calculated correctly and that restore code
    can handle tablet counts of 0'''

    topology = topo(rf = 1, nodes = 3, racks = 1, dcs = 1)

    # Resize finalization in this flow waits for the periodic tablet load stats refresh.
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage,
                                             extra_config={'tablet_load_stats_refresh_interval_in_seconds': 1})

    cql = manager.get_cql()

    # We need enough keys to have a high probability of spanning keys all over the tablet ranges.
    # The SSTable downloading code will throw sstables_partially_contained unless the restoring code
    # correctly sets the tablet hints to what was originally populated in the backup manifest.
    num_keys = 1000

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {min_tablet_count_before_backup}, 'max_tablet_count': {max_tablet_count_before_backup}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))
        snap_name,_ = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {min_tablet_count_before_restore}, 'max_tablet_count': {max_tablet_count_before_restore}}};")

        logger.info(f'Restore cluster via {servers[1].ip_addr}')
        manifests = [ f'{s.server_id}/{snap_name}/manifest.json' for s in servers ]
        tid = await manager.api.restore_tablets(servers[1].ip_addr, ks, 'test', snap_name, servers[0].datacenter,object_storage.address, object_storage.bucket_name, manifests)
        status = await manager.api.wait_task(servers[1].ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done')

        await manager.api.quiesce_topology(servers[1].ip_addr)
        await check_mutation_replicas(cql, manager, servers, range(num_keys), topology, logger, ks, 'test')

        # Verify that restore altered the table back with the tablet hints set before restore started
        desc = (await cql.run_async(f"DESC TABLE {ks}.test"))[0].create_statement
        assert f"'min_tablet_count': '{min_tablet_count_before_restore}'" in desc, f"Expected min_tablet_count={min_tablet_count_before_restore} in: {desc}"
        assert f"'max_tablet_count': '{max_tablet_count_before_restore}'" in desc, f"Expected max_tablet_count={max_tablet_count_before_restore} in: {desc}"


@pytest.mark.requires_error_injection
async def test_restore_tablets_hints_survive_node_loss(build_mode: str, manager: ScyllaClusterManager, object_storage):
    '''Check that the tablet hints configured on the table before restore survive the
    loss of the node driving the restore.

    During tablet-aware restore, the table's tablet hints are pinned to the tablet
    count from the backup manifest and altered back to their pre-restore values once
    the restore is done. The pre-restore hints must be persisted before the pinning
    so that they survive node crashes during restore.'''

    topology = topo(rf = 2, nodes = 4, racks = 2, dcs = 1)
    # Resize finalization in this flow waits for the periodic tablet load stats refresh.
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage,
                                             extra_config={'tablet_load_stats_refresh_interval_in_seconds': 1})
    log = await manager.server_open_log(servers[0].server_id)
    await log.wait_for("raft_topology - start topology coordinator fiber", timeout=10)

    cql = manager.get_cql()

    num_keys = 24
    backup_tablet_count = 8
    min_tablet_count_before_restore = 2
    max_tablet_count_before_restore = 2

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {backup_tablet_count}}};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))
        snap_name, _ = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {min_tablet_count_before_restore}, 'max_tablet_count': {max_tablet_count_before_restore}}};")

        await manager.api.enable_injection(servers[2].ip_addr, "pause_tablet_restore", one_shot=True)

        manifests = [ f'{s.server_id}/{snap_name}/manifest.json' for s in servers ]
        # This test is about the restore itself losing a node, so leave the repair out.
        tid = await manager.api.restore_tablets(servers[1].ip_addr, ks, 'test', snap_name, servers[1].datacenter, object_storage.address, object_storage.bucket_name, manifests, repair='disabled')
        await manager.api.wait_for_injection_enter(servers[2].ip_addr, "pause_tablet_restore", deadline=time.time() + 120)

        await manager.server_stop(servers[1].server_id, convict=True)
        with pytest.raises(aiohttp.client_exceptions.ClientConnectorError):
            await manager.api.wait_task(servers[1].ip_addr, tid)

        tid = await manager.api.restore_tablets(servers[3].ip_addr, ks, 'test', snap_name, servers[3].datacenter, object_storage.address, object_storage.bucket_name, manifests, repair='disabled')
        await manager.api.message_injection(servers[2].ip_addr, "pause_tablet_restore")
        status = await asyncio.wait_for(manager.api.wait_task(servers[3].ip_addr, tid), timeout=120)
        logger.info(f'Re-issued restore finished with: {status}')

        host3 = (await wait_for_cql_and_get_hosts(cql, [servers[3]], time.time() + 60))[0]
        desc = (await cql.run_async(f"DESC TABLE {ks}.test", host=host3))[0].create_statement
        assert f"'min_tablet_count': '{min_tablet_count_before_restore}'" in desc, f"Expected min_tablet_count={min_tablet_count_before_restore} in: {desc}"
        assert f"'max_tablet_count': '{max_tablet_count_before_restore}'" in desc, f"Expected max_tablet_count={max_tablet_count_before_restore} in: {desc}"


async def test_restore_tablets_leaves_a_hintless_table_resizable(build_mode: str, manager: ScyllaClusterManager,
                                                                 object_storage):
    # Three nodes because a tablet-aware restore writes system_distributed.snapshot_sstables at
    # EACH_QUORUM, which a single node cannot satisfy.
    topology = topo(rf = 1, nodes = 3, racks = 1, dcs = 1)

    # A small target tablet size, so the restored rows in one tablet are well past the
    # 2 * target the balancer splits at.
    servers, _ = await create_cluster(topology, manager, logger, object_storage,
                                     extra_config={'tablet_load_stats_refresh_interval_in_seconds': 1},
                                     extra_cmdline=['--target-tablet-size-in-bytes', '1024',
                                                    '--logger-log-level', 'load_balancer=debug'])
    cql = manager.get_cql()
    replication = f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}"
    num_keys = 1000

    async with new_test_keyspace(manager, replication) as src_ks:
        # Back the table up at one tablet, which is what the restore pins the destination to.
        snap_name, manifests = await populate_and_backup(manager, cql, servers, object_storage, src_ks, 'test',
                                                         "WITH tablets = {'min_tablet_count': 1, 'max_tablet_count': 1}",
                                                         num_keys)

    async with new_test_keyspace(manager, replication) as ks:
        # The destination declares no tablet hints of its own - the ordinary case for a user table.
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int );")

        logger.info(f'Restore cluster via {servers[0].ip_addr}')
        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, 'test', snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done')

        # Give the balancer the on-disk sizes it decides resizes on.
        await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
        await asyncio.gather(*(manager.api.keyspace_compaction(s.ip_addr, ks, 'test') for s in servers))

        async def split():
            return True if await get_tablet_count(manager, servers[0], ks, 'test') > 1 else None
        await wait_for(split, time.time() + 120,
                       label="the balancer to split the restored table away from 1 tablet")

        # ... and the hints the restore put back must be the ones the table declared, i.e. none.
        desc = (await cql.run_async(f"DESC TABLE {ks}.test"))[0].create_statement
        assert 'min_tablet_count' not in desc, f"Expected no min_tablet_count in: {desc}"
        assert 'max_tablet_count' not in desc, f"Expected no max_tablet_count in: {desc}"


def layout_tombstones(scylla_path: str, workdir: str, table_dir: str) -> tuple[int, int]:
    """The tombstones in the table's sstables and how many of them `scylla sstable layout` reports as
    expired, which it decides from the repair history in system.tablets the way compaction does."""
    res = subprocess.run(
        [scylla_path, "sstable", "layout", "--scylla-yaml-file", os.path.join(workdir, "conf", "scylla.yaml"),
         "--output-format", "json", "--columns", "tombstones,expired", table_dir],
        text=True, capture_output=True, check=True)
    sstables = [sst for group in json.loads(res.stdout)["compaction_groups"]
                for bucket in group["buckets"] for sst in bucket["sstables"]]
    return sum(sst["tombstones"] for sst in sstables), sum(sst["expired"] for sst in sstables)


@pytest.mark.parametrize("target", ["truncated", "populated"])
async def test_restore_tablets_clears_repair_time(manager: ScyllaClusterManager, object_storage, target):
    """The restore clears each tablet's repair_time, in system.tablets and in the in-memory repair
    history, so that tombstone GC does not purge a restored tombstone before a repair has compared
    the replicas. The restored data was never seen by the target's last repair, which is what
    repair_time stands for, yet a truncate leaves the column in place and the restore transition
    loads it back; a target that was never truncated keeps the in-memory history as well.
    Refs https://scylladb.atlassian.net/browse/SCYLLADB-6550

    The truncated target is the documented procedure: the backed up table itself, repaired, then
    truncated. The populated target is a second repaired table holding data of its own, which
    keeps the in-memory history the truncate would have dropped. Both are repaired after the
    tombstones were written, under tombstone_gc = repair with no propagation delay, so the old
    repair_time alone lets a major compaction purge every restored tombstone. The compaction runs
    after the restore, when both the column and the in-memory history must be gone.

    Two nodes are needed: a tablet repair with no peer to repair with is skipped and records no
    repair time."""
    topology = topo(rf=2, nodes=2, racks=2, dcs=1)
    # A repair records the time of its hints and batchlog flush as the repair time, and reuses one
    # flush for a minute by default, so repeating a repair would not move the repair time past the
    # tombstones' deletion time. Every repair gets its own flush instead.
    servers, _ = await create_cluster(topology, manager, logger, object_storage,
                                      extra_config={'repair_hints_batchlog_flush_cache_time_in_ms': 0})
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers[:1], time.time() + 60)

    num_keys = 32
    deleted_keys = 8
    tablet_count = 4
    table_opts = ("WITH tombstone_gc = {'mode': 'repair', 'propagation_delay_in_seconds': '0'}"
                  f" AND tablets = {{'min_tablet_count': {tablet_count}}}")
    dst_cf = 'test' if target == 'truncated' else 'test_target'

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int ) {table_opts};")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        delete_stmt = cql.prepare(f"DELETE FROM {ks}.test WHERE pk = ?")
        delete_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))
        await asyncio.gather(*(cql.run_async(delete_stmt, (str(i),)) for i in range(deleted_keys)))
        expected = {str(i) for i in range(deleted_keys, num_keys)}

        if target == 'populated':
            await cql.run_async(f"CREATE TABLE {ks}.{dst_cf} ( pk text primary key, value int ) {table_opts};")
            own_stmt = cql.prepare(f"INSERT INTO {ks}.{dst_cf} (pk, value) VALUES (?, ?)")
            own_stmt.consistency_level = ConsistencyLevel.ALL
            await asyncio.gather(*(cql.run_async(own_stmt, (f'own{i}', i)) for i in range(num_keys)))
            expected |= {f'own{i}' for i in range(num_keys)}

        snap_name, _ = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))
        manifests = [f'{s.server_id}/{snap_name}/manifest.json' for s in servers]

        # The layout tool reads the repair history from system.tablets on disk, so the system tables
        # are flushed before each run and nothing may compact them, or the test tables, from under it.
        for s in servers:
            for keyspace in (ks, "system", "system_schema"):
                await manager.api.disable_autocompaction(s.ip_addr, keyspace)

        async def layout(s, cf):
            await manager.api.flush_keyspace(s.ip_addr, "system")
            scylla_path = await manager.server_get_exe(s.server_id)
            workdir = await manager.server_get_workdir(s.server_id)
            table_dir = glob.glob(os.path.join(workdir, "data", ks, f"{cf}-*"))[0]
            return layout_tombstones(scylla_path, workdir, table_dir)

        # The repair time and a tombstone's deletion time are compared in whole seconds, so a repair
        # started in the second the deletes were written in does not cover them. Repair until every
        # tombstone counts as expired under the repair time: that is the premise of the test, the
        # old repair time alone purging all of them. The target is repaired after the backed up
        # table, so its repair time is no earlier.
        async def repair_covers_tombstones():
            await manager.api.tablet_repair(servers[0].ip_addr, ks, 'test', 'all')
            if dst_cf != 'test':
                await manager.api.tablet_repair(servers[0].ip_addr, ks, dst_cf, 'all')
            tombstones, expired = await layout(servers[0], 'test')
            assert tombstones == deleted_keys, f'{servers[0].ip_addr} lost tombstones before the backup was restored: {tombstones} of {deleted_keys}'
            return expired == deleted_keys or None
        await wait_for(repair_covers_tombstones, time.time() + 60)

        table_id = (await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{dst_cf}'"))[0].id
        before = await load_tablet_repair_time(cql, hosts, table_id)
        assert before and all(v is not None for v in before.values()), f'The repair left a tablet without repair_time: {before}'

        if target == 'truncated':
            await cql.run_async(f"TRUNCATE {ks}.{dst_cf}")
            assert await load_tablet_repair_time(cql, hosts, table_id) == before, 'The truncate changed repair_time'

        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, dst_cf, snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert status is not None and status['state'] == 'done', f'Restore failed: {status}'

        after = await load_tablet_repair_time(cql, hosts, table_id)
        assert after.keys() == before.keys() and all(v is None for v in after.values()), f'The restore left repair_time set: {after}'
        restored = {x.pk for x in await cql.run_async(f"SELECT pk FROM {ks}.{dst_cf};")}
        assert restored == expected, f'Unexpected contents of {ks}.{dst_cf} after restore: {sorted(restored)}'

        # With the old repair_time every restored tombstone is older than the last repair and a
        # major compaction purges it.
        for s in servers:
            await manager.api.keyspace_compaction(s.ip_addr, ks, dst_cf)
            tombstones, _ = await layout(s, dst_cf)
            assert tombstones == deleted_keys, f'{s.ip_addr} purged restored tombstones before a repair: {tombstones} of {deleted_keys} left'


async def test_restore_tablets_drops_repair_history_of_former_replica(manager: ScyllaClusterManager, object_storage):
    """A node that held tablets of the target when it was repaired, and holds none when it is
    restored, keeps the old repair time in its in-memory history: the restore reaches only the
    current replicas, and moving a tablet away does not drop its range. Every node must drop the
    history when it loads the restore transition, or a tablet that moves back to that node before
    the next repair has its restored tombstones purged there by a major compaction.
    Refs https://scylladb.atlassian.net/browse/SCYLLADB-6550

    The two nodes of rack0 trade the target's tablets: the former replica holds all of them when
    they are repaired, gives them up before the restore and takes them back after it, so it then
    holds every restored tombstone."""
    topology = topo(rf=2, nodes=3, racks=2, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage,
                                      extra_config={'repair_hints_batchlog_flush_cache_time_in_ms': 0})
    await manager.api.disable_tablet_balancing(servers[0].ip_addr)
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    # create_cluster puts nodes 0 and 2 in rack0 and node 1 in rack1, which holds a replica of every tablet.
    former, other, full = servers[0], servers[2], servers[1]
    former_id = await manager.get_host_id(former.server_id)
    other_id = await manager.get_host_id(other.server_id)

    num_keys = 32
    deleted_keys = 8
    table_opts = ("WITH tombstone_gc = {'mode': 'repair', 'propagation_delay_in_seconds': '0'}"
                  " AND tablets = {'min_tablet_count': 4}")

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as ks:
        for cf, prefix in (('test', ''), ('test_target', 'own')):
            await cql.run_async(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int ) {table_opts};")
            insert_stmt = cql.prepare(f"INSERT INTO {ks}.{cf} (pk, value) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.ALL
            await asyncio.gather(*(cql.run_async(insert_stmt, (f'{prefix}{i}', i)) for i in range(num_keys)))
        delete_stmt = cql.prepare(f"DELETE FROM {ks}.test WHERE pk = ?")
        delete_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(delete_stmt, (str(i),)) for i in range(deleted_keys)))

        snap_name, _ = await take_snapshot(ks, servers, manager, logger)
        await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, 'test', object_storage, manager, logger) for s in servers))
        manifests = [f'{s.server_id}/{snap_name}/manifest.json' for s in servers]

        for s in servers:
            for keyspace in (ks, "system", "system_schema"):
                await manager.api.disable_autocompaction(s.ip_addr, keyspace)

        async def layout(s, cf):
            await manager.api.flush_keyspace(s.ip_addr, "system")
            scylla_path = await manager.server_get_exe(s.server_id)
            workdir = await manager.server_get_workdir(s.server_id)
            table_dir = glob.glob(os.path.join(workdir, "data", ks, f"{cf}-*"))[0]
            return layout_tombstones(scylla_path, workdir, table_dir)

        async def move_rack0_replicas(src_id, dst_id):
            for tablet in await get_all_tablet_replicas(manager, full, ks, 'test_target'):
                for host, shard in tablet.replicas:
                    if host == src_id:
                        await manager.api.move_tablet(full.ip_addr, ks, 'test_target', host, shard, dst_id, 0, tablet.last_token)

        await move_rack0_replicas(other_id, former_id)

        # As in test_restore_tablets_clears_repair_time: repair until the repair time covers every tombstone.
        async def repair_covers_tombstones():
            await manager.api.tablet_repair(full.ip_addr, ks, 'test', 'all')
            await manager.api.tablet_repair(full.ip_addr, ks, 'test_target', 'all')
            tombstones, expired = await layout(full, 'test')
            assert tombstones == deleted_keys, f'{full.ip_addr} lost tombstones before the backup was restored: {tombstones} of {deleted_keys}'
            return expired == deleted_keys or None
        await wait_for(repair_covers_tombstones, time.time() + 60)

        await move_rack0_replicas(former_id, other_id)
        assert all(host != former_id for t in await get_all_tablet_replicas(manager, full, ks, 'test_target') for host, _ in t.replicas)

        tid = await manager.api.restore_tablets(full.ip_addr, ks, 'test_target', snap_name, full.datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests)
        status = await manager.api.wait_task(full.ip_addr, tid)
        assert status is not None and status['state'] == 'done', f'Restore failed: {status}'

        await move_rack0_replicas(other_id, former_id)
        await manager.api.keyspace_compaction(former.ip_addr, ks, 'test_target')
        tombstones, _ = await layout(former, 'test_target')
        assert tombstones == deleted_keys, f'{former.ip_addr} purged restored tombstones before a repair: {tombstones} of {deleted_keys} left'


# The keyspace and table parameters of both restore APIs name the destination, while the source is
# addressed by the bucket prefix together with the sstable list (plain restore) or by the manifests
# (tablet-aware restore). Nothing ties the two together, so a backup can be restored under a
# different name. The tests below cover that, including the case that motivates it: restoring a
# snapshot into a temporary table to cherry-pick rows that were deleted by accident, which is
# worthless unless the live table stays untouched.
# Refs https://scylladb.atlassian.net/browse/SCYLLADB-3739

RF_1 = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}"
TABLETS_4 = "WITH tablets = {'min_tablet_count': 4}"
NO_TABLETS = "AND tablets = {'enabled': false}"

@dataclass
class restore_target:
    '''A source and a destination for a restore of one table into a differently named one.

    The ks_opts are appended to the keyspace CREATE statement of the respective side and the
    cf_opts to its table's. extra_col names an int column the destination declares on top of the
    backed up ones, which the sstables do not carry and which therefore stays null.'''
    name: str
    src_ks_opts: str = ''
    src_cf_opts: str = TABLETS_4
    dst_ks_opts: str = ''
    dst_cf_opts: str = TABLETS_4
    extra_col: str = ''

RESTORE_TARGETS = [
    restore_target('same_schema'),
    restore_target('extra_column', extra_col='extra'),
    # A backup of a tablet-based table carries a tablet count and a tablet id per sstable, but this
    # restore streams the mutations through the write path, so the tablet layout the backup came
    # from does not matter and the data lands in the table in either direction
    restore_target('tablets_to_vnodes', dst_ks_opts=NO_TABLETS, dst_cf_opts=''),
    restore_target('vnodes_to_tablets', src_ks_opts=NO_TABLETS, src_cf_opts=''),
]

@pytest.mark.parametrize("target", RESTORE_TARGETS, ids=lambda t: t.name)
async def test_restore_into_renamed_target(manager: ScyllaClusterManager, object_storage, target):
    '''Check that a backup of one keyspace:table can be restored into another one'''

    objconf = object_storage.create_endpoint_conf()
    cfg = {'object_storage_endpoints': objconf, 'task_ttl_in_seconds': 300}
    cmd = ['--logger-log-level', 'sstables_loader=debug:sstable_directory=trace:snapshots=trace:s3=debug:sstable=debug:api=info']
    server = await manager.server_add(config=cfg, cmdline=cmd)

    cql = manager.get_cql()

    cols = 'name text primary key, value text'
    rows = {'0': 'zero', '1': 'one', '2': 'two'}

    async with new_test_keyspace(manager, f'{RF_1} {target.src_ks_opts}') as src_ks:
        await cql.run_async(f"CREATE TABLE {src_ks}.cf1 ( {cols} ) {target.src_cf_opts};")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {src_ks}.cf1 ( name, value ) VALUES ('{name}', '{value}');") for name, value in rows.items()))

        snap_name, toc_names = await take_snapshot_on_one_server(src_ks, server, manager, logger)
        prefix = f'cf1/{snap_name}'
        await do_backup(server, snap_name, prefix, src_ks, 'cf1', object_storage, manager, logger)

        # The destination differs from the source in both the keyspace and the table name
        async with new_test_keyspace(manager, f'{RF_1} {target.dst_ks_opts}') as dst_ks:
            dst_cols = f'{cols}, {target.extra_col} int' if target.extra_col else cols
            await cql.run_async(f"CREATE TABLE {dst_ks}.cf2 ( {dst_cols} ) {target.dst_cf_opts};")
            assert not await cql.run_async(f"SELECT * FROM {dst_ks}.cf2;"), f'{dst_ks}.cf2 is not empty before the restore'

            logger.info(f'Restore {src_ks}.cf1 into {dst_ks}.cf2')
            tid = await manager.api.restore(server.ip_addr, dst_ks, 'cf2', object_storage.address, object_storage.bucket_name, prefix, toc_names)
            status = await manager.api.wait_task(server.ip_addr, tid)
            assert (status is not None) and (status['state'] == 'done'), f'Restore into {dst_ks}.cf2 failed: {status}'

            res = await cql.run_async(f"SELECT * FROM {dst_ks}.cf2;")
            restored = {x.name: x.value for x in res}
            assert restored == rows, f'Unexpected contents of {dst_ks}.cf2 after restore: {restored}'
            if target.extra_col:
                assert all(getattr(x, target.extra_col) is None for x in res), f'{dst_ks}.cf2 has a non-null {target.extra_col} after restore'

            kept = {x.name: x.value for x in await cql.run_async(f"SELECT * FROM {src_ks}.cf1;")}
            assert kept == rows, f'Restore into {dst_ks}.cf2 modified the source table {src_ks}.cf1: {kept}'


# Neither restore API checks the destination schema against the backed up one, so the two tests
# below pin down what a mismatch does today. Both run with abort_on_malformed_sstable_error off:
# it defaults to true in dev and debug builds, where the sstable error aborts the node instead of
# throwing, and the tests would otherwise assert a different outcome per build mode.
#
# The destination schemas are read against a source of ( name text primary key, value text ): one
# redeclares a column with a type that is not value-compatible, the other drops it.
INCOMPATIBLE_SCHEMAS = [
    pytest.param('name text primary key, value int', id='column_type'),
    pytest.param('name text primary key', id='missing_column'),
]

@pytest.mark.parametrize("dst_schema", INCOMPATIBLE_SCHEMAS)
async def test_restore_into_incompatible_schema(manager: ScyllaClusterManager, object_storage, dst_schema):
    '''Check that restore fails when the destination schema does not match the backed up one'''

    objconf = object_storage.create_endpoint_conf()
    cfg = {'object_storage_endpoints': objconf, 'task_ttl_in_seconds': 300, 'abort_on_malformed_sstable_error': False}
    server = await manager.server_add(config=cfg)

    cql = manager.get_cql()

    rows = {'0': 'zero', '1': 'one'}

    async with new_test_keyspace(manager, RF_1) as src_ks:
        await cql.run_async(f"CREATE TABLE {src_ks}.cf1 ( name text primary key, value text );")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {src_ks}.cf1 ( name, value ) VALUES ('{n}', '{v}');") for n, v in rows.items()))

        snap_name, toc_names = await take_snapshot_on_one_server(src_ks, server, manager, logger)
        prefix = f'cf1/{snap_name}'
        await do_backup(server, snap_name, prefix, src_ks, 'cf1', object_storage, manager, logger)

        async with new_test_keyspace(manager, RF_1) as dst_ks:
            await cql.run_async(f"CREATE TABLE {dst_ks}.cf2 ( {dst_schema} );")

            logger.info(f'Restore {src_ks}.cf1 into {dst_ks}.cf2 declared as ( {dst_schema} )')
            tid = await manager.api.restore(server.ip_addr, dst_ks, 'cf2', object_storage.address, object_storage.bucket_name, prefix, toc_names)
            status = await manager.api.wait_task(server.ip_addr, tid)

            # This restore reads the sstables to stream their mutations, so the mismatch is
            # detected while the task runs
            assert status is not None and status['state'] == 'failed', f'Restore into an incompatible {dst_ks}.cf2 did not fail: {status}'
            assert 'malformed_sstable_exception' in str(status.get('error')), f'Unexpected restore error: {status.get("error")}'

            # Nothing was added to the table, so it reads as the empty table it was
            res = await cql.run_async(f"SELECT * FROM {dst_ks}.cf2;")
            assert not res, f'{dst_ks}.cf2 returned {len(res)} rows after a restore that failed'

            kept = {x.name: x.value for x in await cql.run_async(f"SELECT * FROM {src_ks}.cf1;")}
            assert kept == rows, f'Failed restore into {dst_ks}.cf2 modified the source table {src_ks}.cf1: {kept}'


# The destination schemas below are read against a source of ( pk text primary key, value int ),
# the same mismatches the plain restore is checked against above.
TABLETS_INCOMPATIBLE_SCHEMAS = [
    pytest.param('pk text primary key, value text', id='column_type'),
    pytest.param('pk text primary key', id='missing_column'),
]

@pytest.mark.parametrize("dst_schema", TABLETS_INCOMPATIBLE_SCHEMAS)
async def test_restore_tablets_into_incompatible_schema(manager: ScyllaClusterManager, object_storage, dst_schema):
    '''Check that a tablet-aware restore into a table with a mismatching schema yields no data.

    Unlike the plain restore, this one only downloads the sstables and never looks inside them, so
    the restore task itself reports success and the mismatch surfaces on reads. Restore-time
    validation of the destination schema would report it earlier.'''

    topology = topo(rf = 1, nodes = 2, racks = 1, dcs = 1)

    servers, host_ids = await create_cluster(topology, manager, logger, object_storage,
                                             extra_config={'abort_on_malformed_sstable_error': False})

    cql = manager.get_cql()

    num_keys = 20
    expected = {str(i): i for i in range(num_keys)}
    rf = f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}"

    async with new_test_keyspace(manager, rf) as src_ks:
        snap_name, manifests = await populate_and_backup(manager, cql, servers, object_storage, src_ks, 'cf1', TABLETS_4, num_keys)

        async with new_test_keyspace(manager, rf) as dst_ks:
            await cql.run_async(f"CREATE TABLE {dst_ks}.cf2 ( {dst_schema} ) {TABLETS_4};")

            logger.info(f'Restore {src_ks}.cf1 into {dst_ks}.cf2 declared as ( {dst_schema} )')
            tid = await manager.api.restore_tablets(servers[1].ip_addr, dst_ks, 'cf2', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests)
            status = await manager.api.wait_task(servers[1].ip_addr, tid)
            logger.info(f'Restore into an incompatible {dst_ks}.cf2 reported state={status["state"] if status else None}')

            # The sstables were taken as they are, so the mismatch is only reported once a read
            # reaches them. Require the replica to be the one that fails: a decoding error on the
            # driver side would mean the rows were served.
            with pytest.raises(ReadFailure):
                await cql.run_async(f"SELECT * FROM {dst_ks}.cf2;")

            kept = {x.pk: x.value for x in await cql.run_async(f"SELECT pk, value FROM {src_ks}.cf1;")}
            assert kept == expected, f'Restore into {dst_ks}.cf2 modified the source table {src_ks}.cf1: {len(kept)} rows'


async def test_restore_tablets_into_vnodes_table(manager: ScyllaClusterManager, object_storage):
    '''Check that tablet-aware restore into a vnodes-based table is rejected.

    The API rejects the request upfront, before any restore metadata is stored
    or the table schema is touched, so the destination stays empty.'''

    topology = topo(rf = 1, nodes = 2, racks = 1, dcs = 1)

    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)

    cql = manager.get_cql()

    num_keys = 20
    expected = {str(i): i for i in range(num_keys)}
    rf = f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}"

    async with new_test_keyspace(manager, rf) as src_ks:
        snap_name, manifests = await populate_and_backup(manager, cql, servers, object_storage, src_ks, 'cf1', TABLETS_4, num_keys)

        async with new_test_keyspace(manager, f'{rf} {NO_TABLETS}') as dst_ks:
            await cql.run_async(f"CREATE TABLE {dst_ks}.cf2 ( pk text primary key, value int );")

            logger.info(f'Restore tablet-based {src_ks}.cf1 into vnodes-based {dst_ks}.cf2')
            with pytest.raises(HTTPError, match="does not use tablets"):
                await manager.api.restore_tablets(servers[1].ip_addr, dst_ks, 'cf2', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests)

            res = await cql.run_async(f"SELECT * FROM {dst_ks}.cf2;")
            assert not res, f'{dst_ks}.cf2 returned {len(res)} rows after a restore that failed'

            kept = {x.pk: x.value for x in await cql.run_async(f"SELECT pk, value FROM {src_ks}.cf1;")}
            assert kept == expected, f'Failed restore into {dst_ks}.cf2 modified the source table {src_ks}.cf1: {len(kept)} rows'


async def test_restore_tablets_vnodes_backup_into_tablets_table(manager: ScyllaClusterManager, object_storage):
    '''Check that tablet-aware restore of a vnodes-based backup is rejected.

    The manifests are parsed before the restore task is created, so the rejection comes out of the
    request itself rather than as a failed task.'''

    topology = topo(rf = 1, nodes = 2, racks = 1, dcs = 1)

    # A vnodes-based backup records a tablet count of 0 in its manifest, which the tablet-aware
    # restore reports through on_internal_error. The nodes are started with
    # --abort-on-internal-error, which takes the node down instead, and the command line wins over
    # the yaml file, so the flag has to be turned off there.
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage,
                                             extra_cmdline=['--abort-on-internal-error', '0'])

    cql = manager.get_cql()

    num_keys = 20
    expected = {str(i): i for i in range(num_keys)}
    rf = f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}"

    async with new_test_keyspace(manager, f'{rf} {NO_TABLETS}') as src_ks:
        snap_name, manifests = await populate_and_backup(manager, cql, servers, object_storage, src_ks, 'cf1', '', num_keys)

        async with new_test_keyspace(manager, rf) as dst_ks:
            await cql.run_async(f"CREATE TABLE {dst_ks}.cf2 ( pk text primary key, value int ) {TABLETS_4};")

            log = await manager.server_open_log(servers[1].server_id)
            mark = await log.mark()

            logger.info(f'Restore vnodes-based {src_ks}.cf1 into tablet-based {dst_ks}.cf2')
            with pytest.raises(HTTPError) as excinfo:
                await manager.api.restore_tablets(servers[1].ip_addr, dst_ks, 'cf2', snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests)
            assert excinfo.value.code == 500, f'Unexpected status for a restore of a vnodes-based backup: {excinfo.value}'

            # the response carries no body, the reason is only in the log
            assert await log.grep('Invalid tablet_count 0 in manifest', from_mark=mark), \
                    f'{servers[1].ip_addr} did not report the tablet count of the vnodes-based manifest'

            res = await cql.run_async(f"SELECT * FROM {dst_ks}.cf2;")
            assert not res, f'{dst_ks}.cf2 returned {len(res)} rows after a restore that failed'

            kept = {x.pk: x.value for x in await cql.run_async(f"SELECT pk, value FROM {src_ks}.cf1;")}
            assert kept == expected, f'Failed restore into {dst_ks}.cf2 modified the source table {src_ks}.cf1: {len(kept)} rows'


@pytest.mark.requires_error_injection
async def test_restore_tablets_requires_cluster_feature(manager: ScyllaClusterManager):
    '''Check that tablet-aware restore is rejected until the whole cluster supports it.

    Nodes without the TABLET_AWARE_RESTORE feature cannot parse the restore
    transitions and topology request that a restore persists, so a node that
    supports restore must refuse it while such a node is in the cluster, as
    during a rolling upgrade.
    Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-3938'''

    # The old node goes first: a cluster that has already enabled the feature refuses to admit it.
    config = {'error_injections_at_startup': [{'name': 'suppress_features', 'value': 'TABLET_AWARE_RESTORE'}]}
    await manager.server_add(config=config)
    upgraded = await manager.server_add()
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test ( pk text primary key, value int );")
        with pytest.raises(HTTPError, match="TABLET_AWARE_RESTORE"):
            await manager.api.restore_tablets(upgraded.ip_addr, ks, 'test', 'snap', upgraded.datacenter, 'endpoint', 'bucket', ['manifest.json'])


async def test_restore_with_non_existing_sstable(manager: ScyllaClusterManager, object_storage):
    '''Check that restore task fails well when given a non-existing sstable'''

    objconf = object_storage.create_endpoint_conf()
    cfg = {'enable_user_defined_functions': False,
           'object_storage_endpoints': objconf,
           'task_ttl_in_seconds': 300
           }
    cmd = ['--logger-log-level', 'snapshots=trace:task_manager=trace:api=info']
    server = await manager.server_add(config=cfg, cmdline=cmd)
    cql = manager.get_cql()
    print('Create keyspace')
    cf = 'test_cf'
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        sstable_name = 'me-3gou_0fvw_4r94g2h8nw60b8ly4c-big-TOC.txt'
        tid = await manager.api.restore(server.ip_addr, ks, cf, object_storage.address, object_storage.bucket_name, 'no_such_prefix', [sstable_name])
        status = await manager.api.wait_task(server.ip_addr, tid)
        print(f'Status: {status}')
        assert 'state' in status and status['state'] == 'failed'
        assert 'error' in status and 'Not Found' in status['error']


async def test_backup_broken_streaming(manager: ScyllaClusterManager, s3_storage):
    # Define configuration for the servers.
    objconf = s3_storage.create_endpoint_conf()
    config = {
        'enable_user_defined_functions': False,
        'object_storage_endpoints': objconf,
        'task_ttl_in_seconds': 300,
    }
    cmd = ['--smp', '1', '--logger-log-level', 'sstables_loader=debug:sstable=debug']
    server = await manager.server_add(config=config, cmdline=cmd)

    # Obtain the CQL interface from the manager.
    cql = manager.get_cql()
    scylla_path = await manager.server_get_exe(server.server_id)

    async with new_test_keyspace(manager,
                                 "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as keyspace:
        table = 'test_cf'
        create_table_query = (
            f"CREATE TABLE {keyspace}.{table} (name text PRIMARY KEY, value text) "
            f"WITH tablets = {{'min_tablet_count': '16'}};"
        )
        cql.execute(create_table_query)

        expected_rows = 0
        with tempfile.TemporaryDirectory() as tmp_dir:
            resource_dir = "test/resource/sstables/fully_partially_contained_ssts"
            schema_file = os.path.join(tmp_dir, "schema.cql")
            with open(schema_file, "w") as f:
                f.write(f"CREATE TABLE {keyspace}.{table} (name text PRIMARY KEY, value text)")
                f.flush()
            for root, _, files in os.walk(resource_dir):
                for file in files:
                    local_path = os.path.join(root, file)
                    print("Processing file:", local_path)
                    sst_generation = subprocess.check_output(
                        [scylla_path, "sstable", "write", "--schema-file", schema_file, "--input-format", "json",
                         "--output-dir", tmp_dir, "--input-file", local_path]).decode().strip()
                    sst_path = glob.glob(f"{tmp_dir}/??-{sst_generation}-???-TOC.txt")[0]
                    expected_rows += json.loads(subprocess.check_output(
                        [scylla_path, "sstable", "query", "-q", f"SELECT COUNT(*) FROM scylla_sstable.{table}",
                         "--output-format", "json", "--sstables",
                         sst_path]).decode())[0]['count']

            prefix = unique_name('/test/streaming_')
            s3_resource = s3_storage.get_resource()
            bucket = s3_resource.Bucket(s3_storage.bucket_name)
            sstables = []

            print(f"Uploading files from '{tmp_dir}' to prefix '{prefix}':")

            for root, _, files in os.walk(tmp_dir):
                for file in files:
                    if file.endswith("-TOC.txt"):
                        sstables.append(file)
                    local_path = os.path.join(root, file)
                    s3_key = f"{prefix}/{file}"

                    print(f" - Uploading {local_path} to {s3_key}")
                    bucket.upload_file(local_path, s3_key)

        restore_task_id = await manager.api.restore(
            server.ip_addr, keyspace, table,
            s3_storage.address, s3_storage.bucket_name,
            prefix, sstables, "node"
        )

        status = await manager.api.wait_task(server.ip_addr, restore_task_id)
        assert status and status.get(
            'state') == 'done', f"Restore task failed on server {server.server_id}. Reason {status}"

        res = cql.execute(f"SELECT COUNT(*) FROM {keyspace}.{table} BYPASS CACHE USING TIMEOUT 600s;")

        row = res.one()
        assert row.count == expected_rows, f"number of rows after restore is incorrect: {row.count}"
        log = await manager.server_open_log(server.server_id)
        await log.wait_for("fully contained SSTables to local node from object storage", timeout=10)
        # just make sure we had partially contained sstables as well
        await log.wait_for("partially contained SSTables", timeout=10)

@pytest.mark.parametrize("domain", ['rack', 'dc'])
@pytest.mark.parametrize("scope_is_same", [True, False])
async def test_restore_primary_replica(manager: ScyllaClusterManager, object_storage, domain, scope_is_same):
    '''Check that restoring with primary_replica_only streams to the correct primary replica(s) depending on scope.

    When scope matches the node's own domain (scope_is_same=True):
      - scope equals the domain itself, so streaming is confined within the same rack/DC.
      - Each mutation exists exactly 2 times in the cluster, once per domain.
      - Each streaming operation targets exactly one node, which must be within the same domain.

    When scope is wider than the node's own domain (scope_is_same=False):
      - scope is set to "dc" (for rack domain) or "all" (for dc domain), allowing cross-domain streaming.
      - Each mutation exists exactly 1 time in the cluster.
      - Each restoring node streams to exactly 2 distinct nodes, as the primary replica may fall in either domain.'''

    dcs = 1 if domain == 'rack' else 2
    if scope_is_same:
        topology = topo(rf = 4, nodes = 8, racks = 2, dcs = dcs)
        scope = domain
        expected_replicas = 2
    else:
        if domain == 'rack':
            topology = topo(rf = 2, nodes = 2, racks = 2, dcs = dcs)
            scope = "dc"
        else:
            topology = topo(rf = 1, nodes = 2, racks = 1, dcs = dcs)
            scope = "all"
        expected_replicas = 1

    cf = 'cf'
    keys = range(256)
    replication_str = f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}"

    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)

    await manager.disable_tablet_balancing()
    cql = manager.get_cql()

    async with new_test_keyspace(manager, replication_str) as ks:
        cql.execute(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int );")
        stmt = cql.prepare(f"INSERT INTO {ks}.{cf} ( pk, value ) VALUES (?, ?)")
        stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(stmt, (str(k), k)) for k in keys))

        # validate replicas assertions hold on fresh dataset
        await check_mutation_replicas(cql, manager, servers, keys, topology, logger, ks, cf)

        snap_name, sstables = await take_snapshot(ks, servers, manager, logger)
        prefix = f'{cf}/{snap_name}'

        await asyncio.gather(*(do_backup(s, snap_name, prefix, ks, cf, object_storage, manager, logger) for s in servers))

    async with new_test_keyspace(manager, replication_str) as ks:
        cql.execute(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int );")

        await asyncio.gather(*(do_restore_server(manager, logger, ks, cf, s, sstables[s], scope, True, prefix, object_storage) for s in servers))

        await check_mutation_replicas(cql, manager, servers, keys, topology, logger, ks, cf, expected_replicas=expected_replicas)

    logger.info(f'Validate streaming directions')
    for i, s in enumerate(servers):
        log = await manager.server_open_log(s.server_id)
        res = await log.grep(r'INFO.*sstables_loader - load_and_stream: ops_uuid=([0-9a-z-]+).*target_node=([0-9a-z-]+),.*num_bytes_sent=([0-9]+)')
        nodes_by_operation = defaultdict(list)
        for r in res:
            nodes_by_operation[r[1].group(1)].append(r[1].group(2))

        def same_domain(s1, s2):
            if domain == 'rack':
                return s1.rack == s2.rack
            else:
                return s1.datacenter == s2.datacenter

        if not scope_is_same:
            streamed_to = set(node for nodes in nodes_by_operation.values() for node in nodes)
            logger.info(f'{s.ip_addr} {host_ids[s.server_id]} streamed to {streamed_to}')
            assert len(streamed_to) == 2
        else:
            scope_nodes = set([ str(host_ids[s.server_id]) for s in servers if same_domain(s, servers[i]) ])
            for op, nodes in nodes_by_operation.items():
                logger.info(f'Operation {op} streamed to nodes {nodes}')
                assert len(nodes) == 1, "Each streaming operation should stream to exactly one primary replica"
                assert nodes[0] in scope_nodes, f"Primary replica should be within the scope {scope}"


@pytest.mark.requires_error_injection
async def test_decommision_waits_for_backup(manager: ScyllaClusterManager, object_storage):
    '''check that backing up a snapshot for a keyspace blocks decommission'''

    async def decommission_and_check(server: ServerInfo, prefix: str, files, tid):
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        async def finish_backup():
            # wait for snapshot to stop on waiting for backup
            await log.wait_for("Waiting for snapshot/backup tasks to finish", from_mark=mark)

            mark2 = await log.mark()

            # let the backup run and finish
            await manager.api.message_injection(server.ip_addr, "backup_task_pre_upload")
            status = await manager.api.wait_task(server.ip_addr, tid)
            assert (status is not None) and (status['state'] == 'done')

            objects = set(o.key for o in object_storage.get_resource().Bucket(object_storage.bucket_name).objects.all())
            uploaded_count = 0
            # all files should be uploaded. note: can be zero due to two nodes
            for f in files:
                in_backup = f'{prefix}/{f}' in objects
                print(f'Check {f} is in backup: {in_backup}')
                if in_backup:
                    uploaded_count += 1
            assert uploaded_count == len(files)
            # Now wait for decommission to finish
            await log.wait_for("DECOMMISSIONING: disabled backup and snapshots", from_mark=mark2)

        await asyncio.gather(manager.decommission_node(server.server_id), finish_backup())

    await do_test_backup_helper(manager, object_storage, "backup_task_pre_upload", decommission_and_check, 2)

@pytest.mark.requires_error_injection
async def test_aborted_decommision_reenables_snapshot(manager: ScyllaClusterManager, object_storage):
    """
    Tests that an aborted decommission will still allow snapshots
    """
    num_servers = 2
    objconf = object_storage.create_endpoint_conf()
    cfg = {'enable_user_defined_functions': False,
           'object_storage_endpoints': objconf,
           'task_ttl_in_seconds': 300
           }
    cmd = ['--logger-log-level', 'snapshots=trace:task_manager=trace:api=info']
    servers = (await manager.servers_add(num_servers, config=cfg, cmdline=cmd))
    cql = manager.get_cql()
    cf = 'test_cf'
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');") for name, value in [('0', 'zero'), ('1', 'one'), ('2', 'two')]))

        await manager.server_sees_others(servers[1].server_id, 1)

        async def abort_decommission():
            tm = TaskManagerClient(manager.api)
            while True:
                logger.info("Listing tasks in %s", servers[1])
                tasks = await tm.list_tasks(servers[1].ip_addr, "node_ops")
                for t in tasks:
                    if t.type == 'decommission':
                        logger.debug("Found decommission task. Aborting...")
                        await tm.abort_task(servers[1].ip_addr, t.task_id)

                        for s in servers:
                            await manager.api.message_injection(s.ip_addr, "topology_coordinator_before_leave")

                        try:
                            logger.debug("Checking decommission task status")
                            status = await tm.wait_for_task(servers[1].ip_addr, t.task_id)
                            logger.debug("Task status %s", status)
                            return status.state != "done"
                        except:
                            return False
                await asyncio.sleep(.1)

        async def decommission():
            try:
                logger.info("Decommissioning %s", servers[0])
                await manager.api.decommission_node(servers[0].ip_addr, 1000)
            except Exception as e:
                logger.error("Exception in decommission %s", e)
                pass

        for s in servers:
            await manager.api.enable_injection(s.ip_addr, "topology_coordinator_before_leave", one_shot=True)

        _, aborted = await asyncio.gather(decommission(), abort_decommission())

        assert aborted, "Injection point sync should ensure we abort decommission"

        logger.info("Decommissioned was aborted. Creating snapshot")
        await wait_for_token_ring_and_group0_consistency(manager, time.time() + 30)
        await take_snapshot_on_one_server(ks, servers[0], manager, logger)


@pytest.mark.requires_error_injection
@pytest.mark.parametrize("pause_at", ["download", "attach"])
async def test_drop_keyspace_during_tablet_restore(manager: ScyllaClusterManager, object_storage, pause_at):
    """Verify that dropping a keyspace during tablet restore does not crash the node.

    Restore touches the table's data directory twice - the download, and the attach
    that follows it - and each needs its own stream_in_progress() guard to join the
    handshake DROP makes through cf.await_pending_ops(). Unguarded, the directory is
    removed mid-flight and the node aborts on a missing sstable component.
    """
    injection = {"download": "pause_download_sstable", "attach": "pause_attach_sstable"}[pause_at]

    topology = topo(rf=2, nodes=2, racks=2, dcs=1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()

    num_keys = 24
    tablet_count = 4

    ks = unique_name("ks_")
    cf = "test"

    await cql.run_async(
        f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}")
    await cql.run_async(f"CREATE TABLE {ks}.{cf} (pk text PRIMARY KEY, value int) WITH tablets = {{'min_tablet_count': {tablet_count}}}")
    insert_stmt = cql.prepare(f"INSERT INTO {ks}.{cf} (pk, value) VALUES (?, ?)")
    insert_stmt.consistency_level = ConsistencyLevel.ALL
    await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(num_keys)))

    snap_name, sstables = await take_snapshot(ks, servers, manager, logger)
    await asyncio.gather(*(do_backup(s, snap_name, f'{s.server_id}/{snap_name}', ks, cf, object_storage, manager, logger) for s in servers))

    await cql.run_async(f"DROP KEYSPACE {ks}")
    await cql.run_async(
        f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}")
    await cql.run_async(f"CREATE TABLE {ks}.{cf} (pk text PRIMARY KEY, value int) WITH tablets = {{'min_tablet_count': {tablet_count}, 'max_tablet_count': {tablet_count}}}")

    await manager.api.enable_injection(servers[1].ip_addr, injection, one_shot=True)
    server_log = await manager.server_open_log(servers[1].server_id)
    log_mark = await server_log.mark()

    manifests = [f'{s.server_id}/{snap_name}/manifest.json' for s in servers]
    tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, cf, snap_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests)

    await manager.api.wait_for_injection_enter(servers[1].ip_addr, injection)

    drop_task = asyncio.ensure_future(cql.run_async(f"DROP KEYSPACE {ks}"))
    await server_log.wait_for(f"Dropping keyspace {ks}", from_mark=log_mark)

    # Checked before releasing: an unguarded drop truncates the table, and the released
    # restore then kills the node, failing the test on that instead of on this.
    done, _ = await asyncio.wait([drop_task], timeout=5)
    assert not done, f"DROP completed while the {pause_at} was in progress"

    await manager.api.message_injection(servers[1].ip_addr, injection)
    await drop_task

    # The DROP won the race, so the restore must have given up rather than carried on
    # against a table which is gone. It has already done so by the time the DROP returns,
    # since the DROP waits for the restore to let go of the table.
    status = await manager.api.wait_task(servers[0].ip_addr, tid)
    assert status['state'] == 'failed' and 'was dropped during restore' in status.get('error', ''), \
        f"Expected the restore to fail on the dropped table, got {status}"


@pytest.mark.requires_error_injection
async def test_drop_table_during_backup(manager: ScyllaClusterManager, object_storage):
    """Verify that dropping a table while a native backup is running does not
    fail the backup.
    The 'backup_task_before_worker' injection pauses the backup after the
    snapshot directory has been scanned but before the per-shard worker is
    constructed. We drop the table while the
    backup is parked there, then release it and expect the backup to finish.
    """

    objconf = object_storage.create_endpoint_conf()
    cfg = {'enable_user_defined_functions': False,
           'object_storage_endpoints': objconf,
           'task_ttl_in_seconds': 300,
           }
    cmd = ['--logger-log-level', 'snapshots=trace:task_manager=trace:api=info']
    server = await manager.server_add(config=cfg, cmdline=cmd)
    cql = manager.get_cql()
    cf = 'test_cf'
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');") for name, value in [('0', 'zero'), ('1', 'one'), ('2', 'two')]))
        snap_name, files = await take_snapshot_on_one_server(ks, server, manager, logger)
        assert len(files) > 0

        # Pause the backup before the per-shard worker runs.
        await manager.api.enable_injection(server.ip_addr, "backup_task_before_worker", one_shot=True)

        prefix = unique_name('backup_')
        tid = await manager.api.backup(server.ip_addr, ks, cf, snap_name, object_storage.address, object_storage.bucket_name, prefix)

        await manager.api.wait_for_injection_enter(server.ip_addr, "backup_task_before_worker")

        # Drop the table while the backup is parked. The snapshot files remain on
        # disk, so the backup should still be able to upload them.
        await cql.run_async(f"DROP TABLE {ks}.{cf}")

        # Release the backup and let it finish.
        await manager.api.message_injection(server.ip_addr, "backup_task_before_worker")

        status = await manager.api.wait_task(server.ip_addr, tid)
        assert status is not None, "Backup task status is missing"
        assert status['state'] == 'done', f"Backup failed after the table was dropped: {status}"

        # The snapshot's SSTables must have been uploaded to the bucket.
        objects = set(o.key for o in object_storage.get_resource().Bucket(object_storage.bucket_name).objects.all())
        for f in files:
            assert f'{prefix}/{f}' in objects, f"{f} was not uploaded to the backup"


@pytest.mark.parametrize("drop", ["table", "keyspace", "table_recreated"])
async def test_backup_after_schema_dropped(manager: ScyllaClusterManager, object_storage, drop):
    """Verify that a native backup can be started for a snapshot whose table (or
    whole keyspace) was already dropped before the backup was requested.

    Snapshot files survive DROP TABLE and DROP KEYSPACE: the table's
    <cf>-<uuid>/snapshots/<name> directory is kept on disk, and the parent
    keyspace directory is never removed (it stays non-empty because of the
    surviving snapshot). So the backup should locate the snapshot on disk and
    complete independent of table existence.
    """

    objconf = object_storage.create_endpoint_conf()
    cfg = {'enable_user_defined_functions': False,
           'object_storage_endpoints': objconf,
           'task_ttl_in_seconds': 300,
           }
    cmd = ['--logger-log-level', 'snapshots=trace:task_manager=trace:api=info']
    server = await manager.server_add(config=cfg, cmdline=cmd)
    cql = manager.get_cql()
    cf = 'test_cf'
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');") for name, value in [('0', 'zero'), ('1', 'one'), ('2', 'two')]))
        snap_name, files = await take_snapshot_on_one_server(ks, server, manager, logger)
        assert len(files) > 0

        # Drop the table/keyspace BEFORE requesting the backup.
        # The snapshot files remain on disk under <cf>-<uuid>/snapshots/<snap_name>.
        if drop == "table":
            await cql.run_async(f"DROP TABLE {ks}.{cf}")
        elif drop == "keyspace":
            await cql.run_async(f"DROP KEYSPACE {ks}")
        else:
            await cql.run_async(f"DROP TABLE {ks}.{cf}")
            await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")

        prefix = unique_name('backup_')
        tid = await manager.api.backup(server.ip_addr, ks, cf, snap_name, object_storage.address, object_storage.bucket_name, prefix)

        status = await manager.api.wait_task(server.ip_addr, tid)
        assert status is not None, "Backup task status is missing"
        assert status['state'] == 'done', f"Backup failed for a dropped {drop}'s snapshot: {status}"

        # The snapshot's SSTables must have been uploaded to the bucket.
        objects = set(o.key for o in object_storage.get_resource().Bucket(object_storage.bucket_name).objects.all())
        for f in files:
            assert f'{prefix}/{f}' in objects, f"{f} was not uploaded to the backup"


# cluster backup/snapshot

async def do_test_snapshot_on_all_nodes(manager: ScyllaClusterManager,
                                        handle_snapshot: Callable[[ScyllaClusterManager, str, str, str, list[ServerInfo]], Awaitable[None]],
                                        object_storage = None, 
                                        do_snapshot: bool = True,
                                        do_repair: bool = False,
                                        topology = None,
                                        nr_rows: int = 100,
                                        replicated_dcs: int = None,
                                        extra_config: dict = None):
    """
    Helper for tests of topology operation snapshot.
    The keyspace is replicated to the first replicated_dcs datacenters, or to all of them if not set.
    """
    if topology is None:
        topology = topo(rf = 3, nodes = 3, racks = 3, dcs = 1)

    servers, _ = await create_cluster(topology, manager, logger, object_storage, extra_config)

    snapshot_name = unique_name('snap_')

    replication = f"'replication_factor' : {topology.rf}"
    if replicated_dcs is not None:
        dcs = sorted({s.datacenter for s in servers})[:replicated_dcs]
        replication = "'class': 'NetworkTopologyStrategy', " + ', '.join(f"'{dc}': {topology.rf}" for dc in dcs)

    async with new_test_keyspace(manager, f"WITH REPLICATION = {{ {replication} }} AND tablets = {{'initial': 20 }}") as ks:
        async with new_test_table(manager, ks, "pk text primary key, value int", "") as tbl:
            cf = tbl.split('.')[1]
            cql = manager.get_cql()
            insert_stmt = cql.prepare(f"INSERT INTO {ks}.{cf} (pk, value) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.ALL
            await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(nr_rows)))
            if do_repair:
                await manager.api.repair(servers[0].ip_addr, ks, cf)
            if do_snapshot:
                await manager.api.take_cluster_snapshot(servers[0].ip_addr, ks, tag=snapshot_name, tables=[cf])
            try:
                await handle_snapshot(manager, snapshot_name, ks, cf, servers)
            finally:
                #todo: clear snapshot
                pass

async def run_cluster_backup(object_storage, prefix: str, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str, servers: list[ServerInfo],
                             move_files: bool = False):
    """
    Helper to run a cluster backup
    """
    cql = manager.get_cql()
    s = servers[0]

    # one location per datacenter, the manifest checked below is the one of s.datacenter
    prefixes = {dc: prefix if dc == s.datacenter else f"{prefix}_{dc}" for dc in sorted({ss.datacenter for ss in servers})}
    locations = [{"datacenter": dc, "endpoint": object_storage.address, "bucket": object_storage.bucket_name, "prefix": dc_prefix}
                 for dc, dc_prefix in prefixes.items()]
    backup_tid = await manager.api.backup_cluster_snapshot_to_locations(s.ip_addr, ks, snapshot_name, locations, tables = [cf], move_files = move_files)

    backup_status = await manager.api.wait_task(s.ip_addr, backup_tid)
    assert backup_status is not None and backup_status.get('state') == 'done', "Cluster backup failed"

    # system_distributed is not NetworkTopologyStrategy, so the default LOCAL_QUORUM is not
    # always achievable in a cluster of several datacenters. Its RF is 3, so a cluster of one
    # node achieves only ONE.
    cl = ConsistencyLevel.ONE if len(servers) == 1 else ConsistencyLevel.QUORUM
    def read(query):
        return list(cql.execute(SimpleStatement(query, consistency_level=cl)))

    snap = read(f"SELECT * FROM system_distributed.snapshots WHERE name = '{snapshot_name}'")
    assert len(snap) == 1

    table_id = await manager.get_table_or_view_id(ks, cf)

    objects = set(os.path.basename(o.key) for o in
                  object_storage.get_resource().Bucket(object_storage.bucket_name).
                  objects.filter(Prefix=f"{prefix}/sstables"))

    manifest_obj = object_storage.get_resource().Bucket(object_storage.bucket_name).Object(f"{prefix}/snapshots/{ks}/{cf}/{snapshot_name}/manifest.json").get()
    manifest = json.load(manifest_obj['Body'])

    # the manifest of a table with no sstables has no 'sstables' key
    manifest_sstables = [sst['toc_name'] for sst in manifest.get('sstables', [])]

    # every sstable the manifest names must have made it into the bucket
    missing = [sst for sst in manifest.get('sstables', []) if sst['toc_name'] not in objects]
    assert not missing, f"manifest references sstables that were not uploaded: {[(sst['node'], sst['toc_name']) for sst in missing]}"

    rows_name = snapshot_rows_name(cql, snapshot_name, cl)
    for ss in servers:
        locations = read(f"SELECT * FROM system_distributed.snapshot_remote_locations WHERE snapshot_name = '{rows_name}' AND datacenter = '{ss.datacenter}'")
        assert len(locations) == 1
        assert locations[0].state >= 3
        assert locations[0].endpoint == object_storage.address
        assert locations[0].bucket == object_storage.bucket_name
        assert locations[0].prefix == prefixes[ss.datacenter]

        sstables = read(f"""
                    SELECT * FROM system_distributed.snapshot_sstables WHERE 
                    snapshot_name = '{rows_name}' AND \"keyspace\" = '{ks}' AND
                    \"table\" = '{cf}' AND datacenter = '{ss.datacenter}' AND
                    rack = '{ss.rack}'
                    """)

        for sstable in sstables:
            assert (not sstable.toc_name in manifest_sstables) or sstable.state >= 3, \
                    f"{sstable.toc_name} of node {sstable.node} is in the manifest, but was not backed up (state {sstable.state})"

        for sstable in sstables:
            assert sstable.state < 3 or sstable.toc_name in objects
            assert sstable.state < 3 or sstable.toc_name in manifest_sstables

    return manifest

async def run_cluster_backup_restore_and_clear(object_storage, topology, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf: str,
                                               servers: list[ServerInfo]):
    """
    Helper. Backs up the snapshot, restores the table from the backup, and clears the snapshot.
    """
    await run_cluster_backup_clear_and_restore(object_storage, topology, manager, snapshot_name, ks, cf, servers)
    await clear_cluster_snapshot(manager, servers[0], snapshot_name)

@pytest.mark.asyncio
@pytest.mark.parametrize("topology", [
    pytest.param(topo(rf = 3, nodes = 3, racks = 3, dcs = 1), id="three_nodes"),
    # The snapshot catalog is in system_distributed, whose RF is 3. A cluster of one node
    # cannot achieve QUORUM there (SCYLLADB-2835).
    pytest.param(topo(rf = 1, nodes = 1, racks = 1, dcs = 1), id="one_node"),
])
async def test_cluster_snapshot_backup(manager: ScyllaClusterManager, object_storage, topology):
    """
    Tests a cluster snapshot can be backed up across cluster, and the files
    are where we expect. Then the table is restored from the backup, and the
    snapshot is cleared.
    """
    await do_test_snapshot_on_all_nodes(manager, partial(run_cluster_backup_restore_and_clear, object_storage, topology), object_storage,
                                        topology=topology)

async def run_cluster_backup_with_auto_snapshot(object_storage, prefix: str, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf: str,
                                                servers: list[ServerInfo]):
    """
    Helper: backs up a tag nobody took a snapshot of, so the backup takes the snapshot itself
    """
    cql = manager.get_cql()
    s = servers[0]
    locations = [{"datacenter": s.datacenter, "endpoint": object_storage.address, "bucket": object_storage.bucket_name, "prefix": prefix}]
    tid = await manager.api.backup_cluster_snapshot_to_locations(s.ip_addr, ks, snapshot_name, locations, tables=[cf])
    status = await manager.api.wait_task(s.ip_addr, tid)
    assert status is not None and status.get('state') == 'done', f"Cluster backup failed: {status}"

    objects = set(os.path.basename(k) for k in bucket_objects(object_storage, f"{prefix}/sstables"))
    manifest = json.load(object_storage.get_resource().Bucket(object_storage.bucket_name).
                         Object(f"{prefix}/snapshots/{ks}/{cf}/{snapshot_name}/manifest.json").get()['Body'])
    assert manifest.get('sstables'), "The manifest names no sstables"
    missing = [sst['toc_name'] for sst in manifest['sstables'] if sst['toc_name'] not in objects]
    assert not missing, f"manifest references sstables that were not uploaded: {missing}"

    # The backup took the snapshot, so it cleared it once done
    def read(query):
        return list(cql.execute(SimpleStatement(query, consistency_level=ConsistencyLevel.QUORUM)))
    assert not read(f"SELECT * FROM system_distributed.snapshots WHERE name = '{snapshot_name}'")
    assert not read(f"SELECT * FROM system_distributed.snapshot_attempts WHERE tag = '{snapshot_name}'")
    dirs = await local_snapshot_dirs(manager, servers, ks, snapshot_name)
    assert not dirs, f"The backup left its snapshot directories behind: {dirs}"

    # The snapshot is gone, so a repeated request would take a new one and replace the manifest
    # of the backup: it is rejected instead.
    tid = await manager.api.backup_cluster_snapshot_to_locations(s.ip_addr, ks, snapshot_name, locations, tables=[cf])
    status = await manager.api.wait_task(s.ip_addr, tid)
    assert status is not None and status.get('state') == 'failed', f"Expected the repeated backup to fail: {status}"
    assert 'already backed up' in status.get('error', ''), f"Unexpected error of the repeated backup: {status}"
    assert not snapshot_commit_rows(cql, snapshot_name), "The repeated backup took a new snapshot"

@pytest.mark.asyncio
async def test_cluster_backup_with_auto_snapshot(manager: ScyllaClusterManager, object_storage):
    """
    Tests a snapshot can be auto generated in backup request, and that the backup clears
    the snapshot it took once it is done. A snapshot the caller took stays, see test_cluster_snapshot_backup.
    """
    await do_test_snapshot_on_all_nodes(manager, partial(run_cluster_backup_with_auto_snapshot, object_storage, 'pumpernikkel'), object_storage, False)

async def run_double_cluster_backup(object_storage, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str, servers: list[ServerInfo]):
    """
    Helper
    """
    await run_cluster_backup(object_storage, 'ninja1', manager, snapshot_name, ks, cf, servers)
    await run_cluster_backup(object_storage, 'ninja2', manager, snapshot_name, ks, cf, servers)

@pytest.mark.asyncio
async def test_cluster_snapshot_backup_to_new_location(manager: ScyllaClusterManager, object_storage):
    """
    Tests a cluster snapshot can be backed to new location even when already backed up
    """
    await do_test_snapshot_on_all_nodes(manager, partial(run_double_cluster_backup, object_storage), object_storage)


async def run_failed_cluster_backup_and_retry(object_storage, fault: str, error: str, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str,
                                              servers: list[ServerInfo]):
    """
    Helper. The fault fails the backup on the second node, which is not the coordinator. The fault is
    the name of an error injection, or 'sstable_files_missing'.
    """
    s, failing = servers
    prefix = unique_name('rumpelstiltskin_')
    [snapshot_dir] = await local_snapshot_dirs(manager, [failing], ks, snapshot_name)
    files = sorted(os.listdir(snapshot_dir))
    tocs = [f for f in files if f.endswith('TOC.txt')]
    assert tocs, f"{snapshot_dir} has no SSTables"

    if fault == 'sstable_files_missing':
        # Move the files of one SSTable out of the snapshot. They come back after the failed backup.
        hidden_dir = os.path.join(await manager.server_get_workdir(failing.server_id), 'hidden_sstable_files')
        os.mkdir(hidden_dir)
        for f in files:
            if f.startswith(tocs[0].removesuffix('TOC.txt')):
                os.rename(os.path.join(snapshot_dir, f), os.path.join(hidden_dir, f))
    else:
        await manager.api.enable_injection(failing.ip_addr, fault, one_shot=False)
    tid = await manager.api.backup_cluster_snapshot_to_locations(s.ip_addr, ks, snapshot_name, [cluster_backup_location(s, object_storage, prefix)],
                                                                 tables=[cf], move_files=True)
    status = await manager.api.wait_task(s.ip_addr, tid)
    if fault == 'sstable_files_missing':
        for f in os.listdir(hidden_dir):
            os.rename(os.path.join(hidden_dir, f), os.path.join(snapshot_dir, f))
        os.rmdir(hidden_dir)
    else:
        await manager.api.disable_injection(failing.ip_addr, fault)
    assert status is not None and status['state'] == 'failed' and error in status['error'], f"Expected the cluster backup to fail with '{error}': {status}"
    # The node keeps the files of the SSTables that it did not mark, so the second backup can upload and mark them.
    assert sorted(os.listdir(snapshot_dir)) == files

    await run_cluster_backup(object_storage, prefix, manager, snapshot_name, ks, cf, servers, move_files=True)
    # With move_files, each node deletes the files of an SSTable after its upload mark.
    for d in await local_snapshot_dirs(manager, servers, ks, snapshot_name):
        assert not any(f.endswith('TOC.txt') for f in os.listdir(d)), f"{d} keeps the files of an uploaded SSTable"


@pytest.mark.asyncio
@pytest.mark.requires_error_injection
@pytest.mark.parametrize("fault, error", [
    # The node uploads the files of each SSTable, and then the upload mark fails.
    ("cluster_backup_mark_failure", "cluster_backup_mark_failure: injected error"),
    # The node reads the snapshot catalog, and the read does not find the SSTables of the request (#33488).
    ("cluster_backup_sstables_not_found", "requested SSTables"),
    # The snapshot of the node has no files of one requested SSTable.
    ("sstable_files_missing", "has no files in"),
])
async def test_cluster_backup_retry_after_failure(manager: ScyllaClusterManager, object_storage, fault, error):
    """
    Tests that a cluster backup with move_files fails if a node cannot back up its SSTables,
    and that the node keeps their files until their upload mark. Then the same backup runs
    again, uploads and marks each SSTable, and deletes its files (SCYLLADB-2835).
    """
    await do_test_snapshot_on_all_nodes(manager, partial(run_failed_cluster_backup_and_retry, object_storage, fault, error), object_storage,
                                        topology=topo(rf = 2, nodes = 2, racks = 2, dcs = 1))


async def run_cluster_backup_with_stale_catalog_replica(object_storage, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf: str,
                                                        servers: list[ServerInfo]):
    """
    Helper. The second node does not write the catalog rows of the snapshot to its own replica.
    """
    stale = servers[1]
    await manager.api.enable_injection(stale.ip_addr, 'database_apply', one_shot=False,
                                       parameters={'ks_name': 'system_distributed', 'cf_name': 'snapshot_sstables', 'what': 'throw'})
    try:
        await manager.api.take_cluster_snapshot(servers[0].ip_addr, ks, tag=snapshot_name, tables=[cf])
    finally:
        await manager.api.disable_injection(stale.ip_addr, 'database_apply')
    # A read at ONE through the second node uses only its own replica. A read at QUORUM here could
    # repair the replica, so the test does not do it.
    stale_cql = await manager.get_cql_exclusive(stale)
    rows = await stale_cql.run_async(SimpleStatement(f"""
                SELECT * FROM system_distributed.snapshot_sstables WHERE
                snapshot_name = '{snapshot_rows_name(manager.get_cql(), snapshot_name)}' AND \"keyspace\" = '{ks}' AND
                \"table\" = '{cf}' AND datacenter = '{stale.datacenter}' AND rack = '{stale.rack}'
                """, consistency_level=ConsistencyLevel.ONE))
    assert not rows, 'the catalog replica of the second node has the rows of the snapshot'
    await run_cluster_backup(object_storage, unique_name('rapunzel_'), manager, snapshot_name, ks, cf, servers)


@pytest.mark.asyncio
@pytest.mark.requires_error_injection
async def test_cluster_backup_reads_catalog_at_quorum(manager: ScyllaClusterManager, object_storage):
    """
    Tests that a node reads the SSTables of its backup request from the snapshot catalog at QUORUM (#33488).
    The catalog replica of the second node misses the rows of the snapshot. The first and the third node
    are in the same rack, so the coordinator of the backup reads the catalog from them, and does not
    repair the second node. Without the read balancing by cache hit rate, a read at ONE on the second
    node uses only its own replica: it does not find the SSTables, and the backup fails.
    """
    await do_test_snapshot_on_all_nodes(manager, partial(run_cluster_backup_with_stale_catalog_replica, object_storage), object_storage,
                                        do_snapshot=False, topology=topo(rf = 2, nodes = 3, racks = 2, dcs = 1),
                                        extra_config={'cache_hit_rate_read_balancing': False})


async def run_cluster_backup_and_check_redundancy(object_storage, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str, servers: list[ServerInfo]):
    """
    Helper
    """
    manifest = await run_cluster_backup(object_storage, 'ninjax', manager, snapshot_name, ks, cf, servers)
    tablet_to_node = { t['id']: set() for t in manifest['tablets'] }
    for sst in manifest['sstables']:
        tablet_to_node[sst['tablet_id']].add(sst['node'])

    for k, nodes in tablet_to_node.items():
        assert len(nodes) <= 1, f"tablet {k} not pruned"


@pytest.mark.asyncio
async def test_cluster_snapshot_repair_set_unique(manager: ScyllaClusterManager, object_storage):
    """
    Tests a cluster snapshot reduces the snapshot sstable set by the current repair set for each tablet
    """
    await do_test_snapshot_on_all_nodes(manager, partial(run_cluster_backup_and_check_redundancy, object_storage), object_storage, True, True)

async def run_cluster_backup_and_check_repair_state(object_storage, rf: int, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str, servers: list[ServerInfo]):
    """
    Helper
    """
    # add more data outside repair set
    cql = manager.get_cql()
    insert_stmt = cql.prepare(f"INSERT INTO {ks}.{cf} (pk, value) VALUES (?, ?)")
    insert_stmt.consistency_level = ConsistencyLevel.ALL
    await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(100, 200)))
    # repair again
    await manager.api.repair(servers[0].ip_addr, ks, cf)
    # now snapshot
    await manager.api.take_cluster_snapshot(servers[0].ip_addr, ks, tag=snapshot_name, tables=[cf])
    # and take a backup. this should be partially deduped
    manifest = await run_cluster_backup(object_storage, 'kallax', manager, snapshot_name, ks, cf, servers)

    tablets = { t['id']: t for t in manifest['tablets'] }

    for sst in manifest['sstables']:
        tid = sst['tablet_id']
        t = tablets[tid]
        repaired_at = sst['repaired_at']
        # ah, the glorious copying of logic here. repair::is_repaired:
        if repaired_at != 0 and repaired_at <= t['repaired_at']:
            assert len(sst['additional_nodes']) == (rf - 1)
        else:
            assert not 'additional_nodes' in sst

@pytest.mark.parametrize("topology", [
        topo(rf = 2, nodes = 4, racks = 1, dcs = 1),
        topo(rf = 3, nodes = 6, racks = 3, dcs = 1),
    ])
@pytest.mark.asyncio
async def test_cluster_snapshot_repair_set_repair(manager: ScyllaClusterManager, object_storage, topology):
    """
    Tests a cluster snapshot dedups only the repair set
    """
    await do_test_snapshot_on_all_nodes(manager, partial(run_cluster_backup_and_check_repair_state, object_storage, topology.rf), object_storage, False, True, topology)


def cluster_backup_location(server: ServerInfo, object_storage, prefix: str) -> dict:
    return {'datacenter': server.datacenter, 'endpoint': object_storage.address, 'bucket': object_storage.bucket_name, 'prefix': prefix}


async def create_tables_with_data(cql, keyspaces: list[str], tables: list[str]):
    for ks in keyspaces:
        for cf in tables:
            await cql.run_async(f"CREATE TABLE {ks}.{cf} (pk text primary key, value int)")
            await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} (pk, value) VALUES ('{i}', {i})") for i in range(10)))


@pytest.mark.asyncio
async def test_cluster_backup_tables_across_keyspaces(manager: ScyllaClusterManager, object_storage):
    """
    Tests that one cluster snapshot and one backup cover a list of tables that spans keyspaces:
    a whole keyspace and a single table of another one, and nothing else.
    """
    servers, _ = await create_cluster(topo(rf=3, nodes=3, racks=3, dcs=1), manager, logger, object_storage)
    server = servers[0]
    cql = manager.get_cql()
    snapshot_name = unique_name('snap_')
    prefix = unique_name('across_')
    ks_opts = "WITH REPLICATION = { 'replication_factor' : 3 } AND tablets = {'initial': 2 }"

    async with new_test_keyspace(manager, ks_opts) as ks1, new_test_keyspace(manager, ks_opts) as ks2:
        await create_tables_with_data(cql, [ks1, ks2], ['t1', 't2'])

        tables = [{'keyspace': ks1}, {'keyspace': ks2, 'table': 't1'}]
        expected = {(ks1, 't1'), (ks1, 't2'), (ks2, 't1')}

        await manager.api.take_cluster_snapshot_of_tables(server.ip_addr, snapshot_name, tables)
        tid = await manager.api.backup_cluster_snapshot_of_tables(server.ip_addr, snapshot_name,
                                                                  [cluster_backup_location(server, object_storage, prefix)], tables)
        status = await manager.api.wait_task(server.ip_addr, tid)
        assert status is not None and status['state'] == 'done', f"Cluster backup failed: {status}"

        snapshots = list(cql.execute(f"SELECT * FROM system_distributed.snapshots WHERE name = '{snapshot_name}'"))
        assert len(snapshots) == 1

        snapshot_tables = {(r.keyspace_name, r.table_name) for r in
                           cql.execute(f"SELECT keyspace_name, table_name FROM system_distributed.snapshot_tables WHERE snapshot_name = '{snapshot_rows_name(cql, snapshot_name)}'")}
        assert snapshot_tables == expected

        manifests = set(bucket_objects(object_storage, f'{prefix}/snapshots/'))
        assert manifests == {f'{prefix}/snapshots/{ks}/{cf}/{snapshot_name}/manifest.json' for ks, cf in expected}

        bucket = object_storage.get_resource().Bucket(object_storage.bucket_name)
        for key in manifests:
            manifest = json.load(bucket.Object(key).get()['Body'])
            assert manifest['sstables'], f"{key} lists no sstables"


@pytest.mark.asyncio
async def test_cluster_snapshot_and_backup_reject_bad_table_list(manager: ScyllaClusterManager, object_storage):
    """
    Tests that both endpoints refuse a malformed table list, and one given together with
    the keyspace or table query parameters, before they snapshot or upload anything.
    """
    servers, _ = await create_cluster(topo(rf=3, nodes=3, racks=3, dcs=1), manager, logger, object_storage)
    server = servers[0]
    cql = manager.get_cql()
    snapshot_name = unique_name('snap_')
    prefix = unique_name('rejected_')
    locations = [cluster_backup_location(server, object_storage, prefix)]

    async def assert_rejected(tables, extra_params):
        with pytest.raises(HTTPError) as e:
            await manager.api.client.post("/storage_service/tablets/snapshots", host=server.ip_addr,
                                          params={'tag': snapshot_name} | extra_params, json={'tables': tables})
        assert e.value.code == 400, f"snapshot of {tables} with {extra_params}: {e.value}"
        with pytest.raises(HTTPError) as e:
            await manager.api.client.post("/storage_service/tablets/backup", host=server.ip_addr,
                                          params={'snapshot': snapshot_name} | extra_params, json={'locations': locations, 'tables': tables})
        assert e.value.code == 400, f"backup of {tables} with {extra_params}: {e.value}"

    async with new_test_keyspace(manager, "WITH REPLICATION = { 'replication_factor' : 3 } AND tablets = {'initial': 2 }") as ks:
        await create_tables_with_data(cql, [ks], ['t1'])
        valid = [{'keyspace': ks, 'table': 't1'}]

        for tables in ([], [{'table': 't1'}], [{'keyspace': ''}], [{'keyspace': ks, 'table': 1}], [{'keyspace': ks, 'table': ''}], [ks], f'{ks}.t1'):
            await assert_rejected(tables, {})
        await assert_rejected(valid, {'keyspace': ks})
        await assert_rejected(valid, {'keyspace': ks, 'table': 't1'})

        # The body is the array of locations, or an object that holds it: a table list
        # sent as the whole body has no locations, and a scalar body is neither.
        no_datacenter = [{k: v for k, v in locations[0].items() if k != 'datacenter'}]
        for body in ([{'keyspace': ks, 'table': 't1'}], 'x', 5, no_datacenter):
            with pytest.raises(HTTPError) as e:
                await manager.api.client.post("/storage_service/tablets/backup", host=server.ip_addr,
                                              params={'snapshot': snapshot_name, 'keyspace': ks}, json=body)
            assert e.value.code == 400, f"backup with body {body}: {e.value}"
        for body in ([{'keyspace': ks, 'table': 't1'}], 'x', 5):
            with pytest.raises(HTTPError) as e:
                await manager.api.client.post("/storage_service/tablets/backup/list", host=server.ip_addr,
                                              params={'keyspace': ks}, json=body)
            assert e.value.code == 400, f"listing with body {body}: {e.value}"
        # Listing takes the backup's locations as they are: it ignores 'datacenter'.
        listed = await manager.api.client.post_json("/storage_service/tablets/backup/list", host=server.ip_addr,
                                                    params={'keyspace': ks}, json=locations)
        assert len(listed) == len(locations), f"{listed}"

        # An empty name in the table query parameter must not select the whole keyspace.
        for table in ('t1,', 't1,,t1'):
            with pytest.raises(HTTPError) as e:
                await manager.api.client.post("/storage_service/tablets/snapshots", host=server.ip_addr,
                                              params={'tag': snapshot_name, 'keyspace': ks, 'table': table})
            assert e.value.code == 400, f"snapshot of table={table}: {e.value}"
            with pytest.raises(HTTPError) as e:
                await manager.api.client.post("/storage_service/tablets/backup", host=server.ip_addr,
                                              params={'snapshot': snapshot_name, 'keyspace': ks, 'table': table}, json=locations)
            assert e.value.code == 400, f"backup of table={table}: {e.value}"

        assert not list(cql.execute(f"SELECT * FROM system_distributed.snapshots WHERE name = '{snapshot_name}'"))
        assert not bucket_objects(object_storage, f'{prefix}/')

        # An empty query parameter names nothing, so it does not conflict with the table list.
        other_snapshot = unique_name('snap_')
        await manager.api.client.post("/storage_service/tablets/snapshots", host=server.ip_addr,
                                      params={'tag': other_snapshot, 'keyspace': '', 'table': ''}, json={'tables': valid})
        assert list(cql.execute(f"SELECT * FROM system_distributed.snapshots WHERE name = '{other_snapshot}'"))


@pytest.mark.asyncio
async def test_cluster_backup_rejects_table_missing_from_snapshot(manager: ScyllaClusterManager, object_storage):
    """
    Tests that a backup of an existing snapshot is refused when it names a table the snapshot
    does not contain, uploads nothing, and leaves the snapshot fit for a backup of its own tables.
    """
    servers, _ = await create_cluster(topo(rf=3, nodes=3, racks=3, dcs=1), manager, logger, object_storage)
    server = servers[0]
    cql = manager.get_cql()
    snapshot_name = unique_name('snap_')
    prefix = unique_name('subset_')
    locations = [cluster_backup_location(server, object_storage, prefix)]

    async with new_test_keyspace(manager, "WITH REPLICATION = { 'replication_factor' : 3 } AND tablets = {'initial': 2 }") as ks:
        await create_tables_with_data(cql, [ks], ['t1', 't2'])
        in_snapshot = [{'keyspace': ks, 'table': 't1'}]
        await manager.api.take_cluster_snapshot_of_tables(server.ip_addr, snapshot_name, in_snapshot)

        with pytest.raises(HTTPError, match=f'{ks}.t2') as e:
            await manager.api.backup_cluster_snapshot_of_tables(server.ip_addr, snapshot_name, locations,
                                                                in_snapshot + [{'keyspace': ks, 'table': 't2'}])
        assert e.value.code == 400
        assert not bucket_objects(object_storage, f'{prefix}/')

        tid = await manager.api.backup_cluster_snapshot_of_tables(server.ip_addr, snapshot_name, locations, in_snapshot)
        status = await manager.api.wait_task(server.ip_addr, tid)
        assert status is not None and status['state'] == 'done', f"Cluster backup failed: {status}"
        assert set(bucket_objects(object_storage, f'{prefix}/snapshots/')) == {f'{prefix}/snapshots/{ks}/t1/{snapshot_name}/manifest.json'}


@pytest.mark.asyncio
@pytest.mark.requires_error_injection
async def test_queued_backup_task_is_abortable(manager: ScyllaClusterManager, object_storage):
    """A backup task waiting for the snapshot lock must honour abort_task.

    backup_state::run() takes snapshot_ctl's write lock around the whole
    upload, and only subscribes to the task's abort_source afterwards, inside
    do_backup(). A task still waiting for that lock therefore ignores
    abort_task: the call answers 200 and the task stays running.
    """
    objconf = object_storage.create_endpoint_conf()
    cfg = {'enable_user_defined_functions': False,
           'object_storage_endpoints': objconf,
           'task_ttl_in_seconds': 300
           }
    cmd = ['--logger-log-level', 'snapshots=trace:task_manager=trace:api=info']
    server = await manager.server_add(config=cfg, cmdline=cmd)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        for cf in ['cf1', 'cf2']:
            await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
            await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('{name}', '{value}');")
                                   for name, value in [('0', 'zero'), ('1', 'one'), ('2', 'two')]))
        snap_name, _ = await take_snapshot_on_one_server(ks, server, manager, logger)

        await manager.api.enable_injection(server.ip_addr, "backup_task_pre_upload", one_shot=True)

        # cf1's task takes the write lock and parks before uploading anything
        holder = await manager.api.backup(server.ip_addr, ks, 'cf1', snap_name, object_storage.address,
                                          object_storage.bucket_name, unique_name('backup_'))
        await manager.api.wait_for_injection_enter(server.ip_addr, "backup_task_pre_upload")

        # cf2's task cannot get the lock, exactly as the tasks Scylla Manager
        # fires for every table of a keyspace at once
        queued = await manager.api.backup(server.ip_addr, ks, 'cf2', snap_name, object_storage.address,
                                          object_storage.bucket_name, unique_name('backup_'))

        status = await manager.api.get_task_status(server.ip_addr, queued)
        logger.info(f'queued task {queued}: {status}')
        assert status['state'] == 'running'
        assert status['progress_total'] == 0 and status['progress_completed'] == 0
        assert status['is_abortable']

        await manager.api.abort_task(server.ip_addr, queued)

        async def task_stopped_running():
            s = await manager.api.get_task_status(server.ip_addr, queued)
            return s if s['state'] != 'running' else None

        status = await wait_for(task_stopped_running, time.time() + 60,
                                label=f'backup task {queued} to honour abort')
        logger.info(f'aborted task {queued}: {status}')
        assert status['state'] == 'failed'
        # seastar::semaphore_aborted derives from abort_requested_exception, so
        # the lock wait and the upload path word the same abort differently
        assert 'abort' in status['error'].lower(), status['error']

        # release the lock holder so the keyspace can be dropped
        await manager.api.message_injection(server.ip_addr, "backup_task_pre_upload")
        await manager.api.wait_task(server.ip_addr, holder)


@pytest.mark.asyncio
async def test_cluster_snapshot_backup_several_nodes_per_rack(manager: ScyllaClusterManager, object_storage):
    """
    Tests a cluster snapshot is backed up in full when a rack holds more than one node.

    The snapshot_sstables table is partitioned by (snapshot, keyspace, table, datacenter,
    rack), so a per-rack query returns the sstables of every node in that rack. The
    repair-set de-duplication must thus claim a tablet for the node that owns the sstable,
    not for the node the backup loop happens to be visiting, or else the first node of a
    rack claims all of the rack's tablets and its peers upload nothing.
    """
    topology = topo(rf = 2, nodes = 4, racks = 2, dcs = 1)
    await do_test_snapshot_on_all_nodes(manager, partial(run_cluster_backup, object_storage, 'gothel'),
                                        object_storage, True, True, topology)


async def run_cluster_backup_clear_and_restore(object_storage, topology, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str, servers: list[ServerInfo],
                                               nr_rows: int = 100, replicated_dcs: int = None):
    """
    Helper
    """
    prefix = unique_name('kokomo')
    manifest = await run_cluster_backup(object_storage, prefix, manager, snapshot_name, ks, cf, servers)
    assert manifest['table']['tablet_count'] == await get_tablet_count(manager, servers[0], ks, cf)
    # get current row count
    cql = manager.get_cql()

    # drop everything
    await cql.run_async(f"TRUNCATE {ks}.{cf}")

    manifests = [f'{prefix}/snapshots/{ks}/{cf}/{snapshot_name}/manifest.json']
    tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, cf, snapshot_name, servers[0].datacenter, object_storage.address, object_storage.bucket_name, manifests)
    status = await manager.api.wait_task(servers[0].ip_addr, tid)
    assert (status is not None) and (status['state'] == 'done'), f"Restore of {cf} via {servers[0].ip_addr} failed: {status}"
    assert status['progress_total'] > 0 or nr_rows == 0
    assert status['progress_completed'] == status['progress_total']

    await check_mutation_replicas(cql, manager, servers, range(nr_rows), topology, logger, ks, cf,
                                  expected_replicas = topology.rf * (replicated_dcs or topology.dcs))


async def run_cluster_backup_and_restore_by_tag(object_storage, topology, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str, servers: list[ServerInfo]):
    """
    Helper
    """
    prefix = unique_name('kokomo')
    await run_cluster_backup(object_storage, prefix, manager, snapshot_name, ks, cf, servers)
    cql = manager.get_cql()
    s = servers[0]

    async def restore(dst_ks, dst_cf, snapshot, **source):
        return await manager.api.restore_tablets(s.ip_addr, dst_ks, dst_cf, snapshot, s.datacenter, object_storage.address, object_storage.bucket_name,
                                                 prefix=prefix, **source)

    async def restore_and_check(dst_ks, dst_cf, **source):
        tid = await restore(dst_ks, dst_cf, snapshot_name, **source)
        status = await manager.api.wait_task(s.ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done'), f"Restore of {dst_ks}.{dst_cf} via {s.ip_addr} failed: {status}"
        assert status['progress_total'] > 0
        assert status['progress_completed'] == status['progress_total']
        await check_mutation_replicas(cql, manager, servers, range(100), topology, logger, dst_ks, dst_cf)

    # no backup with such a tag in the location
    with pytest.raises(HTTPError, match=f'Failed to load manifest {prefix}/snapshots/{ks}/{cf}/no_such_snapshot/manifest.json'):
        await restore(ks, cf, 'no_such_snapshot')

    await cql.run_async(f"TRUNCATE {ks}.{cf}")
    await restore_and_check(ks, cf)

    # The manifest is stored under the names the table had when it was backed up, so a restore
    # into a table with another name must say where the snapshot was taken from.
    async with new_test_keyspace(manager, f"WITH REPLICATION = {{ 'replication_factor' : {topology.rf} }} AND tablets = {{'initial': 20 }}") as dst_ks:
        dst_cf = f'{cf}_restored'
        await cql.run_async(f"CREATE TABLE {dst_ks}.{dst_cf} (pk text primary key, value int)")
        with pytest.raises(HTTPError, match=f'Failed to load manifest {prefix}/snapshots/{dst_ks}/{dst_cf}/{snapshot_name}/manifest.json'):
            await restore(dst_ks, dst_cf, snapshot_name)
        await restore_and_check(dst_ks, dst_cf, source_ks=ks, source_cf=cf)


@pytest.mark.asyncio
async def test_cluster_snapshot_backup_and_restore_by_tag(manager: ScyllaClusterManager, object_storage):
    """
    Tests that a cluster snapshot backup can be restored given only the snapshot name and
    the backup location, without the path of the manifest, also into a table with another name
    """
    topology = topo(rf = 3, nodes = 3, racks = 3, dcs = 1)
    await do_test_snapshot_on_all_nodes(manager, partial(run_cluster_backup_and_restore_by_tag, object_storage, topology)
                                        , object_storage, True, True, topology)


async def run_nodetool_cluster_restore(object_storage, topology, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str, servers: list[ServerInfo]):
    """
    Helper
    """
    prefix = unique_name('kokomo')
    await run_cluster_backup(object_storage, prefix, manager, snapshot_name, ks, cf, servers)
    cql = manager.get_cql()
    s = servers[0]
    exe = await manager.server_get_exe(s.server_id)

    async def restore(dst_ks, dst_cf, *options):
        cmd = [exe, "nodetool", "-h", s.ip_addr, "cluster", "restore", dst_ks,
               "--table", dst_cf,
               "--snapshot", snapshot_name,
               "--location", f"{s.datacenter},{object_storage.address},{object_storage.bucket_name},{prefix}",
               *options]
        res = await asyncio.to_thread(subprocess.run, cmd, capture_output=True, text=True)
        assert res.returncode == 0 and res.stdout.startswith('done'), f"nodetool cluster restore failed: {res.returncode=} {res.stdout=} {res.stderr=}"

        # Restore reverts the tablet hints it forced on the table, which lets the
        # balancer resize and rebalance it. Wait for that to settle: a migration in
        # flight would double-count the moving replica in check_mutation_replicas()
        await manager.api.quiesce_topology(s.ip_addr)
        await check_mutation_replicas(cql, manager, servers, range(100), topology, logger, dst_ks, dst_cf)

    await cql.run_async(f"TRUNCATE {ks}.{cf}")
    await restore(ks, cf, "--repair", "full")

    restored, repaired, failed = await restore_repair_log(manager, servers, ks, cf)
    assert restored, f'No tablet of {cf} was restored'
    assert not failed, f'The repair of a tablet of {cf} failed: {failed}'
    assert repaired == restored, f'Not every tablet of {cf} was repaired: restored {restored}, repaired {repaired}'

    async with new_test_keyspace(manager, f"WITH REPLICATION = {{ 'replication_factor' : {topology.rf} }} AND tablets = {{'initial': 20 }}") as dst_ks:
        dst_cf = f'{cf}_restored'
        await cql.run_async(f"CREATE TABLE {dst_ks}.{dst_cf} (pk text primary key, value int)")
        await restore(dst_ks, dst_cf, "--source-keyspace", ks, "--source-table", cf, "--repair", "disabled")

        restored, repaired, _ = await restore_repair_log(manager, servers, dst_ks, dst_cf)
        assert restored, f'No tablet of {dst_cf} was restored'
        assert not repaired, f'{dst_cf} was repaired despite --repair disabled: {repaired}'


@pytest.mark.asyncio
async def test_nodetool_cluster_restore(manager: ScyllaClusterManager, object_storage):
    """
    Tests that nodetool cluster restore restores a cluster backup and waits for the restore to finish
    """
    topology = topo(rf = 3, nodes = 3, racks = 3, dcs = 1)
    await do_test_snapshot_on_all_nodes(manager, partial(run_nodetool_cluster_restore, object_storage, topology)
                                        , object_storage, True, True, topology)


@pytest.mark.asyncio
async def test_cluster_snapshot_backup_and_restore_by_tag_multidc(manager: ScyllaClusterManager, object_storage):
    """
    Tests that a cluster snapshot backup of several datacenters, each backed up to its own
    location, can be restored given only the snapshot name and the locations
    """
    topology = topo(rf = 2, nodes = 4, racks = 2, dcs = 2)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    s = servers[0]
    cql = manager.get_cql()

    snapshot_name = unique_name('snap_')
    locations = [{
        "datacenter": dc,
        "endpoint": object_storage.address,
        "bucket": object_storage.bucket_name,
        "prefix": unique_name(f'kokomo_{dc}_'),
    } for dc in sorted({srv.datacenter for srv in servers})]
    assert len(locations) == topology.dcs

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}} AND tablets = {{'initial': 8 }}") as ks:
        async with new_test_table(manager, ks, "pk text primary key, value int", "") as tbl:
            cf = tbl.split('.')[1]
            insert_stmt = cql.prepare(f"INSERT INTO {ks}.{cf} (pk, value) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.ALL
            await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(100)))

            await manager.api.take_cluster_snapshot(s.ip_addr, ks, tag=snapshot_name, tables=[cf])
            tid = await manager.api.backup_cluster_snapshot_to_locations(s.ip_addr, ks, snapshot_name, locations, tables=[cf])
            status = await manager.api.wait_task(s.ip_addr, tid)
            assert (status is not None) and (status['state'] == 'done'), f"Cluster backup failed: {status}"

            await cql.run_async(f"TRUNCATE {ks}.{cf}")

            tid = await manager.api.restore_tablets_multidc(s.ip_addr, ks, cf, snapshot_name, locations)
            status = await manager.api.wait_task(s.ip_addr, tid)
            assert (status is not None) and (status['state'] == 'done'), f"Restore of {ks}.{cf} via {s.ip_addr} failed: {status}"
            assert status['progress_total'] > 0
            assert status['progress_completed'] == status['progress_total']

            await check_mutation_replicas(cql, manager, servers, range(100), topology, logger, ks, cf)


@pytest.mark.asyncio
@pytest.mark.parametrize("topology, nr_rows, replicated_dcs", [
    pytest.param(topo(rf = 3, nodes = 3, racks = 3, dcs = 1), 100, None, id="default"),
    # The manifest must record the tablet count of the table when tablets, or the whole table, hold no data,
    # and when the backup names a datacenter the keyspace is not replicated to (SCYLLADB-6754).
    pytest.param(topo(rf = 3, nodes = 3, racks = 3, dcs = 1), 3, None, id="tablets_with_no_data"),
    pytest.param(topo(rf = 3, nodes = 3, racks = 3, dcs = 1), 0, None, id="table_with_no_data"),
    pytest.param(topo(rf = 1, nodes = 2, racks = 1, dcs = 2), 3, 1, id="unreplicated_dc"),
])
async def test_cluster_snapshot_backup_and_restore(manager: ScyllaClusterManager, object_storage, topology, nr_rows, replicated_dcs):
    """
    Tests a cluster snapshot reducing the snapshot sstable set by the current repair set for each tablet
    can be (fully) restored
    """
    await do_test_snapshot_on_all_nodes(manager, partial(run_cluster_backup_clear_and_restore, object_storage, topology,
                                                         nr_rows = nr_rows, replicated_dcs = replicated_dcs)
                                        , object_storage, True, True, topology, nr_rows, replicated_dcs)


@pytest.mark.asyncio
async def test_cluster_snapshot_backup_and_restore_several_nodes_per_rack(manager: ScyllaClusterManager, object_storage):
    """
    Tests a cluster snapshot reducing the snapshot sstable set by the current repair set for each tablet
    can be (fully) restored
    """
    topology = topo(rf = 2, nodes = 4, racks = 2, dcs = 1)
    await do_test_snapshot_on_all_nodes(manager, partial(run_cluster_backup_clear_and_restore, object_storage, topology)
                                        , object_storage, True, True, topology)

async def run_and_list_cluster_backup(object_storage, prefix: str, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str, servers: list[ServerInfo]):
    manifest = await run_cluster_backup(object_storage, prefix, manager, snapshot_name, ks, cf, servers)

    s = servers[0]
    # specify ks, cf and snapshot
    json1 = await manager.api.list_cluster_backup(s.ip_addr, ks,
                                                  object_storage.address, object_storage.bucket_name,
                                                  prefix, tables = [cf], snapshot=snapshot_name)
    # specify only ks and cf
    json2 = await manager.api.list_cluster_backup(s.ip_addr, ks,
                                                  object_storage.address, object_storage.bucket_name,
                                                  prefix, tables = [cf])
    # specify only ks
    json3 = await manager.api.list_cluster_backup(s.ip_addr, ks,
                                                  object_storage.address, object_storage.bucket_name,
                                                  prefix)
    # specify only prefix
    json4 = await manager.api.list_cluster_backup(s.ip_addr, None,
                                                  object_storage.address, object_storage.bucket_name,
                                                  prefix)

    # a whole keyspace and one of its tables, which the keyspace already covers
    json7 = await manager.api.client.post_json("/storage_service/tablets/backup/list", host=s.ip_addr,
                                               json={'locations': [{'endpoint': object_storage.address, 'bucket': object_storage.bucket_name, 'prefix': prefix}],
                                                     'tables': [{'keyspace': ks}, {'keyspace': ks, 'table': cf}]})

    # should get same result
    assert json1 == json2
    assert json1 == json3
    assert json1 == json4
    assert json1 == json7

    assert len(json1) == 1

    # specify another ks, cf
    json5 = await manager.api.list_cluster_backup(s.ip_addr, ks + '_apa',
                                                  object_storage.address, object_storage.bucket_name,
                                                  prefix, tables = [cf + '_ola'], snapshot=snapshot_name)

    assert len(json5) == 1
    assert 'manifests' not in json5[0]

    # specify another snap
    json6 = await manager.api.list_cluster_backup(s.ip_addr, ks,
                                                  object_storage.address, object_storage.bucket_name,
                                                  prefix, tables = [cf], snapshot=snapshot_name + '_olko')

    assert len(json6) == 1
    assert 'manifests' not in json6[0]

    back = json1[0]

    assert back['location']['bucket'] == object_storage.bucket_name
    assert len(back['manifests']) == 1
    mf = back['manifests'][0]
    assert mf['name'] == snapshot_name
    assert mf['datacenters'] == [ s.datacenter ]

    table = mf['table']
    assert table['table'] == cf
    assert table['keyspace'] == ks
    assert mf['num_sstables'] == len(manifest['sstables'])
    assert mf['size'] > 0

@pytest.mark.asyncio
async def test_list_cluster_snapshot_backup(manager: ScyllaClusterManager, object_storage):
    """
    Tests a cluster snapshot backup can be listed via API
    """
    await do_test_snapshot_on_all_nodes(manager, partial(run_and_list_cluster_backup, object_storage, unique_name('bk_')), object_storage)

async def run_and_list_cluster_backup_multi(object_storage, prefix: str, manager: ScyllaClusterManager, snapshot_name: str, ks: str, cf:str, servers: list[ServerInfo]):
    await run_and_list_cluster_backup(object_storage, prefix, manager, snapshot_name, ks, cf, servers)
    # now take another snapshot and back it up to the same place
    s = servers[0]
    snapshot_name2 = unique_name('snap_')
    await manager.api.take_cluster_snapshot(s.ip_addr, ks, tag=snapshot_name2, tables=[cf])
    await run_cluster_backup(object_storage, prefix, manager, snapshot_name2, ks, cf, servers)
    # the manifest of a table with no sstables has no 'sstables' key, and it lists as empty
    empty_cf = 'empty'
    await manager.get_cql().run_async(f"CREATE TABLE {ks}.{empty_cf} (pk int PRIMARY KEY)")
    snapshot_name3 = unique_name('snap_')
    await manager.api.take_cluster_snapshot(s.ip_addr, ks, tag=snapshot_name3, tables=[empty_cf])
    await run_cluster_backup(object_storage, prefix, manager, snapshot_name3, ks, empty_cf, servers)
    # specify only prefix
    json1 = await manager.api.list_cluster_backup(s.ip_addr, None,
                                                  object_storage.address, object_storage.bucket_name,
                                                  prefix)
    assert len(json1) == 1
    names = { manifest['name'] for manifest in json1[0]['manifests']}
    assert names == { snapshot_name, snapshot_name2, snapshot_name3 }
    empty = [manifest for manifest in json1[0]['manifests'] if manifest['name'] == snapshot_name3]
    assert len(empty) == 1 and empty[0]['num_sstables'] == 0 and empty[0]['size'] == 0, f"{empty}"
    # A snapshot filter selects manifests by key, so a malformed manifest of another
    # snapshot is never read, while a listing of all snapshots fails on it.
    object_storage.put_object(f'{prefix}/snapshots/{ks}/{cf}/{unique_name("broken_")}/manifest.json', b'not json')
    for list_ks, name in ((None, snapshot_name), (ks, snapshot_name2)):
        json2 = await manager.api.list_cluster_backup(s.ip_addr, list_ks, object_storage.address, object_storage.bucket_name,
                                                      prefix, snapshot=name)
        assert { manifest['name'] for manifest in json2[0]['manifests'] } == { name }
    with pytest.raises(HTTPError, match='Malformed manifest'):
        await manager.api.list_cluster_backup(s.ip_addr, None, object_storage.address, object_storage.bucket_name, prefix)


@pytest.mark.asyncio
async def test_list_cluster_snapshot_backup_multi_snapshots(manager: ScyllaClusterManager, object_storage):
    """
    Tests several cluster snapshot backups can be listed via API
    """
    await do_test_snapshot_on_all_nodes(manager, partial(run_and_list_cluster_backup_multi, object_storage, unique_name('bk_')), object_storage)


async def test_cluster_backup_holds_its_own_references(manager: ScyllaClusterManager, object_storage):
    """The backup's references are under refs/backups/{tag}/, one per sstable of the manifest,
    and the backup restores after the snapshot directories and the source keyspace are gone."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')
    prefix = unique_name('bk_')
    cf = 'test'
    ks_opts = f"WITH REPLICATION = {{ 'replication_factor' : {topology.rf} }} AND tablets = {{'initial': 4 }}"
    keys = range(100)

    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} (pk text primary key, value int)")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.{cf} (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in keys))
        await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
        manifest = await run_cluster_backup(object_storage, prefix, manager, tag, ks, cf, servers)

        # 'me-{generation}-big-TOC.txt' gives the generation
        backup = bucket_objects(object_storage, f'{prefix}/')
        expected_refs = {f"{prefix}/sstables/{sst['id']}/refs/backups/{tag}/{sst['toc_name'].split('-')[1]}" for sst in manifest['sstables']}
        assert expected_refs
        refs = {k for k in backup if '/refs/' in k}
        assert refs == expected_refs, f'Unexpected references of the backup: {sorted(refs ^ expected_refs)}'

        await clear_cluster_snapshot(manager, server, tag)
        await cql.run_async(f"DROP KEYSPACE {ks}")
        assert bucket_objects(object_storage, f'{prefix}/') == backup, 'Clearing the snapshot and dropping the keyspace changed the backup'

        async with new_test_keyspace(manager, ks_opts) as dst_ks:
            await cql.run_async(f"CREATE TABLE {dst_ks}.{cf} (pk text primary key, value int)")
            tid = await manager.api.restore_tablets(server.ip_addr, dst_ks, cf, tag, server.datacenter, object_storage.address, object_storage.bucket_name,
                                                    prefix=prefix, source_ks=ks, source_cf=cf)
            status = await manager.api.wait_task(server.ip_addr, tid)
            assert status is not None and status['state'] == 'done', f'Restore of the backup failed: {status}'
            await check_mutation_replicas(cql, manager, servers, keys, topology, logger, dst_ks, cf)


def bucket_objects(object_storage, prefix=''):
    '''The objects of the test bucket, or of one prefix of it, mapped to their sizes.
    Skips folder marker objects, such as the "sstables/" one create_bucket() puts in
    every s3 bucket (SCYLLADB-5060): Scylla never writes keys which end in "/".'''
    bucket = object_storage.get_resource().Bucket(object_storage.bucket_name)
    return {o.key: o.size for o in bucket.objects.filter(Prefix=prefix) if not o.key.endswith('/')}


def assert_objects_intact(expected, actual, what):
    for key, size in expected.items():
        assert actual.get(key) == size, f'{what}: object {key} was modified or removed'


def backup_sstable_ids(object_storage, manifests):
    '''The sstable identifiers listed in the manifests of a backup'''
    bucket = object_storage.get_resource().Bucket(object_storage.bucket_name)
    ids = set()
    for manifest in manifests:
        content = json.load(bucket.Object(manifest).get()['Body'])
        ids.update(sst['id'] for sst in content.get('sstables', []))
    return ids


async def sstables_registry_rows(cql, manager, servers, ks, cf):
    '''The system.sstables rows of a table. The table is node-local, so ask every node.
    node_owner is the second half of the partition key, hence the filtering'''
    table_id = await manager.get_table_or_view_id(ks, cf)
    rows = []
    for s in servers:
        host = (await wait_for_cql_and_get_hosts(cql, [s], time.time() + 60))[0]
        rows.extend(await cql.run_async(f"SELECT * FROM system.sstables WHERE table_id = {table_id} ALLOW FILTERING", host=host))
    return rows


@pytest.mark.parametrize("topology", [
        topo(rf = 1, nodes = 2, racks = 1, dcs = 1),
        topo(rf = 2, nodes = 2, racks = 2, dcs = 1),
    ])
async def test_restore_tablets_into_object_storage_keyspace(build_mode: str, manager: ScyllaClusterManager, object_storage, topology):
    '''Restore into a keyspace which keeps its sstables in the same bucket as the backup.
    The components are copied inside the object storage, so every restored sstable is a
    separate copy: it has to be registered and sealed under its own identifier, and it
    has to leave the backup and the objects of other tables of the bucket alone.'''

    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    cql = manager.get_cql()

    num_keys = 10
    tablet_count = 4
    cf = 'test'

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as src_ks:
        snap_name, manifests = await populate_and_backup(manager, cql, servers, object_storage, src_ks, cf,
                                                          f"WITH tablets = {{'min_tablet_count': {tablet_count}}}", num_keys)

    backup_objects = bucket_objects(object_storage)
    backup_ids = backup_sstable_ids(object_storage, manifests)

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf)) as ks:
        # The same tablet count as the backup, so that the restore does not resize the
        # table. A resize splits the restored sstables and a compaction merges them,
        # and an entry of a split or a compaction which is still running would be read
        # below as an entry the restore left unsealed.
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}}};")

        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, cf, snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done'), f'Restore failed: {status}'
        assert status['progress_total'] > 0
        assert status['progress_completed'] == status['progress_total']

        # Restore reverts the tablet hints it forced on the table, which lets the
        # balancer resize and rebalance it. Wait for that to settle: a migration in
        # flight would double-count the moving replica in check_mutation_replicas()
        await manager.api.quiesce_topology(servers[0].ip_addr)

        await check_mutation_replicas(cql, manager, servers, range(num_keys), topology, logger, ks, cf)

        # Rebalancing after the restore can leave entries of sstables which were
        # migrated away in the 'removing' status. They are deleted in the background,
        # so skip them.
        live = [r for r in await sstables_registry_rows(cql, manager, servers, ks, cf) if r.status != 'removing']
        assert live, 'No system.sstables entries after restore'
        assert all(r.status == 'sealed' for r in live), f'Non-sealed registry entries after restore: {live}'
        # A restored sstable is in the table's normal state, which the registry stores
        # as an empty state directory name. The backup sstable it was copied from is
        # opened in the upload state.
        assert all(not r.state for r in live), f'Registry entries in another state after restore: {live}'
        restored_ids = {str(r.sstable_id) for r in live}
        assert not restored_ids & backup_ids, f'Restored sstables reuse the identifiers of the backup: {restored_ids & backup_ids}'

        assert_objects_intact(backup_objects, bucket_objects(object_storage), 'restore')

        for s in servers:
            await manager.server_restart(s.server_id)
        cql = await reconnect_driver(manager)
        await check_mutation_replicas(cql, manager, servers, range(num_keys), topology, logger, ks, cf)


@pytest.mark.requires_error_injection
async def test_restore_tablets_object_storage_failure_cleanup(build_mode: str, manager: ScyllaClusterManager, object_storage):
    '''A restore which fails leaves behind, for every sstable it started to clone, a
    registry entry which was never sealed and a reference object. Boot time garbage
    collection has to remove both, and a retried restore has to complete.'''

    # Two nodes, because system_distributed uses SimpleStrategy with rf 3, and one
    # node cannot satisfy the QUORUM the backup and restore bookkeeping uses.
    topology = topo(rf = 1, nodes = 2, racks = 1, dcs = 1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    cql = manager.get_cql()

    num_keys = 12
    cf = 'test'

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as src_ks:
        snap_name, manifests = await populate_and_backup(manager, cql, servers, object_storage, src_ks, cf,
                                                          "WITH tablets = {'min_tablet_count': 4}", num_keys)

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int );")

        # Not one shot, and on every node: then every clone fails, so no sstable is
        # restored and no row says it was, and the restore always reports the injected
        # error. The restart below clears the injection, so the retry can succeed.
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, 'fail_clone_from_before_copy', one_shot=False)
                               for s in servers))

        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, cf, snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert (status is not None) and (status['state'] == 'failed'), f'Expected the restore to fail: {status}'
        assert 'Failing sstable clone' in status['error'], f'Restore failed for another reason: {status}'

        # Every clone failed after it had created its registry entry and its reference
        # object. That is what boot time garbage collection has to remove.
        assert bucket_objects(object_storage, 'sstables/'), 'The failed restore left nothing to clean up'

        for s in servers:
            await manager.server_restart(s.server_id)
        cql = await reconnect_driver(manager)

        # Nothing was restored, so there is nothing to move or to compact, but wait
        # for the balancer anyway: a tablet transition, and the compaction which
        # follows it, create entries of their own, which the check below would read
        # as entries the failed restore left.
        await manager.api.quiesce_topology(servers[0].ip_addr)

        rows = await sstables_registry_rows(cql, manager, servers, ks, cf)
        assert not rows, f'Registry entries of the failed restore survived the restart: {rows}'
        left_over = bucket_objects(object_storage, 'sstables/')
        assert not left_over, f'Objects of the failed restore survived the restart: {sorted(left_over)}'

        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, cf, snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done'), f'Retried restore failed: {status}'

        await manager.api.quiesce_topology(servers[0].ip_addr)
        await check_mutation_replicas(cql, manager, servers, range(num_keys), topology, logger, ks, cf)


async def test_restore_tablets_dropping_destination_keeps_backup(build_mode: str, manager: ScyllaClusterManager, object_storage):
    '''A copy made by a restore is a separate sstable, stored under its own prefix. So
    dropping the restored keyspace has to delete the objects of the copies only, and
    leave the rest of the bucket, the backup included, untouched.'''

    # Two nodes, because system_distributed uses SimpleStrategy with rf 3, and one
    # node cannot satisfy the QUORUM the backup and restore bookkeeping uses.
    topology = topo(rf = 1, nodes = 2, racks = 1, dcs = 1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    cql = manager.get_cql()

    num_keys = 10
    cf = 'test'

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as src_ks:
        snap_name, manifests = await populate_and_backup(manager, cql, servers, object_storage, src_ks, cf,
                                                          "WITH tablets = {'min_tablet_count': 4}", num_keys)

    backup_objects = bucket_objects(object_storage)

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int );")

        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, cf, snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done'), f'Restore failed: {status}'

        # The restore reports done while the balancer still moves the restored
        # tablets. A migration which lands after the drop below adds one more
        # reference to the restored objects, and nothing deletes it later.
        await manager.api.quiesce_topology(servers[0].ip_addr)

        restored_ids = {str(r.sstable_id) for r in await sstables_registry_rows(cql, manager, servers, ks, cf)}
        assert restored_ids, 'No system.sstables entries after restore'

    # Leaving the context dropped the restored keyspace. Restart the nodes, so that
    # boot time garbage collection removes what the drop left behind.
    for s in servers:
        await manager.server_restart(s.server_id)
    await reconnect_driver(manager)

    objects_after_drop = bucket_objects(object_storage)
    assert_objects_intact(backup_objects, objects_after_drop, 'drop of the restored keyspace')
    left_over = {key for key in objects_after_drop if key.startswith('sstables/') and key.split('/')[1] in restored_ids}
    assert not left_over, f'Objects of the dropped restored keyspace were not removed: {sorted(left_over)}'


def endpoint_conf_with_spare(object_storage, spare_name):
    '''The endpoint configuration of the object storage of a test, plus a second
    endpoint which is never contacted. Lets a test name an endpoint which the cluster
    knows and no table uses.'''
    conf = object_storage.create_endpoint_conf()
    spare = dict(conf[0])
    spare['name'] = spare_name
    return conf + [spare]


async def test_restore_tablets_from_another_endpoint(manager: ScyllaClusterManager, object_storage):
    '''An object storage copies an object within one endpoint, so a table which keeps
    its sstables on one endpoint cannot be restored from a backup on another one. The
    restore API has to reject that, instead of letting every tablet fail on its own.'''

    topology = topo(rf = 1, nodes = 1, racks = 1, dcs = 1)
    # TEST-NET-1, so that a restore which is not rejected fails visibly instead of
    # reaching the object storage of the test under another name.
    spare_endpoint = 'http://192.0.2.1:9000'
    servers, _ = await create_cluster(topology, manager, logger, object_storage,
                                      extra_config={'object_storage_endpoints': endpoint_conf_with_spare(object_storage, spare_endpoint)})
    cql = manager.get_cql()
    cf = 'test'

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int );")

        with pytest.raises(HTTPError, match='cannot copy across endpoints'):
            await manager.api.restore_tablets(servers[0].ip_addr, ks, cf, 'no-such-snapshot', servers[0].datacenter,
                                              spare_endpoint, object_storage.bucket_name, ['no-such-manifest.json'])

        # The rejection is about the endpoint, not about restoring into an
        # object-storage keyspace: the same call with the endpoint of the table gets
        # past the check and fails on the manifest which does not exist.
        with pytest.raises(HTTPError) as failure:
            await manager.api.restore_tablets(servers[0].ip_addr, ks, cf, 'no-such-snapshot', servers[0].datacenter,
                                              object_storage.address, object_storage.bucket_name, ['no-such-manifest.json'])
        assert 'cannot copy across endpoints' not in str(failure.value)


async def test_legacy_restore_into_object_storage_keyspace(manager: ScyllaClusterManager, s3_storage):
    '''/storage_service/restore does not support a table on object storage. The request
    must fail before the restore task starts, and the error must point to
    /storage_service/tablets/restore.'''

    object_storage = s3_storage
    topology = topo(rf = 1, nodes = 1, racks = 1, dcs = 1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    cql = manager.get_cql()
    cf = 'test'

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int );")
        with pytest.raises(HTTPError, match='tablets/restore'):
            await manager.api.restore(servers[0].ip_addr, ks, cf, object_storage.address, object_storage.bucket_name,
                                      'no-such-prefix', ['no-such-sstable-TOC.txt'])


def sstable_refs(object_storage, sid):
    '''The reference names of one sstable, relative to its sstables/{sid}/refs/ prefix'''
    prefix = f'sstables/{sid}/refs/'
    return {key[len(prefix):] for key in bucket_objects(object_storage, prefix)}


def craft_in_place_backup(object_storage, backup_prefix, manifest_key, tag):
    '''Create by hand a backup in the unified layout, like a backup of a table on object
    storage: the components under sstables/{sstable_id}/{component}, and a backup
    reference sstables/{sstable_id}/refs/backups/{tag}/{generation} for each sstable.
    The manifest still names each sstable by its TOC name, which gives the generation,
    version and format.

    The components are copied from a backup of a local table, whose component names
    contain the generation. Returns the components, the backup references, and the
    key of the manifest relative to the sstables/ prefix.'''
    resource = object_storage.get_resource()
    bucket = resource.Bucket(object_storage.bucket_name)
    manifest = json.load(bucket.Object(manifest_key).get()['Body'])
    components = {}
    backup_refs = set()
    for sst in manifest['sstables']:
        # 'me-{generation}-big-TOC.txt' gives the prefix of the component names and the generation
        stem = sst['toc_name'].removesuffix('TOC.txt')
        generation = stem.split('-')[1]
        for o in bucket.objects.filter(Prefix=f'{backup_prefix}/{stem}'):
            key = f"sstables/{sst['id']}/{os.path.basename(o.key).removeprefix(stem)}"
            resource.Object(object_storage.bucket_name, key).copy_from(
                    CopySource={'Bucket': object_storage.bucket_name, 'Key': o.key})
            components[key] = o.size
        ref = f"sstables/{sst['id']}/refs/backups/{tag}/{generation}"
        resource.Object(object_storage.bucket_name, ref).put(Body=b'')
        backup_refs.add(ref)

    # The restore reads the manifest relative to the location it is given, and that
    # location is the location of the table itself, which is what says the components
    # were not copied anywhere.
    in_place_manifest = f'sstables/{manifest_key}'
    resource.Object(object_storage.bucket_name, in_place_manifest).copy_from(
            CopySource={'Bucket': object_storage.bucket_name, 'Key': manifest_key})
    return components, backup_refs, manifest_key


@pytest.mark.parametrize("topology", [
        topo(rf = 1, nodes = 2, racks = 1, dcs = 1),
        # One node per rack: the restore bookkeeping is rack scoped, so a rack with two
        # replicas in it is not a configuration a backup can be restored from.
        topo(rf = 2, nodes = 2, racks = 2, dcs = 1),
    ])
async def test_restore_tablets_shares_components_left_in_place(build_mode: str, manager: ScyllaClusterManager, s3_storage, topology):
    '''Restore of a backup in the unified layout, in the location of the restored table,
    copies nothing. The restore registers each sstable with the sstable_id of the backup
    sstable and adds a node reference. Each replica which restores an sstable adds one
    node reference. After the drop of the restored keyspace, the backup reference
    keeps the components.

    The test creates the backup by hand, because no backup writes the unified layout
    yet. S3 only: the test creates the backup with the S3 API, and the GCS server of the
    tests does not provide the S3 API.'''

    object_storage = s3_storage
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    cql = manager.get_cql()

    num_keys = 10
    tablet_count = 4
    cf = 'test'

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as src_ks:
        snap_name, _ = await populate_and_backup(manager, cql, servers, object_storage, src_ks, cf,
                                                  f"WITH tablets = {{'min_tablet_count': {tablet_count}}}", num_keys)

    crafted = {}
    backup_refs = set()
    manifests = []
    for s in servers:
        components, refs, manifest = craft_in_place_backup(object_storage, f'{s.server_id}/{snap_name}',
                                                           f'{s.server_id}/{snap_name}/manifest.json', snap_name)
        crafted |= components
        backup_refs |= refs
        manifests.append(manifest)
    assert crafted, 'The backup lists no sstable'
    backup_ids = backup_sstable_ids(object_storage, [f'sstables/{m}' for m in manifests])

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf)) as ks:
        # The same tablet count as the backup, so that the restore does not resize the
        # table. A resize splits the restored sstables and a compaction merges them, and
        # the check below would read either as a copy made by the restore.
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}}};")
        await asyncio.gather(*(manager.api.disable_autocompaction(s.ip_addr, ks, cf) for s in servers))

        # The location of the backup is the location of the table, which is what tells
        # the restore that the components were not copied anywhere.
        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, cf, snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests, 'sstables')
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert (status is not None) and (status['state'] == 'done'), f'Restore failed: {status}'

        await manager.api.quiesce_topology(servers[0].ip_addr)

        # Rebalancing after the restore can leave entries of sstables which were migrated
        # away in the 'removing' status. They are deleted in the background, so skip them.
        live = [r for r in await sstables_registry_rows(cql, manager, servers, ks, cf) if r.status != 'removing']
        assert live, 'No system.sstables entries after restore'
        assert all(r.status == 'sealed' for r in live), f'Non-sealed registry entries after restore: {live}'
        restored_ids = {str(r.sstable_id) for r in live}
        assert restored_ids <= backup_ids, f'The restore did not share the components of the backup sstables: {restored_ids - backup_ids}'

        components = {key: size for key, size in bucket_objects(object_storage, 'sstables/').items()
                      if '/refs/' not in key and not key.endswith('manifest.json')}
        assert components == crafted, 'The restore copied components which were already in place'

        # Every replica which restored an sstable references it, next to the backup
        # reference. A replica which restored it is a registry entry, so
        # the two counts have to match.
        for sid, replicas in Counter(str(r.sstable_id) for r in live).items():
            refs = sstable_refs(object_storage, sid)
            node_refs = {r for r in refs if r.startswith('nodes/')}
            assert len(node_refs) == replicas, f'sstable {sid} has {len(node_refs)} node references for {replicas} replicas: {sorted(refs)}'
            assert refs - node_refs, f'sstable {sid} lost the backup reference: {sorted(refs)}'

        restored = {x.pk: x.value for x in await cql.run_async(f"SELECT pk, value FROM {ks}.{cf};")}
        assert restored == {str(i): i for i in range(num_keys)}, f'Unexpected contents after restore: {len(restored)} rows'

    # Leaving the context dropped the restored keyspace. It only owned node references, so
    # the drop has to remove those and leave the components alone: the backup reference
    # still holds them. The drop deletes them in the background, hence the wait.
    async def node_refs_gone():
        return all(not any(r.startswith('nodes/') for r in sstable_refs(object_storage, sid)) for sid in restored_ids) or None
    await wait_for(node_refs_gone, time.time() + 120)

    left = bucket_objects(object_storage)
    assert_objects_intact(crafted, left, 'drop of the restored keyspace')
    assert backup_refs <= left.keys(), f'The drop removed backup references: {sorted(backup_refs - left.keys())}'


async def test_restore_tablets_fails_when_the_backup_does_not_hold_the_components(build_mode: str, manager: ScyllaClusterManager, s3_storage):
    '''Restore of a backup in the unified layout shares the components, so the backup
    must hold them. Here only another backup holds them. A restore sees
    the same when its backup is dropped while the restore runs. The restore must fail
    and remove its node references and registry entries. The components must stay,
    because the other backup holds them.

    S3 only: the test creates the backup with the S3 API, and the GCS server of the
    tests does not provide the S3 API.'''

    object_storage = s3_storage
    topology = topo(rf = 1, nodes = 2, racks = 1, dcs = 1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    cql = manager.get_cql()

    num_keys = 10
    tablet_count = 4
    cf = 'test'

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}") as src_ks:
        snap_name, _ = await populate_and_backup(manager, cql, servers, object_storage, src_ks, cf,
                                                  f"WITH tablets = {{'min_tablet_count': {tablet_count}}}", num_keys)

    other_backup = unique_name('other_')
    crafted = {}
    manifests = []
    for s in servers:
        components, _, manifest = craft_in_place_backup(object_storage, f'{s.server_id}/{snap_name}',
                                                        f'{s.server_id}/{snap_name}/manifest.json', other_backup)
        crafted |= components
        manifests.append(manifest)
    assert crafted, 'The backup lists no sstable'
    backup_ids = backup_sstable_ids(object_storage, [f'sstables/{m}' for m in manifests])

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( pk text primary key, value int ) WITH tablets = {{'min_tablet_count': {tablet_count}}};")

        tid = await manager.api.restore_tablets(servers[0].ip_addr, ks, cf, snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, manifests, 'sstables')
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert (status is not None) and (status['state'] == 'failed'), f'Expected the restore to fail: {status}'
        assert snap_name in status['error'] and any(sid in status['error'] for sid in backup_ids), f'Restore failed for another reason: {status}'

        rows = await sstables_registry_rows(cql, manager, servers, ks, cf)
        assert not rows, f'The failed restore left registry entries: {rows}'
        for sid in backup_ids:
            refs = sstable_refs(object_storage, sid)
            assert not any(r.startswith('nodes/') for r in refs), f'The failed restore left node references of sstable {sid}: {sorted(refs)}'
        assert_objects_intact(crafted, bucket_objects(object_storage), 'the failed restore')
async def prepare_write_workload(cql, table_name, flush=True, n: int = None):
    """write some data"""
    keys = list(range(n if n else 100))
    c1_values = ['value1']
    c2_values = ['value2']

    statement = cql.prepare(f"INSERT INTO {table_name} (key, c1, c2) VALUES (?, ?, ?)")
    statement.consistency_level = ConsistencyLevel.ALL

    await asyncio.gather(*[cql.run_async(statement, params) for params in
                           list(map(lambda x, y, z: [x, y, z], keys,
                                    itertools.cycle(c1_values),
                                    itertools.cycle(c2_values)))]
                                    )

    if flush:
        await nodetool.flush(cql, table_name)

def object_storage_keys(object_storage):
    return set(o.key for o in object_storage.get_resource().Bucket(object_storage.bucket_name).objects.all())

# A cluster snapshot attempt's reference: "refs/snapshot-{tag}/{attempt}/{gen}".
snapshot_ref_regex = re.compile(r'sstables/(?P<sid>[^/]+)/refs/snapshot-(?P<tag>[^/]+)/(?P<attempt>[^/]+)/(?P<gen>[^/]+)')

def snapshot_ref_gens(keys, tag):
    """Map sid -> generation for all snapshot references of the given tag."""
    refs = dict()
    for k in keys:
        m = snapshot_ref_regex.fullmatch(k)
        if m and m.group('tag') == tag:
            refs[m.group('sid')] = m.group('gen')
    return refs, snapshot_ref_regex

def snapshot_ref_attempts(keys, tag):
    """The attempts that hold references of the given tag."""
    attempts = set()
    for k in keys:
        m = snapshot_ref_regex.fullmatch(k)
        if m and m.group('tag') == tag:
            attempts.add(m.group('attempt'))
    return attempts

def snapshot_attempt_rows(cql, tag, cl=ConsistencyLevel.QUORUM):
    return list(cql.execute(SimpleStatement(f"SELECT attempt, committed, taken_by_backup FROM system_distributed.snapshot_attempts WHERE tag = '{tag}'",
                                            consistency_level=cl)))

def snapshot_rows_name(cql, tag, cl=ConsistencyLevel.QUORUM):
    """The name the tag's catalog rows are written under: the committed
    attempt's "{tag}/{attempt}". Falls back to the tag for a tag that was
    never snapshotted, so callers can assert that nothing was written."""
    committed = [r.attempt for r in snapshot_attempt_rows(cql, tag, cl) if r.committed]
    assert len(committed) <= 1, f'tag {tag} has several committed attempts: {committed}'
    return f'{tag}/{committed[0]}' if committed else tag

def snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers):
    name = snapshot_rows_name(cql, tag)
    rows = []
    for dc, rack in {(s.datacenter, s.rack) for s in servers}:
        rows.extend(cql.execute(f"""
                    SELECT * FROM system_distributed.snapshot_sstables WHERE
                    snapshot_name = '{name}' AND \"keyspace\" = '{ks}' AND
                    \"table\" = '{cf}' AND datacenter = '{dc}' AND rack = '{rack}'
                    """))
    return rows

def snapshot_commit_rows(cql, tag):
    return list(cql.execute(SimpleStatement(f"SELECT * FROM system_distributed.snapshots WHERE name = '{tag}'",
                                            consistency_level=ConsistencyLevel.QUORUM)))

async def wait_node_refs_gone(object_storage, sids):
    """destroy() of compacted-away sstables runs asynchronously: wait until
    the live node references of the given sids disappear."""
    async def gone():
        live = [k for k in object_storage_keys(object_storage)
                if '/refs/nodes/' in k and k.split('/')[1] in sids]
        return None if live else True
    await wait_for(gone, time.time() + 60)

def assert_snapshot_committed_and_consistent(cql, object_storage, tag, ks, cf, servers):
    """The snapshot is committed, exactly one attempt is committed and no
    other attempt is left in the snapshot_attempts table or in the bucket, and the catalog
    enumerates exactly the referenced sstables. Returns the tag's sid ->
    generation map."""
    assert len(snapshot_commit_rows(cql, tag)) == 1
    attempts = snapshot_attempt_rows(cql, tag)
    assert [r.committed for r in attempts] == [True], f'unexpected attempt for {tag}: {attempts}'
    keys = object_storage_keys(object_storage)
    assert snapshot_ref_attempts(keys, tag) == {str(attempts[0].attempt)}, \
        f'references of {tag} belong to {snapshot_ref_attempts(keys, tag)}, expected only the committed attempt'
    refs,_ = snapshot_ref_gens(keys, tag)
    assert refs
    rows = snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers)
    assert {str(r.sstable_id) for r in rows} == set(refs)
    assert len(rows) == len(refs)
    return refs

async def test_cluster_snapshot_object_storage_table(manager: ScyllaClusterManager, object_storage):
    """A cluster snapshot of a table on object storage must create exactly one
    reference object per snapshotted sstable, commit the snapshot in the
    catalog, enumerate in it exactly the referenced sstables, and copy no
    data."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    # Tablet migration reference-shares sstables (two references, one sid),
    # which would skew the reference/row bookkeeping below.
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))

            keys_before = object_storage_keys(object_storage)
            await manager.api.take_cluster_snapshot(servers[0].ip_addr, ks, tag=tag, tables=[cf])
            keys_after = object_storage_keys(object_storage)

            # Nothing was copied or deleted: the only new objects are the references.
            added = keys_after - keys_before
            refs,snapshot_ref_regex = snapshot_ref_gens(added, tag)
            assert refs, 'The snapshot created no references'
            non_refs = sorted(k for k in added if not snapshot_ref_regex.fullmatch(k))
            assert not non_refs, f'The snapshot created non-reference objects: {non_refs}'
            assert not (keys_before - keys_after), 'The snapshot deleted objects'

            # The coordinator committed the snapshot.
            assert len(snapshot_commit_rows(cql, tag)) == 1

            rows = snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers)
            assert {str(r.sstable_id) for r in rows} == set(refs)
            assert len(rows) == len(refs)
            for r in rows:
                assert r.state == 1, f'expected local state for {r.sstable_id}, got {r.state}'
                assert refs[str(r.sstable_id)] == r.toc_name.split('-')[1]

@pytest.mark.requires_error_injection
async def test_cluster_snapshot_fails_when_table_dropped_mid_operation(manager: ScyllaClusterManager, object_storage):
    """A table dropped while its cluster snapshot request is in flight must
    fail the request without writing the snapshot commit marker."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    cql = manager.get_cql()
    tag = unique_name('snap_')

    coordinator_host = await get_topology_coordinator(manager)
    coordinator = None
    for s in servers:
        if str(coordinator_host) == str(await manager.get_host_id(s.server_id)):
            coordinator = s
            break
    assert coordinator is not None

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        cf = unique_name('t_')
        cql.execute(f"CREATE TABLE {ks}.{cf} (key int, c1 text, c2 text, PRIMARY KEY (key))")
        await prepare_write_workload(cql, f"{ks}.{cf}", flush=False)
        await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))

        # Pause the coordinator between its prepare step and the node RPCs,
        # drop the table during the pause.
        await manager.api.enable_injection(coordinator.ip_addr, 'snapshot_table_wait', one_shot=True)
        snap_task = asyncio.create_task(manager.api.take_cluster_snapshot(servers[0].ip_addr, ks, tag=tag, tables=[cf]))
        await manager.api.wait_for_injection_enter(coordinator.ip_addr, 'snapshot_table_wait')
        cql.execute(f"DROP TABLE {ks}.{cf}")
        await manager.api.message_injection(coordinator.ip_addr, 'snapshot_table_wait')

        with pytest.raises(HTTPError, match="dropped during the operation"):
            await snap_task
        assert not snapshot_commit_rows(cql, tag), 'A failed snapshot must not commit'

        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl2:
            cf2 = tbl2.split('.')[1]
            await prepare_write_workload(cql, tbl2, flush=False)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))

            await manager.api.take_cluster_snapshot(servers[0].ip_addr, ks, tag=tag, tables=[cf2])
            assert len(snapshot_commit_rows(cql, tag)) == 1
            # The retake is a new attempt with its own schema rows; the failed
            # attempt's rows were collected and it is gone from the snapshot_attempts table.
            attempts = snapshot_attempt_rows(cql, tag)
            assert [r.committed for r in attempts] == [True], f'unexpected attempt for {tag}: {attempts}'
            names = {r.table_name for r in cql.execute(
                f"SELECT table_name FROM system_distributed.snapshot_tables WHERE snapshot_name = '{snapshot_rows_name(cql, tag)}'")}
            assert names == {cf2}

async def test_object_storage_snapshot_pins_sstables(manager: ScyllaClusterManager, object_storage):
    """Snapshotted sstables must survive compaction: destroying the live
    sstable removes only its node reference, the component objects stay
    pinned by the snapshot reference, and boot-time garbage collection after
    a restart does not reap the objects either."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    # Tablet migration reference-shares sstables (two references, one sid),
    # which would skew the reference/row bookkeeping below.
    await manager.disable_tablet_balancing()
    server = servers[0]
    cql = manager.get_cql()
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            # Two flushed generations so major compaction rewrites them.
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await prepare_write_workload(cql, tbl, flush=False)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))

            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
            refs,_ = snapshot_ref_gens(object_storage_keys(object_storage), tag)
            assert refs

            await asyncio.gather(*(manager.api.keyspace_compaction(s.ip_addr, ks) for s in servers))

            await wait_node_refs_gone(object_storage, refs)

            def component_keys(sid):
                return [k for k in object_storage_keys(object_storage)
                        if k.startswith(f'sstables/{sid}/') and '/refs/' not in k]

            # The components are still pinned by the snapshot references.
            for sid in refs:
                assert component_keys(sid), f'components of snapshotted sstable {sid} were deleted'

            # A restart's boot-time garbage collection must not reap them.
            await manager.server_restart(server.server_id)
            cql = await reconnect_driver(manager)
            for sid in refs:
                assert component_keys(sid), f'boot GC deleted components of snapshotted sstable {sid}'
            # The live table is intact.
            assert len(list(cql.execute(f"SELECT key FROM {tbl}"))) == 100

async def test_object_storage_per_node_snapshot_rejected(manager: ScyllaClusterManager, object_storage):
    """The per-node snapshot API cannot take an object-storage snapshot,
    so it must be rejected with an error pointing at the cluster
    snapshot API."""
    topology = topo(rf=1, nodes=1, racks=1, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    server = servers[0]
    cql = manager.get_cql()

    async with new_test_keyspace(manager, keyspace_options(object_storage) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            await prepare_write_workload(cql, tbl, flush=False)
            await manager.api.flush_keyspace(server.ip_addr, ks)
            with pytest.raises(HTTPError, match='cluster snapshot API'):
                await manager.api.take_snapshot(server.ip_addr, ks, unique_name('snap_'))
            # A TTL on the per-node API must get the same clean rejection, not
            # an internal error.
            with pytest.raises(HTTPError, match='cluster snapshot API'):
                await manager.api.take_snapshot(server.ip_addr, ks, unique_name('snap_'), ttl='1d')
            assert not any('/refs/snapshot-' in k for k in object_storage_keys(object_storage))

@pytest.mark.requires_error_injection
@pytest.mark.parametrize("injection", ["object_storage_snapshot_after_rows", "object_storage_snapshot_after_refs"])
async def test_object_storage_snapshot_failure_cleanup(manager: ScyllaClusterManager, object_storage, injection):
    """An attempt that fails between writing the catalog rows and creating
    the references (or right after the references) leaves uncommitted rows,
    and possibly references, behind under its own name; the topology
    coordinator then retries the operation as a new attempt, commits it and
    collects the failed one: its references released, its rows deleted, and
    the snapshot consistent."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    # Tablet migration reference-shares sstables (two references, one sid),
    # which would skew the reference/row bookkeeping below.
    await manager.disable_tablet_balancing()
    server = servers[0]
    cql = manager.get_cql()
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))

            log_marks = []
            for s in servers:
                log = await manager.server_open_log(s.server_id)
                log_marks.append((log, await log.mark()))

            # Fail the first attempt on every node; the one-shot injections
            # disarm themselves, so the coordinator's retry succeeds as a
            # second attempt and collects the first after committing.
            await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, injection, one_shot=True) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])

            # The coordinator may have moved, so we search the marks of every node.
            # The state check below shows that only the committed attempt survived.
            matches = []
            for log, mark in log_marks:
                matches += await log.grep(f"snapshot '{tag}': attempt ", from_mark=mark)
            assert len(matches) >= 2, f'expected a failed attempt and a retry to be minted, found {len(matches)}'

            # The final snapshot is committed and consistent: the catalog
            # enumerates exactly the referenced sstables, nothing leftover.
            assert_snapshot_committed_and_consistent(cql, object_storage, tag, ks, cf, servers)

async def test_object_storage_snapshot_duplicate_tag_rejected(manager: ScyllaClusterManager, object_storage):
    """Retaking the tag of a committed snapshot must be rejected before the
    topology operation is created."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    # Tablet migration reference-shares sstables (two references, one sid),
    # which would skew the reference/row bookkeeping below.
    await manager.disable_tablet_balancing()
    server = servers[0]
    cql = manager.get_cql()
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
            refs,_ = snapshot_ref_gens(object_storage_keys(object_storage), tag)
            rows = snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers)

            # A different sstable set under the same tag must be rejected
            await prepare_write_workload(cql, tbl, flush=False)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            with pytest.raises(HTTPError, match='already exists'):
                await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])

            # This leaves the committed snapshot untouched.
            assert snapshot_ref_gens(object_storage_keys(object_storage), tag)[0] == refs
            new_rows = snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers)
            assert {str(r.sstable_id) for r in new_rows} == {str(r.sstable_id) for r in rows}

@pytest.mark.requires_error_injection
async def test_object_storage_snapshot_concurrent_duplicate_tag(manager: ScyllaClusterManager, object_storage):
    """Two concurrent cluster snapshots with the same tag: the API-layer
    duplicate check cannot see a request that has not committed yet, so both
    pass it and queue up. The topology coordinator must reject the second at
    execution time."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    tag = unique_name('snap_')

    coordinator_host = await get_topology_coordinator(manager)
    coordinator = None
    for s in servers:
        if str(coordinator_host) == str(await manager.get_host_id(s.server_id)):
            coordinator = s
            break
    assert coordinator is not None
    log = await manager.server_open_log(coordinator.server_id)

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))

            # Stall the first request inside the topology operation, before
            # its RPCs, so the tag stays uncommitted while the second request
            # passes the API-layer duplicate check and queues up behind it.
            await manager.api.enable_injection(coordinator.ip_addr, 'snapshot_table_wait', one_shot=True)
            first = asyncio.create_task(
                manager.api.take_cluster_snapshot(servers[0].ip_addr, ks, tag=tag, tables=[cf]))
            await manager.api.wait_for_injection_enter(coordinator.ip_addr, 'snapshot_table_wait')

            # snapshot_ctl serializes snapshot
            # operations per node, so a same-node request would just wait for
            # the first at the API layer and never race it, use a different one.
            second = asyncio.create_task(
                manager.api.take_cluster_snapshot(servers[1].ip_addr, ks, tag=tag, tables=[cf]))

            # The second request must be enqueued before the first is released,
            # or this test degenerates into the plain API-layer rejection. The
            # first request's id is dropped from the queue when its transition
            # starts.
            async def second_request_enqueued():
                rows = await cql.run_async("SELECT global_requests FROM system.topology")
                return any(r.global_requests for r in rows) or None
            await wait_for(second_request_enqueued, time.time() + 60)

            mark = await log.mark()
            await manager.api.message_injection(coordinator.ip_addr, 'snapshot_table_wait')

            await first
            with pytest.raises(HTTPError, match='already exists'):
                await second

            # the coordinator saw the failed request and refused to write its commit marker.
            await log.wait_for('not writing the snapshot commit marker', from_mark=mark)

            assert_snapshot_committed_and_consistent(cql, object_storage, tag, ks, cf, servers)

async def fabricate_failed_snapshot_attempt(cql, object_storage, tag, ks, cf, server, host_id, host):
    """Fabricate the residue of a crashed snapshot attempt for this
    node: an uncommitted snapshot_attempts row, the schema row the coordinator
    writes before the RPCs, reference objects in the bucket and
    catalog rows under the attempt's name (exactly what a crash
    between the refs and the coordinator's commit leaves behind).
    The collector enumerates the tables from the schema rows and the
    residue partitions from the snapshot_nodes row.
    Returns the attempt's catalog name and the node's sid -> generation map."""
    # Collect this node's live sstables from its
    # node references, and the version/format for fabricating parseable
    # toc_names.
    node_ref_regex = re.compile(r'sstables/(?P<sid>[^/]+)/refs/nodes/(?P<host>[^/]+)/(?P<gen>[^/]+)')
    node_ssts = {m.group('sid'): m.group('gen')
                 for k in object_storage_keys(object_storage)
                 if (m := node_ref_regex.fullmatch(k)) and m.group('host') == str(host_id)}
    assert node_ssts
    reg_row = (await cql.run_async("SELECT version, format FROM system.sstables LIMIT 1", host=host))[0]

    failed_attempt = uuid.uuid1()
    failed_name = f'{tag}/{failed_attempt}'
    table_id = (await cql.run_async("SELECT id FROM system_schema.tables WHERE keyspace_name = %s AND table_name = %s", [ks, cf]))[0].id
    await cql.run_async("INSERT INTO system_distributed.snapshot_attempts (tag, attempt, committed) VALUES (%s, %s, false)",
                        [tag, failed_attempt])
    await cql.run_async("INSERT INTO system_distributed.snapshot_tables (snapshot_name, keyspace_name, table_name, table_id, type, table_schema)"
                        " VALUES (%s, %s, %s, %s, 0, 'fabricated')",
                        [failed_name, ks, cf, table_id])
    await cql.run_async("INSERT INTO system_distributed.snapshot_nodes (snapshot_name, datacenter, rack, node) VALUES (%s, %s, %s, %s)",
                        [failed_name, server.datacenter, server.rack, uuid.UUID(str(host_id))])
    for sid, gen in node_ssts.items():
        object_storage.put_object(f'sstables/{sid}/refs/snapshot-{failed_name}/{gen}')
    insert = cql.prepare(f"""
        INSERT INTO system_distributed.snapshot_sstables
        (snapshot_name, "keyspace", "table", datacenter, rack, first_token, sstable_id,
         last_token, toc_name, prefix, node, tablet, state, repaired_at, data_size, index_size)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""")
    for i, (sid, gen) in enumerate(node_ssts.items()):
        toc_name = f'{reg_row.version}-{gen}-{reg_row.format}-TOC.txt'
        await cql.run_async(insert, [failed_name, ks, cf, server.datacenter, server.rack, i, uuid.UUID(sid),
                                     i, toc_name, '', uuid.UUID(str(host_id)), 0, 1, 0, 0, 0])
    return failed_name, node_ssts


async def test_object_storage_snapshot_residue_release_unpins_sstables(manager: ScyllaClusterManager, object_storage):
    """A crashed attempt leaves references that keep pinning sstables compacted
    away afterwards. Retaking the tag must release them fully and delete the
    pinned components."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    server = servers[0]
    host0 = host_ids[server.server_id]
    cql = manager.get_cql()
    h0 = (await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60))[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            # Two flushed generations so major compaction rewrites them.
            await asyncio.gather(*(manager.api.disable_autocompaction(s.ip_addr, ks) for s in servers))
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await prepare_write_workload(cql, tbl, flush=False)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))

            _, node0_ssts = await fabricate_failed_snapshot_attempt(cql, object_storage, tag, ks, cf, server, host0, h0)

            # Compact the sstables away: their node references disappear, but
            # the fabricated snapshot references keep the components pinned.
            await asyncio.gather(*(manager.api.keyspace_compaction(s.ip_addr, ks) for s in servers))

            await wait_node_refs_gone(object_storage, node0_ssts)

            keys = object_storage_keys(object_storage)
            for sid in node0_ssts:
                assert any(k.startswith(f'sstables/{sid}/') and '/refs/' not in k for k in keys), \
                    f'components of pinned sstable {sid} were deleted prematurely'

            # Retaking the tag commits a new attempt and collects the failed one
            # from the snapshot_attempts table, releasing the pinned sstables.
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])

            keys = object_storage_keys(object_storage)
            for sid in node0_ssts:
                leftovers = [k for k in keys if k.startswith(f'sstables/{sid}/')]
                assert not leftovers, f'released sstable {sid} left objects behind: {leftovers}'

            assert_snapshot_committed_and_consistent(cql, object_storage, tag, ks, cf, servers)

async def test_object_storage_backup_tag_validation(manager: ScyllaClusterManager, object_storage):
    """The backup API auto-snapshots through storage_proxy directly, bypassing
    the cluster-snapshot entry point, so it must run the same object-storage
    preconditions. A tag that cannot name reference objects is rejected before
    the topology request is created."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    server = servers[0]
    cql = manager.get_cql()

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            with pytest.raises(HTTPError):
                await manager.api.backup_cluster_snapshot(server.ip_addr, ks, 'bad/tag', server.datacenter,
                                                          object_storage.address, object_storage.bucket_name,
                                                          'backup_prefix', tables=[cf])
            assert not snapshot_catalog_sstable_rows(cql, 'bad/tag', ks, cf, servers)


@pytest.mark.requires_error_injection
async def test_snapshot_ttl_via_nodetool(manager: ScyllaClusterManager):
    '''Take snapshots with `scylla nodetool snapshot --ttl` and check that the ttl
    reaches the node: it is recorded as expires_at in the snapshot manifest, an invalid
    value is rejected, and the snapshot is deleted when it expires.'''

    server = await manager.server_add(cmdline=['--logger-log-level', 'snapshots=debug'])
    cql = manager.get_cql()
    cf = 'test_cf'
    workdir = await manager.server_get_workdir(server.server_id)

    def manifest(ks, tag):
        cf_dir = os.listdir(f'{workdir}/data/{ks}')[0]
        with open(f'{workdir}/data/{ks}/{cf_dir}/snapshots/{tag}/manifest.json') as f:
            return json.load(f)['snapshot']

    def snapshot_exists(ks, tag):
        cf_dir = os.listdir(f'{workdir}/data/{ks}')[0]
        return os.path.isdir(f'{workdir}/data/{ks}/{cf_dir}/snapshots/{tag}')

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{cf} ( name text primary key, value text );")
        await cql.run_async(f"INSERT INTO {ks}.{cf} ( name, value ) VALUES ('0', 'zero');")
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # The ttls are long enough for these snapshots to outlive the test, so
        # that their manifests can be read and compared to the ttl passed to
        # nodetool.
        for tag, ttl, expected in [('seconds', '600s', 600), ('hours', '1h', 3600), ('no_ttl', None, None)]:
            nodetool.take_snapshot(cql, f'{ks}.{cf}', tag, ttl=ttl, use_nodetool=True)
            m = manifest(ks, tag)
            if expected is None:
                assert 'expires_at' not in m, f'Snapshot {tag} without a ttl has an expiration: {m}'
            else:
                assert m['expires_at'] - m['created_at'] == expected, f'Snapshot {tag} with ttl {ttl} has the wrong expiration: {m}'

        with pytest.raises(subprocess.CalledProcessError) as e:
            nodetool.take_snapshot(cql, f'{ks}.{cf}', 'invalid', ttl='5x', use_nodetool=True)
        assert "TTL value '5x' is not valid" in e.value.stderr, f'Unexpected error for an invalid ttl: {e.value.stderr}'
        assert not snapshot_exists(ks, 'invalid')

        # Rather than waiting for a ttl to elapse, have the node expire the
        # 'expiring' snapshot as soon as it is taken, and check that it is
        # deleted while the others are kept. Its manifest is not read, since
        # the deletion races with taking it.
        await manager.api.enable_injection(server.ip_addr, 'snapshot_expire_now', one_shot=False, parameters={'tag': 'expiring'})
        nodetool.take_snapshot(cql, f'{ks}.{cf}', 'expiring', ttl='1h', use_nodetool=True)

        async def expiring_deleted():
            return not snapshot_exists(ks, 'expiring') or None
        await wait_for(expiring_deleted, time.time() + 60)

        log = await manager.server_open_log(server.server_id)
        res = await log.grep(f'Deleting expired snapshot expiring of table {ks}.{cf}')
        assert len(res) == 1, f'Expected one expiration of snapshot expiring, found {res}'
        for tag in ['seconds', 'hours', 'no_ttl']:
            assert snapshot_exists(ks, tag), f'Snapshot {tag} was deleted'


async def take_in_place_backup(manager, server, object_storage, ks, cf, tag):
    """Snapshot ks.cf and back it up in place. An object-storage table accepts
    only its own location as the destination. Returns the manifest key,
    relative to the unified layout prefix the restore read the backup from."""
    await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
    tid = await manager.api.backup_cluster_snapshot(server.ip_addr, ks, tag, server.datacenter,
                                                    object_storage.address, object_storage.bucket_name,
                                                    'sstables', tables=[cf])
    status = await manager.api.wait_task(server.ip_addr, tid)
    assert status is not None and status.get('state') == 'done', f'Backup failed: {status}'
    return f'snapshots/{ks}/{cf}/{tag}/manifest.json'


# A backup's reference: "refs/backups/{tag}/{gen}".
backup_ref_regex = re.compile(r'sstables/(?P<sid>[^/]+)/refs/backups/(?P<tag>[^/]+)/(?P<gen>[^/]+)')


def backup_ref_keys(keys, tag):
    """Map key -> sid for all backup references of the given tag."""
    refs = dict()
    for k in keys:
        m = backup_ref_regex.fullmatch(k)
        if m and m.group('tag') == tag:
            refs[k] = m.group('sid')
    return refs


async def test_object_storage_backup_in_place(manager: ScyllaClusterManager, object_storage):
    """Backing up an object-storage table just promotes a previously taken snapshot to a "backup".
    The backup promotes the catalog rows, takes its own reference on each promoted sstable and
    writes one manifest under the unified layout prefix."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])

            before = bucket_objects(object_storage)
            tid = await manager.api.backup_cluster_snapshot(server.ip_addr, ks, tag, server.datacenter,
                                                            object_storage.address, object_storage.bucket_name,
                                                            'sstables', tables=[cf])
            status = await manager.api.wait_task(server.ip_addr, tid)
            assert status is not None and status.get('state') == 'done', f'Backup failed: {status}'

            # The only new objects are the manifest and the backup references, and nothing was touched.
            after = bucket_objects(object_storage)
            manifest_key = f'sstables/snapshots/{ks}/{cf}/{tag}/manifest.json'
            backup_refs = backup_ref_keys(after, tag)
            assert set(after) - set(before) == {manifest_key} | set(backup_refs), f'Backup created data objects: {set(after) - set(before)}'
            assert_objects_intact(before, after, 'backup')

            # The coordinator dedups repaired data to one replica copy per
            # tablet, so the promoted rows are a subset; the manifest
            # enumerates exactly that subset, and so do the backup references.
            rows = snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers)
            promoted = {str(r.sstable_id) for r in rows if r.state == 3}
            assert promoted, f'No rows promoted: {[(str(r.sstable_id), r.state) for r in rows]}'
            assert backup_sstable_ids(object_storage, [manifest_key]) == promoted
            assert sorted(backup_refs.values()) == sorted(promoted), f'Backup references do not match the promoted rows: {sorted(backup_refs)}'

            locations = list(cql.execute(f"SELECT * FROM system_distributed.snapshot_remote_locations"
                                         f" WHERE snapshot_name = '{snapshot_rows_name(cql, tag)}' AND datacenter = '{server.datacenter}'"))
            assert len(locations) == 1 and locations[0].state >= 3
            assert (locations[0].endpoint, locations[0].bucket, locations[0].prefix) == (object_storage.address, object_storage.bucket_name, 'sstables')

            # Re-run: rejected as already backed up, changes nothing.
            tid = await manager.api.backup_cluster_snapshot(server.ip_addr, ks, tag, server.datacenter,
                                                            object_storage.address, object_storage.bucket_name,
                                                            'sstables', tables=[cf])
            status = await manager.api.wait_task(server.ip_addr, tid)
            assert status is not None and status.get('state') == 'failed', f'Expected the backup re-run to fail: {status}'
            assert 'already backed up' in status.get('error', ''), f'Unexpected error of the backup re-run: {status}'
            assert bucket_objects(object_storage) == after, 'Backup re-run changed the bucket'


async def test_object_storage_backup_restore_end_to_end(manager: ScyllaClusterManager, object_storage):
    """A real in-place backup restores through the reference-sharing path:
    the restored keyspace shares the backed-up components, nothing is copied,
    and the source table and its backup stay intact."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "pk text primary key, value int") as tbl:
            cf = tbl.split('.')[1]
            insert_stmt = cql.prepare(f"INSERT INTO {tbl} (pk, value) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.ALL
            await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(50)))
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            # Repaired data is deduplicated to one replica copy per tablet.
            await manager.api.repair(server.ip_addr, ks, cf)
            manifest = await take_in_place_backup(manager, server, object_storage, ks, cf, tag)

            # The backup is deduplicated: it promoted a strict subset of the
            # snapshot rows, and the manifest enumerates exactly that subset.
            rows = snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers)
            promoted = {str(r.sstable_id) for r in rows if r.state == 3}
            assert promoted and len(promoted) < len(rows), f'backup was not deduplicated: {len(promoted)}/{len(rows)}'
            assert backup_sstable_ids(object_storage, [f'sstables/{manifest}']) == promoted
            backup_refs = backup_ref_keys(object_storage_keys(object_storage), tag)
            assert sorted(backup_refs.values()) == sorted(promoted), f'Backup references do not match the promoted rows: {sorted(backup_refs)}'

            # The same tablet count as the backup, so the restore does not resize.
            async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks2:
                async with new_test_table(manager, ks2, "pk text primary key, value int") as tbl2:
                    cf2 = tbl2.split('.')[1]
                    before = bucket_objects(object_storage)
                    tid = await manager.api.restore_tablets(server.ip_addr, ks2, cf2, tag, server.datacenter,
                                                            object_storage.address, object_storage.bucket_name,
                                                            [manifest], 'sstables')
                    status = await manager.api.wait_task(server.ip_addr, tid)
                    assert status is not None and status.get('state') == 'done', f'Restore failed: {status}'

                    # Reference install only: the restore added node references
                    # and copied no components.
                    after = bucket_objects(object_storage)
                    added = set(after) - set(before)
                    assert added, 'The restore created nothing'
                    non_refs = sorted(k for k in added if '/refs/nodes/' not in k)
                    assert not non_refs, f'The restore copied objects: {non_refs}'
                    assert_objects_intact(before, after, 'restore')

                    # Re-duplication: the manifest's single copy was fanned
                    # out, so every key is replicated rf times again.
                    await check_mutation_replicas(cql, manager, servers, range(50), topology, logger, ks2, cf2)

                    # The restore writes its own location row under the plain
                    # tag, with a TTL. The backup's row lives under the attempt
                    # name and is left alone.
                    rows = list(cql.execute(f"SELECT state, TTL(state) AS ttl FROM system_distributed.snapshot_remote_locations"
                                            f" WHERE snapshot_name = '{snapshot_rows_name(cql, tag)}' AND datacenter = '{server.datacenter}'"))
                    assert len(rows) == 1 and rows[0].state >= 3 and rows[0].ttl is None, f'The restore touched the backup location row: {rows}'


@pytest.mark.requires_error_injection
async def test_object_storage_backup_failure_resume(manager: ScyllaClusterManager, object_storage):
    """A backup attempt failing mid-promotion resumes: the re-run skips the
    rows already promoted and promotes the rest."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
            before = bucket_objects(object_storage)

            await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, 'cluster_backup_object_storage_flip', one_shot=True)
                                   for s in servers))
            tid = await manager.api.backup_cluster_snapshot(server.ip_addr, ks, tag, server.datacenter,
                                                            object_storage.address, object_storage.bucket_name,
                                                            'sstables', tables=[cf])
            status = await manager.api.wait_task(server.ip_addr, tid)
            assert status is not None and status.get('state') == 'failed', f'Expected the backup to fail: {status}'

            # The re-run promotes what the failed attempt left behind.
            tid = await manager.api.backup_cluster_snapshot(server.ip_addr, ks, tag, server.datacenter,
                                                            object_storage.address, object_storage.bucket_name,
                                                            'sstables', tables=[cf])
            status = await manager.api.wait_task(server.ip_addr, tid)
            assert status is not None and status.get('state') == 'done', f'Backup re-run failed: {status}'

            rows = snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers)
            promoted = {str(r.sstable_id) for r in rows if r.state == 3}
            assert promoted, f'No rows promoted: {[(str(r.sstable_id), r.state) for r in rows]}'
            manifest_key = f'sstables/snapshots/{ks}/{cf}/{tag}/manifest.json'
            after = bucket_objects(object_storage)
            backup_refs = backup_ref_keys(after, tag)
            assert set(after) - set(before) == {manifest_key} | set(backup_refs)
            assert sorted(backup_refs.values()) == sorted(promoted), f'Backup references do not match the promoted rows: {sorted(backup_refs)}'


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_backup_retry_clears_the_snapshot_it_took(manager: ScyllaClusterManager, object_storage):
    """A backup of a tag nobody took a snapshot of takes the snapshot itself and flags its attempt
    as taken by a backup. When that backup fails, the snapshot stays for the retry, and the retry
    that succeeds clears it although the retry did not take it. A snapshot the user took is not flagged."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))

            async def backup():
                tid = await manager.api.backup_cluster_snapshot(server.ip_addr, ks, tag, server.datacenter,
                                                                object_storage.address, object_storage.bucket_name,
                                                                'sstables', tables=[cf])
                return await manager.api.wait_task(server.ip_addr, tid)

            await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, 'cluster_backup_object_storage_flip', one_shot=True)
                                   for s in servers))
            status = await backup()
            assert status is not None and status.get('state') == 'failed', f'Expected the backup to fail: {status}'
            attempts = snapshot_attempt_rows(cql, tag)
            assert [(a.committed, a.taken_by_backup) for a in attempts] == [(True, True)], f'Attempts after the failed backup: {attempts}'

            status = await backup()
            assert status is not None and status.get('state') == 'done', f'Backup retry failed: {status}'
            # The marker is deleted at QUORUM, so read it at QUORUM.
            assert not list(cql.execute(SimpleStatement(f"SELECT * FROM system_distributed.snapshots WHERE name = '{tag}'",
                                                        consistency_level=ConsistencyLevel.QUORUM))), 'The retry left the snapshot marker behind'
            assert not snapshot_attempt_rows(cql, tag), 'The retry left the snapshot attempts behind'
            after = bucket_objects(object_storage)
            assert not snapshot_ref_attempts(after, tag), 'The retry left the snapshot references behind'
            # The backup itself stays: its manifest, and its references hold the components.
            assert f'sstables/snapshots/{ks}/{cf}/{tag}/manifest.json' in after
            assert backup_ref_keys(after, tag), 'The clear removed the backup references'

            user_tag = unique_name('snap_')
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=user_tag, tables=[cf])
            attempts = snapshot_attempt_rows(cql, user_tag)
            assert [(a.committed, bool(a.taken_by_backup)) for a in attempts] == [(True, False)], f'Attempts of a user snapshot: {attempts}'
            await clear_cluster_snapshot(manager, server, user_tag)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_backup_retry_of_a_backed_up_snapshot_only_clears_it(manager: ScyllaClusterManager, object_storage):
    """A backup takes the snapshot itself and uploads everything, but does not clear the snapshot,
    as when the clear fails or the task is aborted after the uploads. Its retry finds the tag backed up
    to every requested location: it uploads nothing and only clears the snapshot."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')
    prefix = unique_name('retry_')

    async with new_test_keyspace(manager, f"WITH REPLICATION = {{ 'replication_factor' : {topology.rf} }} AND tablets = {{'initial': 4 }}") as ks:
        async with new_test_table(manager, ks, "pk text primary key, value int", "") as tbl:
            cf = tbl.split('.')[1]
            insert_stmt = cql.prepare(f"INSERT INTO {ks}.{cf} (pk, value) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.ALL
            await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(50)))

            async def backup():
                location = {"datacenter": server.datacenter, "endpoint": object_storage.address,
                            "bucket": object_storage.bucket_name, "prefix": prefix}
                tid = await manager.api.backup_cluster_snapshot_to_locations(server.ip_addr, ks, tag, [location], tables=[cf])
                return await manager.api.wait_task(server.ip_addr, tid)

            await manager.api.enable_injection(server.ip_addr, 'cluster_backup_skip_clear', one_shot=True)
            status = await backup()
            assert status is not None and status.get('state') == 'done', f'Backup failed: {status}'
            attempts = snapshot_attempt_rows(cql, tag)
            assert [(a.committed, a.taken_by_backup) for a in attempts] == [(True, True)], f'Attempts after the backup: {attempts}'
            assert snapshot_commit_rows(cql, tag), 'The backup cleared the snapshot despite the injection'
            uploaded = bucket_objects(object_storage, prefix)
            assert uploaded, 'The backup uploaded nothing'

            status = await backup()
            assert status is not None and status.get('state') == 'done', f'Backup retry failed: {status}'
            assert bucket_objects(object_storage, prefix) == uploaded, 'The retry changed the backup'
            assert not snapshot_commit_rows(cql, tag), 'The retry left the snapshot marker behind'
            assert not snapshot_attempt_rows(cql, tag), 'The retry left the snapshot attempts behind'
            dirs = await local_snapshot_dirs(manager, servers, ks, tag)
            assert not dirs, f'The retry left the snapshot directories behind: {dirs}'


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_backup_of_some_tables_hands_the_snapshot_to_the_user(manager: ScyllaClusterManager, object_storage):
    """The location rows of a backup are per tag, not per table. A backup that backs up only some tables of
    a snapshot a backup took therefore leaves the snapshot to the user: a later backup of every table finds
    the tag already backed up and must not clear the tables nobody uploaded."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        cfs = ['t1', 't2']
        for cf in cfs:
            await cql.run_async(f"CREATE TABLE {ks}.{cf} (key int PRIMARY KEY, c1 text, c2 text)")
            await prepare_write_workload(cql, f'{ks}.{cf}', flush=False, n=20)
        await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))

        async def backup(tables):
            tid = await manager.api.backup_cluster_snapshot(server.ip_addr, ks, tag, server.datacenter,
                                                            object_storage.address, object_storage.bucket_name,
                                                            'sstables', tables=tables)
            return await manager.api.wait_task(server.ip_addr, tid)

        # The first backup takes the snapshot of both tables and fails.
        await asyncio.gather(*(manager.api.enable_injection(s.ip_addr, 'cluster_backup_object_storage_flip', one_shot=True)
                               for s in servers))
        status = await backup(cfs)
        assert status is not None and status.get('state') == 'failed', f'Expected the backup to fail: {status}'
        attempts = snapshot_attempt_rows(cql, tag)
        assert [(a.committed, a.taken_by_backup) for a in attempts] == [(True, True)], f'Attempts after the failed backup: {attempts}'
        await asyncio.gather(*(manager.api.disable_injection(s.ip_addr, 'cluster_backup_object_storage_flip') for s in servers))

        # A backup of t1 alone succeeds, and leaves the snapshot to the user.
        status = await backup(['t1'])
        assert status is not None and status.get('state') == 'done', f'Backup of t1 failed: {status}'
        attempts = snapshot_attempt_rows(cql, tag)
        assert [(a.committed, bool(a.taken_by_backup)) for a in attempts] == [(True, False)], f'Attempts after the backup of t1: {attempts}'
        assert snapshot_commit_rows(cql, tag), 'The backup of t1 cleared the snapshot'

        # A backup of both tables finds the tag already backed up, and keeps the snapshot.
        status = await backup(cfs)
        assert status is not None and status.get('state') == 'failed', f'Expected the backup of both tables to fail: {status}'
        assert 'already backed up to every requested location' in status.get('error', ''), f'Unexpected error of the backup of both tables: {status}'
        assert snapshot_commit_rows(cql, tag), 'The backup of both tables cleared the snapshot'
        await clear_cluster_snapshot(manager, server, tag)


async def test_backup_one_datacenter_at_a_time_clears_the_snapshot_after_the_last(manager: ScyllaClusterManager, object_storage):
    """A snapshot the backup took is backed up one datacenter at a time. The backup of the first datacenter
    leaves the snapshot, also in the datacenter it did not back up, and the backup of the last one backs up the
    same snapshot and clears it."""
    topology = topo(rf = 2, nodes = 4, racks = 2, dcs = 2)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    s = servers[0]
    cql = manager.get_cql()
    tag = unique_name('snap_')
    dcs = sorted({srv.datacenter for srv in servers})
    assert len(dcs) == topology.dcs
    prefixes = {dc: unique_name(f'dcs_{dc}_') for dc in dcs}

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}} AND tablets = {{'initial': 8 }}") as ks:
        async with new_test_table(manager, ks, "pk text primary key, value int", "") as tbl:
            cf = tbl.split('.')[1]
            insert_stmt = cql.prepare(f"INSERT INTO {ks}.{cf} (pk, value) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.ALL
            await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(50)))

            async def backup(dc):
                location = {"datacenter": dc, "endpoint": object_storage.address, "bucket": object_storage.bucket_name,
                            "prefix": prefixes[dc]}
                tid = await manager.api.backup_cluster_snapshot_to_locations(s.ip_addr, ks, tag, [location], tables=[cf])
                return await manager.api.wait_task(s.ip_addr, tid)

            status = await backup(dcs[0])
            assert status is not None and status.get('state') == 'done', f'Backup of {dcs[0]} failed: {status}'
            attempts = snapshot_attempt_rows(cql, tag)
            assert [(a.committed, a.taken_by_backup) for a in attempts] == [(True, True)], f'Attempts after the backup of {dcs[0]}: {attempts}'
            assert snapshot_commit_rows(cql, tag), f'The backup of {dcs[0]} cleared the snapshot'
            other = [srv for srv in servers if srv.datacenter == dcs[1]]
            assert await local_snapshot_dirs(manager, other, ks, tag), f'The backup of {dcs[0]} removed the snapshot of {dcs[1]}'

            status = await backup(dcs[1])
            assert status is not None and status.get('state') == 'done', f'Backup of {dcs[1]} failed: {status}'
            # The clear keeps both backups, and the second one backed up the same snapshot.
            snapshots = []
            for dc in dcs:
                manifest = object_storage.get_resource().Bucket(object_storage.bucket_name).Object(
                        f'{prefixes[dc]}/snapshots/{ks}/{cf}/{tag}/manifest.json').get()
                snapshots.append(json.load(manifest['Body'])['snapshot'])
            assert snapshots[0] == snapshots[1], f'The datacenters were backed up from different snapshots: {snapshots}'
            assert not snapshot_commit_rows(cql, tag), f'The backup of {dcs[1]} left the snapshot marker behind'
            assert not snapshot_attempt_rows(cql, tag), f'The backup of {dcs[1]} left the snapshot attempts behind'
            dirs = await local_snapshot_dirs(manager, servers, ks, tag)
            assert not dirs, f'The backup of {dcs[1]} left the snapshot directories behind: {dirs}'


async def test_object_storage_backup_fails_without_snapshot_references(manager: ScyllaClusterManager, object_storage):
    """An in-place backup fails if the snapshot no longer holds the sstables,
    as when the snapshot is cleared while the backup runs. Nothing is promoted
    and no manifest is written."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])

            # Delete the snapshot references, as a clear of the snapshot does first.
            snapshot_refs = [k for k in object_storage_keys(object_storage)
                             if (m := snapshot_ref_regex.fullmatch(k)) and m.group('tag') == tag]
            assert snapshot_refs, f'No snapshot references of {tag}'
            for k in snapshot_refs:
                object_storage.delete_object(k)

            tid = await manager.api.backup_cluster_snapshot(server.ip_addr, ks, tag, server.datacenter,
                                                            object_storage.address, object_storage.bucket_name,
                                                            'sstables', tables=[cf])
            status = await manager.api.wait_task(server.ip_addr, tid)
            assert status is not None and status.get('state') == 'failed', f'Expected the backup to fail: {status}'
            assert 'does not hold its components' in status['error'], f'Unexpected error of the backup: {status}'

            rows = snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers)
            assert not [r for r in rows if r.state == 3], f'Rows promoted by a failed backup: {[(str(r.sstable_id), r.state) for r in rows]}'
            assert f'sstables/snapshots/{ks}/{cf}/{tag}/manifest.json' not in object_storage_keys(object_storage)


async def test_object_storage_backup_survives_table_drop(manager: ScyllaClusterManager, object_storage):
    """Dropping the backed-up table keeps the backup usable. The drop destroys
    the live sstables, which removes their node references and registry
    entries, but the snapshot and backup references keep the components, the
    catalog and the manifest survive, and the backup restores into a new
    keyspace without its source table."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        cf = unique_name('test_cf')
        await cql.run_async(f"CREATE TABLE {ks}.{cf} (pk text primary key, value int)")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.{cf} (pk, value) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, (str(i), i)) for i in range(50)))
        await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
        manifest = await take_in_place_backup(manager, server, object_storage, ks, cf, tag)

        table_id = str(await manager.get_table_or_view_id(ks, cf))
        sids = {str(r.sstable_id) for r in snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers)}
        assert sids
        before = bucket_objects(object_storage)

        await cql.run_async(f"DROP TABLE {ks}.{cf}")
        # destroy() of the dropped table's sstables runs asynchronously.
        await wait_node_refs_gone(object_storage, sids)

        # The node references are the only objects the drop removed.
        after = bucket_objects(object_storage)
        gone = set(before) - set(after)
        assert gone and all('/refs/nodes/' in k for k in gone), f'The drop removed backup objects: {sorted(k for k in gone if "/refs/nodes/" not in k)}'
        assert not (set(after) - set(before))
        assert_objects_intact({k: v for k, v in before.items() if k in after}, after, 'drop')

        # The drop also removed the registry entries of the dropped table: destroy()
        # deletes the entry after the node reference, so wait for it. system.sstables
        # is node-local, so ask every host.
        for srv in servers:
            host = (await wait_for_cql_and_get_hosts(cql, [srv], time.time() + 30))[0]
            async def no_registry_rows():
                rows = await cql.run_async(f"SELECT table_id FROM system.sstables WHERE table_id = {table_id} ALLOW FILTERING", host=host)
                return None if rows else True
            await wait_for(no_registry_rows, time.time() + 60)

        # The committed attempt's references and the backup references are what keeps the components.
        attempts = snapshot_attempt_rows(cql, tag)
        committed = [r.attempt for r in attempts if r.committed]
        assert len(committed) == 1, f'unexpected attempts for {tag}: {attempts}'
        ref_attempts = snapshot_ref_attempts(object_storage_keys(object_storage), tag)
        assert ref_attempts == {str(committed[0])}, f'references of {tag} after the drop belong to {ref_attempts}'

        # The catalog still commits and enumerates the snapshot.
        assert len(snapshot_commit_rows(cql, tag)) == 1
        assert {str(r.sstable_id) for r in snapshot_catalog_sstable_rows(cql, tag, ks, cf, servers)} == sids

        # The backup restores without its source table.
        async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks2:
            async with new_test_table(manager, ks2, "pk text primary key, value int") as tbl2:
                cf2 = tbl2.split('.')[1]
                tid = await manager.api.restore_tablets(server.ip_addr, ks2, cf2, tag, server.datacenter,
                                                        object_storage.address, object_storage.bucket_name,
                                                        [manifest], 'sstables')
                status = await manager.api.wait_task(server.ip_addr, tid)
                assert status is not None and status.get('state') == 'done', f'Restore failed: {status}'
                await check_mutation_replicas(cql, manager, servers, range(50), topology, logger, ks2, cf2)


def get_snapshot_catalog_rows(cql, name, ks, cf, servers):
    rows = list(cql.execute(f"SELECT * FROM system_distributed.snapshot_tables WHERE snapshot_name = '{name}'"))
    rows += list(cql.execute(f"SELECT * FROM system_distributed.snapshot_nodes WHERE snapshot_name = '{name}'"))
    for dc, rack in {(s.datacenter, s.rack) for s in servers}:
        rows += list(cql.execute(f"""
                    SELECT * FROM system_distributed.snapshot_sstables WHERE
                    snapshot_name = '{name}' AND \"keyspace\" = '{ks}' AND
                    \"table\" = '{cf}' AND datacenter = '{dc}' AND rack = '{rack}'
                    """))
    return rows


def snapshot_location_rows(cql, names):
    rows = []
    for name in names:
        rows += list(cql.execute(f"SELECT * FROM system_distributed.snapshot_remote_locations WHERE snapshot_name = '{name}'"))
    return rows


def assert_snapshot_cleared(cql, object_storage, tag, names, ks, cf, servers, backed_up=False):
    """No snapshot refs, no orphaned components, no catalog rows.
    Every remaining sid is claimed by a reference. The manifest and
    the location rows of a backed-up tag stay."""
    keys = object_storage_keys(object_storage)
    leftover_refs = [k for k in keys if f'/refs/snapshot-{tag}/' in k]
    assert not leftover_refs, f'Snapshot references survived the clear: {leftover_refs}'
    component_sids = {k.split('/')[1] for k in keys
                      if k.startswith('sstables/') and not k.endswith('/') and '/refs/' not in k and not k.startswith('sstables/snapshots/')}
    claimed_sids = {k.split('/')[1] for k in keys if '/refs/' in k}
    orphans = component_sids - claimed_sids
    assert not orphans, f'Orphaned components after the clear: {sorted(orphans)}'
    manifests = [k for k in keys if k.endswith(f'/{tag}/manifest.json')]
    assert bool(manifests) == backed_up, f'The manifests of {tag} after the clear: {manifests}'
    assert not snapshot_commit_rows(cql, tag), 'The commit marker survived the clear'
    assert not snapshot_attempt_rows(cql, tag), 'The attempts survived the clear'
    locations = snapshot_location_rows(cql, names)
    assert bool(locations) == backed_up, f'The backup locations of {tag} after the clear: {locations}'
    for name in names:
        rows = get_snapshot_catalog_rows(cql, name, ks, cf, servers)
        assert not rows, f'Catalog rows under {name} survived the clear: {rows}'


def snapshot_names(cql, tag):
    """The names the tag's catalog rows are written under"""
    return [f'{tag}/{r.attempt}' for r in snapshot_attempt_rows(cql, tag)]


async def clear_cluster_snapshot(manager, server, tag, expect='done'):
    tid = await manager.api.clear_cluster_snapshot(server.ip_addr, tag)
    status = await manager.api.wait_task(server.ip_addr, tid)
    assert status is not None and status.get('state') == expect, f'Clear of {tag}: expected {expect}, got {status}'


async def local_snapshot_dirs(manager, servers, ks, tag):
    """The snapshot directories of the tag on every node, those that exist."""
    dirs = []
    for s in servers:
        workdir = await manager.server_get_workdir(s.server_id)
        if not os.path.isdir(f'{workdir}/data/{ks}'):
            continue
        for cf_dir in os.listdir(f'{workdir}/data/{ks}'):
            path = f'{workdir}/data/{ks}/{cf_dir}/snapshots/{tag}'
            if os.path.isdir(path):
                dirs.append(path)
    return dirs


@pytest.mark.parametrize("storage", ["object_storage", "local"])
async def test_clear_snapshot(manager: ScyllaClusterManager, object_storage, storage):
    """Clearing a snapshot deletes its catalog rows and, for a table on object storage, its references
    and the components if they are no longer referenced by any snapshot or live table, for a local
    table its snapshot directories."""
    remote = storage == 'object_storage'
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')
    if remote:
        ks_opts = keyspace_options(object_storage, rf=topology.rf)
    else:
        ks_opts = f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}"

    async with new_test_keyspace(manager, ks_opts + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
            names = snapshot_names(cql, tag)
            if remote:
                snapshotted = assert_snapshot_committed_and_consistent(cql, object_storage, tag, ks, cf, servers)
            else:
                assert len(snapshot_commit_rows(cql, tag)) == 1
                assert get_snapshot_catalog_rows(cql, names[0], ks, cf, servers)
                assert len(await local_snapshot_dirs(manager, servers, ks, tag)) == len(servers)

            # Compact the snapshotted sstables away, so the snapshot is the
            # only claim left on their components.
            await prepare_write_workload(cql, tbl, flush=False)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await asyncio.gather(*(manager.api.keyspace_compaction(s.ip_addr, ks) for s in servers))
            if remote:
                await wait_node_refs_gone(object_storage, snapshotted)
                keys = object_storage_keys(object_storage)
                assert all(any(k.startswith(f'sstables/{sid}/') and '/refs/' not in k for k in keys) for sid in snapshotted), \
                    'The snapshotted components should still be pinned by the snapshot'
            else:
                assert all(any(f.endswith('TOC.txt') for f in os.listdir(d)) for d in await local_snapshot_dirs(manager, servers, ks, tag)), \
                    'The snapshotted sstables should still be held by the snapshot hardlinks'

            if remote:
                # The node-local clear has no snapshot directory to remove for a table or a keyspace on object storage.
                for params in ({"tag": tag, "kn": ks, "cf": cf}, {"tag": tag, "kn": ks}):
                    with pytest.raises(HTTPError, match='use the cluster clearsnapshot API') as e:
                        await manager.api.client.delete("/storage_service/snapshots", host=server.ip_addr, params=params)
                    assert e.value.code == 400

            await clear_cluster_snapshot(manager, server, tag)

            assert_snapshot_cleared(cql, object_storage, tag, names, ks, cf, servers)
            if remote:
                assert not any(k.startswith(f'sstables/{sid}/') for sid in snapshotted for k in object_storage_keys(object_storage)), \
                    'The components the snapshot was the last claim on survived the clear'
            assert not await local_snapshot_dirs(manager, servers, ks, tag), 'A snapshot directory survived the clear'
            assert len(list(cql.execute(f"SELECT key FROM {tbl}"))) == 100

            # Clearing an unknown tag fails cleanly.
            with pytest.raises(HTTPError, match='No snapshot named') as e:
                await manager.api.clear_cluster_snapshot(server.ip_addr, tag)
            assert e.value.code == 400


@pytest.mark.parametrize("dropped", ["table", "keyspace"])
async def test_object_storage_clear_snapshot_of_dropped_table(manager: ScyllaClusterManager, object_storage, dropped):
    """A snapshot outlives its table. Clearing it after the table, or its whole keyspace,
    was dropped still releases the references and deletes the components: the clear takes
    the table's location from the snapshot's catalog rows, not from the live schema."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        cf = unique_name('test_cf')
        await cql.run_async(f"CREATE TABLE {ks}.{cf} (key int PRIMARY KEY, c1 text, c2 text)")
        await prepare_write_workload(cql, f'{ks}.{cf}', flush=False, n=50)
        await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
        await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
        snapshotted = assert_snapshot_committed_and_consistent(cql, object_storage, tag, ks, cf, servers)
        names = snapshot_names(cql, tag)

        await cql.run_async(f"DROP TABLE {ks}.{cf}" if dropped == 'table' else f"DROP KEYSPACE {ks}")
        # destroy() of the dropped table's sstables runs asynchronously.
        await wait_node_refs_gone(object_storage, snapshotted)
        keys = object_storage_keys(object_storage)
        assert all(any(k.startswith(f'sstables/{sid}/') and '/refs/' not in k for k in keys) for sid in snapshotted), \
            'The snapshotted components should still be pinned by the snapshot'

        await clear_cluster_snapshot(manager, server, tag)

        assert_snapshot_cleared(cql, object_storage, tag, names, ks, cf, servers)
        assert not any(k.startswith(f'sstables/{sid}/') for sid in snapshotted for k in object_storage_keys(object_storage)), \
            'The components of the dropped table survived the clear'


async def test_object_storage_clear_snapshot_shared_sstables(manager: ScyllaClusterManager, object_storage):
    """Two snapshots pin the same sstables. Clearing one releases only its own
    references, the other keeps its refs, its data and its catalog rows."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag_a = unique_name('snap_a_')
    tag_b = unique_name('snap_b_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag_a, tables=[cf])
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag_b, tables=[cf])
            refs_b = assert_snapshot_committed_and_consistent(cql, object_storage, tag_b, ks, cf, servers)
            names_a = snapshot_names(cql, tag_a)
            names_b = snapshot_names(cql, tag_b)
            before = bucket_objects(object_storage)

            await clear_cluster_snapshot(manager, server, tag_a)

            # Only tag_a's references disappeared.
            after = bucket_objects(object_storage)
            gone = set(before) - set(after)
            assert gone and all(f'/refs/snapshot-{tag_a}/' in k for k in gone), f'Clear of {tag_a} removed: {sorted(gone)}'
            assert_objects_intact({k: v for k, v in before.items() if k in after}, after, 'clear')
            assert_snapshot_cleared(cql, object_storage, tag_a, names_a, ks, cf, servers)
            assert snapshot_ref_gens(object_storage_keys(object_storage), tag_b)[0] == refs_b
            assert_snapshot_committed_and_consistent(cql, object_storage, tag_b, ks, cf, servers)

            # Clearing the second snapshot releases everything.
            await clear_cluster_snapshot(manager, server, tag_b)
            assert_snapshot_cleared(cql, object_storage, tag_b, names_b, ks, cf, servers)
            assert len(list(cql.execute(f"SELECT key FROM {tbl}"))) == 50


@pytest.mark.parametrize("storage", ["object_storage", "local"])
async def test_clear_backed_up_snapshot(manager: ScyllaClusterManager, object_storage, storage):
    """Clearing a backed-up snapshot removes the snapshot only: its references (a table on object
    storage) or its snapshot directories (a local table), and its catalog rows. The backup stays, its
    manifest, its references and the components they hold, and it still restores."""
    remote = storage == 'object_storage'
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')
    prefix = 'sstables' if remote else unique_name('bk_')
    if remote:
        ks_opts = keyspace_options(object_storage, rf=topology.rf)
    else:
        ks_opts = f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}}"
    ks_opts += " AND tablets = {'initial': 4}"
    schema = "key int, c1 text, c2 text, PRIMARY KEY (key)"

    async with new_test_keyspace(manager, ks_opts) as ks:
        async with new_test_table(manager, ks, schema) as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            if remote:
                await take_in_place_backup(manager, server, object_storage, ks, cf, tag)
            else:
                await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
                await run_cluster_backup(object_storage, prefix, manager, tag, ks, cf, servers)
            manifest = f'{prefix}/snapshots/{ks}/{cf}/{tag}/manifest.json'
            names = snapshot_names(cql, tag)
            locations = snapshot_location_rows(cql, names)
            assert locations
            assert len(await local_snapshot_dirs(manager, servers, ks, tag)) == (0 if remote else len(servers))

            backed_up = set()
            if remote:
                # Compact the backed-up sstables away, so the snapshot and the
                # backup are the only claims left on their components.
                backup_refs = backup_ref_keys(object_storage_keys(object_storage), tag)
                backed_up = set(backup_refs.values())
                assert backed_up
                await prepare_write_workload(cql, tbl, flush=False)
                await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
                await asyncio.gather(*(manager.api.keyspace_compaction(s.ip_addr, ks) for s in servers))
                await wait_node_refs_gone(object_storage, backed_up)
            before = bucket_objects(object_storage)
            assert manifest in before

            await clear_cluster_snapshot(manager, server, tag)

            assert_snapshot_cleared(cql, object_storage, tag, names, ks, cf, servers, backed_up=True)
            assert snapshot_location_rows(cql, names) == locations, 'The clear changed the location rows of the backup'
            assert not await local_snapshot_dirs(manager, servers, ks, tag), 'A snapshot directory survived the clear'

            # Only snapshot references are gone, and components no backup reference holds.
            after = bucket_objects(object_storage)
            lost = sorted(k for k in set(before) - set(after)
                          if f'/refs/snapshot-{tag}/' not in k and (not remote or k.split('/')[1] in backed_up))
            assert not lost, f'The clear removed objects of the backup: {lost}'
            assert manifest in after
            if remote:
                assert backup_ref_keys(after, tag) == backup_refs

            async with new_test_keyspace(manager, ks_opts) as ks2:
                async with new_test_table(manager, ks2, schema) as tbl2:
                    tid = await manager.api.restore_tablets(server.ip_addr, ks2, tbl2.split('.')[1], tag, server.datacenter,
                                                            object_storage.address, object_storage.bucket_name, prefix=prefix,
                                                            source_ks=ks, source_cf=cf)
                    status = await manager.api.wait_task(server.ip_addr, tid)
                    assert status is not None and status.get('state') == 'done', f'Restore of the backup failed after the clear: {status}'
                    assert len(list(cql.execute(f"SELECT key FROM {tbl2}"))) == 50


@pytest.mark.requires_error_injection
async def test_object_storage_clear_snapshot_failure_resume(manager: ScyllaClusterManager, object_storage):
    """A clear that fails midway leaves the catalog rows in place, so
    re-running it converges to a fully cleared snapshot."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
            refs = assert_snapshot_committed_and_consistent(cql, object_storage, tag, ks, cf, servers)
            names = snapshot_names(cql, tag)

            await manager.api.enable_injection(server.ip_addr, 'cluster_clear_snapshot_collect', one_shot=True)
            await clear_cluster_snapshot(manager, server, tag, expect='failed')

            # The rows go last, so the failed clear left them for the re-run.
            assert len(snapshot_commit_rows(cql, tag)) == 1
            assert [r.committed for r in snapshot_attempt_rows(cql, tag)] == [False]
            assert snapshot_ref_gens(object_storage_keys(object_storage), tag)[0] == refs

            await clear_cluster_snapshot(manager, server, tag)
            assert_snapshot_cleared(cql, object_storage, tag, names, ks, cf, servers)
            assert len(list(cql.execute(f"SELECT key FROM {tbl}"))) == 50


async def test_object_storage_clear_snapshot_uncommitted(manager: ScyllaClusterManager, object_storage):
    """A snapshot that failed before writing its commit marker leaves catalog
    rows and bucket references behind. Clearing such a tag releases the
    references and deletes the rows."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
            refs = assert_snapshot_committed_and_consistent(cql, object_storage, tag, ks, cf, servers)
            names = snapshot_names(cql, tag)

            # Fabricate the residue of an attempt that failed right before the
            # commit marker: delete only the marker of a complete snapshot.
            cql.execute(SimpleStatement(f"DELETE FROM system_distributed.snapshots WHERE name = '{tag}'",
                                        consistency_level=ConsistencyLevel.QUORUM))
            assert not snapshot_commit_rows(cql, tag)
            assert snapshot_ref_gens(object_storage_keys(object_storage), tag)[0] == refs

            await clear_cluster_snapshot(manager, server, tag)
            assert_snapshot_cleared(cql, object_storage, tag, names, ks, cf, servers)
            assert len(list(cql.execute(f"SELECT key FROM {tbl}"))) == 50


async def test_object_storage_clear_snapshot_failed_and_committed_attempts(manager: ScyllaClusterManager, object_storage):
    """A failed attempt the coordinator did not collect stays in the catalog next to
    the committed one. The clear collects both: the references and the rows of each."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    h0 = (await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60))[0]
    tag = unique_name('snap_')

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
            assert_snapshot_committed_and_consistent(cql, object_storage, tag, ks, cf, servers)

            # Fabricated after the commit, so the coordinator does not collect it.
            failed_name, _ = await fabricate_failed_snapshot_attempt(cql, object_storage, tag, ks, cf, server, host_ids[server.server_id], h0)
            names = snapshot_names(cql, tag)
            assert failed_name in names and len(names) == 2
            assert sorted(r.committed for r in snapshot_attempt_rows(cql, tag)) == [False, True]
            assert len(snapshot_ref_attempts(object_storage_keys(object_storage), tag)) == 2

            await clear_cluster_snapshot(manager, server, tag)
            assert_snapshot_cleared(cql, object_storage, tag, names, ks, cf, servers)
            assert len(list(cql.execute(f"SELECT key FROM {tbl}"))) == 50


@pytest.mark.requires_error_injection
async def test_clear_snapshot_rejected_during_snapshot(manager: ScyllaClusterManager, object_storage):
    """A snapshot that is still being taken has attempt rows and no commit marker, like
    the residue of a failed one. A clear of its tag is rejected on every node while the
    request is in the topology state, and the snapshot commits intact."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, host_ids = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')

    coordinator_host = await get_topology_coordinator(manager)
    coordinator = next(s for s in servers if str(host_ids[s.server_id]) == str(coordinator_host))

    async with new_test_keyspace(manager, keyspace_options(object_storage, rf=topology.rf) + " AND tablets = {'initial': 4}") as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))

            # Pause the coordinator between its prepare step, which writes the
            # attempt row, and the node RPCs.
            await manager.api.enable_injection(coordinator.ip_addr, 'snapshot_table_wait', one_shot=True)
            snap_task = asyncio.create_task(manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf]))
            await manager.api.wait_for_injection_enter(coordinator.ip_addr, 'snapshot_table_wait')
            assert not snapshot_commit_rows(cql, tag)
            assert [r.committed for r in snapshot_attempt_rows(cql, tag)] == [False]

            for s in servers:
                with pytest.raises(HTTPError, match='is being taken') as e:
                    await manager.api.clear_cluster_snapshot(s.ip_addr, tag)
                assert e.value.code == 400

            await manager.api.message_injection(coordinator.ip_addr, 'snapshot_table_wait')
            await snap_task
            assert_snapshot_committed_and_consistent(cql, object_storage, tag, ks, cf, servers)
            names = snapshot_names(cql, tag)

            await clear_cluster_snapshot(manager, server, tag)
            assert_snapshot_cleared(cql, object_storage, tag, names, ks, cf, servers)


@pytest.mark.requires_error_injection
async def test_clear_snapshot_rejected_during_backup(manager: ScyllaClusterManager, object_storage):
    """A clear is rejected while a backup of the tag runs and goes through once the backup
    is done. The check reads the tasks of the node that gets the request, so the clear is
    sent to the node running the backup."""
    topology = topo(rf=3, nodes=3, racks=3, dcs=1)
    servers, _ = await create_cluster(topology, manager, logger, object_storage)
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    server = servers[0]
    tag = unique_name('snap_')
    prefix = unique_name('bk_')
    ks_opts = f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {topology.rf}}} AND tablets = {{'initial': 4}}"

    async with new_test_keyspace(manager, ks_opts) as ks:
        async with new_test_table(manager, ks, "key int, c1 text, c2 text, PRIMARY KEY (key)") as tbl:
            cf = tbl.split('.')[1]
            await prepare_write_workload(cql, tbl, flush=False, n=50)
            await asyncio.gather(*(manager.api.flush_keyspace(s.ip_addr, ks) for s in servers))
            await manager.api.take_cluster_snapshot(server.ip_addr, ks, tag=tag, tables=[cf])
            names = snapshot_names(cql, tag)

            # Park the backup before this node's first upload.
            await manager.api.enable_injection(server.ip_addr, 'backup_task_pre_upload', one_shot=True)
            backup_tid = await manager.api.backup_cluster_snapshot(server.ip_addr, ks, tag, server.datacenter, object_storage.address,
                                                                   object_storage.bucket_name, prefix, tables=[cf])
            await manager.api.wait_for_injection_enter(server.ip_addr, 'backup_task_pre_upload')

            with pytest.raises(HTTPError, match='is being backed up') as e:
                await manager.api.clear_cluster_snapshot(server.ip_addr, tag)
            assert e.value.code == 400
            assert len(snapshot_commit_rows(cql, tag)) == 1
            assert len(await local_snapshot_dirs(manager, servers, ks, tag)) == len(servers)

            await manager.api.message_injection(server.ip_addr, 'backup_task_pre_upload')
            status = await manager.api.wait_task(server.ip_addr, backup_tid)
            assert status is not None and status.get('state') == 'done', f'Cluster backup failed: {status}'

            await clear_cluster_snapshot(manager, server, tag)
            assert_snapshot_cleared(cql, object_storage, tag, names, ks, cf, servers, backed_up=True)
            assert not await local_snapshot_dirs(manager, servers, ks, tag), 'A snapshot directory survived the clear'
