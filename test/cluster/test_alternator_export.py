#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests of the Alternator export to S3 (ExportTableToPointInTime) on a cluster. The export backs up
# the table in the datacenter of the node that accepts the request, all shards of that datacenter
# convert the backup, and the group0 leader, in any datacenter, coordinates the export.
# The tests of the API are in test/alternator/test_export.py.

import asyncio
import logging
import re
import time
import uuid

import pytest

from test.alternator.util import export_id_of, export_key, export_key_condition, full_scan, read_exported_items, unique_table_name
from test.cluster.test_alternator import export_config, get_alternator
from test.cluster.util import ensure_group0_leader_on, get_current_group0_config
from test.pylib.object_storage import Storage
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_count
from test.pylib.util import wait_for

logger = logging.getLogger(__name__)

# The failure rules of the export are shorter in these tests (see alternator/export_service.cc): a
# node that the export needs and that is absent for this many seconds, or a step that keeps failing
# for so long, fails the export.
FAILURE_TIMEOUT_SECONDS = 20
# The delay before a cleanup that failed runs again, and before the last cleanup of a failed backup.
CLEANUP_PERIOD_SECONDS = 1

# The prefix of the backups of the exports in the bucket of the test. The exports themselves go
# under EXPORT_PREFIX in the same bucket.
BACKUP_PREFIX = 'backups'
EXPORT_PREFIX = 'exports'

# Error injections in alternator/export_service.cc that stop an export.
AFTER_BACKUP_UPLOAD = 'alternator_export_after_backup_upload'
CONVERSION_PAUSE = 'alternator_export_conversion_pause'
FINALIZATION_PAUSE = 'alternator_export_finalization_pause'
# An error injection in service/storage_proxy.cc that stops the snapshot request of an export in its
# check of the free disk space, while the request holds the tablet operations.
DISK_CHECK_PAUSE = 'snapshot_disk_space_check_pause'
# An error injection in db/snapshot/cluster_backup.cc that stops the upload of each SSTable file.
UPLOAD_PAUSE = 'backup_task_pause'
# An error injection in db/snapshot/cluster_backup.cc that stops before the upload of each SSTable file.
# An abort of the backup does not end the stop, but the upload that follows it gets the abort.
BACKUP_UPLOAD_PAUSE = 'backup_task_pre_upload'
# An error injection in sstables/storage.cc that stops the open of each SSTable component in object
# storage, as a stalled S3 endpoint stops a read. Only the abort source of the storage ends the stop.
OPEN_COMPONENT_PAUSE = 'object_storage_open_component_pause'
# An error injection in alternator/export_service.cc that fails an export after the upload of its
# backup.
FAILURE_AFTER_BACKUP_UPLOAD = 'alternator_export_failure_after_backup_upload'
# An error injection in alternator/export_service.cc that refuses the deletion of the backup of a
# failed export, as S3 refuses an access.
BACKUP_DELETION_FAIL = 'alternator_export_backup_deletion_fail'

pytestmark = pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')


# The configuration and the command line of a node: the S3 server of the test is its only object
# storage endpoint, and the failure rules of the export are shorter.
def node_config(s3_storage: Storage):
    config = export_config(s3_storage) | {
        # A node that was down gets no hints, so it keeps the items that it missed.
        'hinted_handoff_enabled': False,
        # The load balancer splits and merges tablets after a refresh of these statistics.
        'tablet_load_stats_refresh_interval_in_seconds': 1,
        'error_injections_at_startup': [
            {'name': 'alternator_export_failure_timeout_seconds', 'value': str(FAILURE_TIMEOUT_SECONDS)},
            {'name': 'alternator_export_quick_cleanup_period_seconds', 'value': str(CLEANUP_PERIOD_SECONDS)},
            {'name': 'alternator_export_cleanup_retry_period_seconds', 'value': str(CLEANUP_PERIOD_SECONDS)},
        ],
    }
    cmdline = ['--smp', '2', '--logger-log-level', 'alternator-export-service=debug', '--logger-log-level', 'cluster_config_manager=debug']
    return config, cmdline


# Starts the nodes of `dcs`, a list of node counts by datacenter, with node_config() and the backup
# bucket of the exports. Each node has a rack of its own, unless `racks` gives the racks of the nodes
# of one datacenter.
async def start_cluster(manager: ScyllaClusterManager, s3_storage: Storage, dcs=(3,), racks=None):
    config, cmdline = node_config(s3_storage)
    servers = []
    for i, count in enumerate(dcs):
        placement = {'property_file': [{'dc': 'dc1', 'rack': rack} for rack in racks]} if racks else {'auto_rack_dc': f'dc{i + 1}'}
        servers += await manager.servers_add(count, config=config, cmdline=cmdline, **placement)
    await set_cluster_option(manager, servers, 'alternator_export_backup_bucket', s3_storage.bucket_name)
    await set_cluster_option(manager, servers, 'alternator_export_backup_prefix', BACKUP_PREFIX)
    return servers


# Sets the cluster configuration option `name` to `value`, a text or a bool, and waits until each node
# uses it. ALTER CLUSTER returns before the nodes refresh their cache of the options, which the export
# reads.
async def set_cluster_option(manager: ScyllaClusterManager, servers, name, value):
    text = str(value).lower() if isinstance(value, bool) else value
    cql, _ = await manager.get_ready_cql(servers)
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]
    await cql.run_async(f"ALTER CLUSTER WITH {name} = {text if isinstance(value, bool) else repr(text)}")
    for log, mark in zip(logs, marks):
        await log.wait_for(rf"Refreshed cluster config cache.*\b{name}={re.escape(text)}\b", from_mark=mark, timeout=60)


# Creates a table with `tablets` tablets and a sort key, and writes items to it: some items are
# overwritten, lose an attribute or are deleted, and the flushes put their versions in different
# SSTables. Returns the table. `replicas` selects what the replicas hold:
# - 'equal': each replica holds the same SSTables, and nothing repairs them;
# - 'repaired': an incremental repair marks the SSTables of the first writes as repaired;
# - 'one_missed': the last node is down for the later writes, and nothing repairs it.
async def create_table_with_items(manager: ScyllaClusterManager, servers, tablets: int, replicas='equal'):
    alternator = get_alternator(servers[0].ip_addr)
    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}, {'AttributeName': 'c', 'KeyType': 'RANGE'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}, {'AttributeName': 'c', 'AttributeType': 'N'}],
        Tags=[{'Key': 'system:initial_tablets', 'Value': str(tablets)}])
    async def flush():
        for s in servers:
            await manager.api.flush_keyspace(s.ip_addr, f'alternator_{table.name}')
    with table.batch_writer() as batch:
        for i in range(200):
            batch.put_item(Item={'p': f'p{i % 40}', 'c': i, 'v': 'old', 'x': i})
    await flush()
    if replicas == 'repaired':
        await manager.api.tablet_repair(servers[0].ip_addr, f'alternator_{table.name}', table.name, 'all', incremental_mode='incremental')
    if replicas == 'one_missed':
        await manager.server_stop_gracefully(servers[-1].server_id)
    with table.batch_writer() as batch:
        for i in range(0, 200, 3):
            batch.put_item(Item={'p': f'p{i % 40}', 'c': i, 'v': 'new'})
        for i in range(1, 200, 7):
            batch.delete_item(Key={'p': f'p{i % 40}', 'c': i})
    if replicas == 'one_missed':
        await manager.server_start(servers[-1].server_id)
    await flush()
    table.update_item(Key={'p': 'p2', 'c': 2}, UpdateExpression='REMOVE x')
    return table


def export_table(table, bucket):
    client = table.meta.client
    table_arn = client.describe_table(TableName=table.name)['Table']['TableArn']
    return client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=bucket, S3Prefix=EXPORT_PREFIX,
        ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn']


async def wait_for_export(alternator, export_arn, timeout=300):
    client = alternator.meta.client
    async def ended():
        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
        return desc if desc['ExportStatus'] != 'IN_PROGRESS' else None
    return await wait_for(ended, time.time() + timeout, period=0.5, label=f'export {export_arn}')


# Checks that the export holds each live item of the table once, in its latest version.
def check_exported_items(s3_storage: Storage, desc, table):
    expected = {(item['p'], item['c']): item for item in full_scan(table)}
    exported = read_exported_items(s3_storage.get_resource().meta.client, s3_storage.bucket_name, desc)
    assert len(exported) == len(expected)
    assert {(item['p'], item['c']): item for item in exported} == expected


# The objects of the backups in the bucket of the test.
def backup_objects(s3_storage: Storage):
    s3 = s3_storage.get_resource().meta.client
    response = s3.list_objects_v2(Bucket=s3_storage.bucket_name, Prefix=BACKUP_PREFIX + '/')
    return [o['Key'] for o in response.get('Contents', [])]


# The tags of the snapshots on the node.
async def snapshot_tags(manager: ScyllaClusterManager, server):
    return [s['key'] for s in await manager.api.client.get_json('/storage_service/snapshots', host=server.ip_addr)]


# The number of tablets that the node converted.
async def converted_tablets(manager: ScyllaClusterManager, server):
    metrics = await manager.metrics.query(server.ip_addr)
    return int(metrics.get('scylla_alternator_export_tablets_converted') or 0)


# The status and the phase of an export in system.alternator_exports, as the first of `servers` has them.
async def export_state(manager: ScyllaClusterManager, servers, export_arn):
    cql, hosts = await manager.get_ready_cql(servers)
    [row] = await cql.run_async(f'SELECT export_status, phase FROM system.alternator_exports WHERE {export_key_condition}',
                                export_key(export_arn), host=hosts[0])
    return row.export_status, row.phase


# Waits until the ended export completes its cleanup in S3: the deletion of its backup follows the end.
# A node can apply the group0 commands of the export later than another node.
async def wait_for_cleanup(manager: ScyllaClusterManager, servers, export_arn):
    async def cleaned_up():
        status, phase = await export_state(manager, servers, export_arn)
        return status in ('COMPLETED', 'FAILED') and phase != 'CLEANUP' or None
    await wait_for(cleaned_up, time.time() + 60, period=0.5, label=f'the cleanup of export {export_arn}')


# Aborts the export through its task in the task manager of the node.
async def abort_export(manager: ScyllaClusterManager, server, export_arn):
    tasks = await manager.api.get_tasks(server.ip_addr, 'alternator_exports')
    task_id = next(t['task_id'] for t in tasks if t['entity'] == export_arn)
    await manager.api.abort_task(server.ip_addr, task_id)


# Waits until one of `servers` entered the error injection `injection`.
async def wait_for_injection(manager: ScyllaClusterManager, servers, injection):
    await manager.api.wait_for_injection_enter_on_any([s.ip_addr for s in servers], injection, deadline=time.time() + 120)


async def release_injection(manager: ScyllaClusterManager, servers, injection):
    for s in servers:
        await manager.api.message_injection(s.ip_addr, injection)
        await manager.api.disable_injection(s.ip_addr, injection)


# Test the export of a table with replicas on three nodes and several tablets: the export holds each
# live item once, in its latest version, whether the replicas hold equal unrepaired copies, repaired
# copies, or one replica missed the later writes. Then no backup object and no snapshot is left, and
# each node describes the export.
@pytest.mark.parametrize('replicas', ['equal', 'repaired', 'one_missed'])
async def test_export_items_of_all_replicas(manager: ScyllaClusterManager, s3_storage: Storage, replicas):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=16, replicas=replicas)
    export_arn = export_table(table, s3_storage.bucket_name)
    desc = await wait_for_export(get_alternator(servers[1].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, table)
    await wait_for_cleanup(manager, servers, export_arn)
    assert backup_objects(s3_storage) == []
    export_id = export_id_of(export_arn)
    for s in servers:
        assert export_id not in await snapshot_tags(manager, s)
        # A node can describe the export before it applies the completion, so wait for the end.
        assert await wait_for_export(get_alternator(s.ip_addr), export_arn) == desc


# Test that only the nodes of the request datacenter take the snapshot of the export: the nodes of
# the other datacenter have no snapshot of it. The group0 leader, which coordinates the export, is in the
# other datacenter.
async def test_export_snapshot_of_one_datacenter(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage, dcs=(3, 3))
    table = await create_table_with_items(manager, servers[:3], tablets=4)
    # Only a voter of group0 can be its leader.
    voters = {host_id for host_id, is_voter in await get_current_group0_config(manager, servers[0]) if is_voter}
    leader = [s for s in servers[3:] if await manager.get_host_id(s.server_id) in voters][0]
    await ensure_group0_leader_on(manager, leader)
    for s in servers[:3]:
        await manager.api.enable_injection(s.ip_addr, AFTER_BACKUP_UPLOAD, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    await wait_for_injection(manager, servers[:3], AFTER_BACKUP_UPLOAD)
    export_id = export_id_of(export_arn)
    for s in servers[3:]:
        assert export_id not in await snapshot_tags(manager, s)
    await release_injection(manager, servers[:3], AFTER_BACKUP_UPLOAD)
    desc = await wait_for_export(get_alternator(servers[0].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, table)
    # Only the shards of the request datacenter convert.
    for s in servers[3:]:
        assert await converted_tablets(manager, s) == 0


# Test an export in a datacenter of 4 nodes in 3 racks, with 3 replicas of each tablet: the shards of
# all nodes convert the tablets, also of the tablets of which their node holds no replica.
async def test_export_more_nodes_than_replicas(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage, dcs=(4,), racks=['rack1', 'rack2', 'rack3', 'rack3'])
    table = await create_table_with_items(manager, servers, tablets=32)
    export_arn = export_table(table, s3_storage.bucket_name)
    desc = await wait_for_export(get_alternator(servers[0].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, table)
    for s in servers:
        assert await converted_tablets(manager, s) > 0


# Test that an export fails when a node that it needs is absent for too long: a replica node that the
# snapshot needs, or a node with SSTables to upload. The failure message names the node and the step.
# The node with SSTables to upload stops, or it is cut off, and continues its uploads after the export
# failed. The export stays in the phase CLEANUP until this node is back. Then the node deletes its
# snapshot of the export, and the cleanup deletes what the node uploaded.
@pytest.mark.parametrize('needed_for, cut_off', [('the snapshot', False), ('the upload of the backup', False), ('the upload of the backup', True)],
                         ids=['snapshot', 'upload-stopped', 'upload-cut_off'])
async def test_export_needed_node_absent(manager: ScyllaClusterManager, s3_storage: Storage, needed_for, cut_off):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=4)
    absent = servers[2]
    absent_host_id = await manager.get_host_id(absent.server_id)
    if needed_for == 'the snapshot':
        await manager.server_stop(absent.server_id, convict=True)
        export_arn = export_table(table, s3_storage.bucket_name)
    else:
        pause = BACKUP_UPLOAD_PAUSE if cut_off else UPLOAD_PAUSE
        await manager.api.enable_injection(absent.ip_addr, pause, one_shot=False)
        export_arn = export_table(table, s3_storage.bucket_name)
        await wait_for_injection(manager, [absent], pause)
        if cut_off:
            await manager.server_pause(absent.server_id)
            await asyncio.gather(*(manager.api.convict(s.ip_addr, absent_host_id) for s in servers[:2]))
        else:
            await manager.server_stop(absent.server_id, convict=True)
    desc = await wait_for_export(get_alternator(servers[0].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'NodeUnavailable'
    assert f'Node {absent_host_id}, which {needed_for} needs' in desc['FailureMessage']
    assert backup_objects(s3_storage) == []
    if needed_for == 'the upload of the backup':
        assert await export_state(manager, servers[:2], export_arn) == ('FAILED', 'CLEANUP')
        export_id = export_id_of(export_arn)
        if cut_off:
            await manager.server_unpause(absent.server_id)
            await release_injection(manager, [absent], pause)
        else:
            await manager.server_start(absent.server_id)
        async def snapshot_deleted():
            return export_id not in await snapshot_tags(manager, absent) or None
        await wait_for(snapshot_deleted, time.time() + 60, period=0.5, label='the deletion of the snapshot of the absent node')
        await wait_for_cleanup(manager, servers[:2], export_arn)
        assert backup_objects(s3_storage) == []


# Test that an export fails when its snapshot does not have a tablet. The snapshot skips an excluded
# node, so it does not have a tablet whose only replica is on such a node. The export then misses the
# items of the tablet, so it must not complete.
async def test_export_tablet_on_excluded_node(manager: ScyllaClusterManager, s3_storage: Storage):
    # With two nodes, each tablet of an Alternator table has one replica.
    servers = await start_cluster(manager, s3_storage, dcs=(2,))
    table = await create_table_with_items(manager, servers, tablets=8)
    await manager.api.disable_tablet_balancing(servers[0].ip_addr)
    # The third node holds no tablet. It keeps the majority of group0 after the stop of another node.
    config, cmdline = node_config(s3_storage)
    servers += await manager.servers_add(1, config=config, cmdline=cmdline, auto_rack_dc='dc1')
    tablets = await get_all_tablet_replicas(manager, servers[0], f'alternator_{table.name}', table.name)
    excluded_host_id = tablets[0].replicas[0][0]
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    excluded = servers[host_ids.index(excluded_host_id)]
    alive = next(s for s in servers if s != excluded)
    await manager.server_stop(excluded.server_id, convict=True)
    await manager.api.exclude_node(alive.ip_addr, [excluded_host_id])
    export_arn = export_table(get_alternator(alive.ip_addr).Table(table.name), s3_storage.bucket_name)
    desc = await wait_for_export(get_alternator(alive.ip_addr), export_arn)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'NodeUnavailable'
    assert 'excluded' in desc['FailureMessage']


# Test that an export fails when a replica node does not have the free disk space for the snapshot
# of the table. The snapshot request fails before any node takes the snapshot, and the failure
# message names the node.
async def test_export_insufficient_disk_space(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=4)
    full = servers[1]
    full_host_id = await manager.get_host_id(full.server_id)
    # With a capacity of one byte, the disk of the node is full. The node reloads its configuration
    # after the update, so wait until it uses the new capacity.
    await manager.server_update_config(full.server_id, 'data_file_capacity', 1)
    async def capacity_reloaded():
        return await manager.api.client.get_json('/v2/config/data_file_capacity', host=full.ip_addr) == 1 or None
    await wait_for(capacity_reloaded, time.time() + 60, period=0.2, label='the new data_file_capacity')
    try:
        export_arn = export_table(table, s3_storage.bucket_name)
        desc = await wait_for_export(get_alternator(servers[0].ip_addr), export_arn)
    finally:
        await manager.server_update_config(full.server_id, 'data_file_capacity', 0)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'InsufficientDiskSpace'
    assert str(full_host_id) in desc['FailureMessage']
    export_id = export_id_of(export_arn)
    for s in servers:
        assert export_id not in await snapshot_tags(manager, s)
    assert backup_objects(s3_storage) == []


# Test that an abort ends an export that is stopped in an upload of its backup, or in a read of the
# backup for a conversion, as a stalled S3 endpoint stops it. The abort reaches the upload and the read,
# so the export fails at once, and deletes its backup.
@pytest.mark.parametrize('injection', [BACKUP_UPLOAD_PAUSE, OPEN_COMPONENT_PAUSE])
async def test_export_abort_stops_a_stalled_request(manager: ScyllaClusterManager, s3_storage: Storage, injection):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=2)
    for s in servers:
        await manager.api.enable_injection(s.ip_addr, injection, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    await wait_for_injection(manager, servers, injection)
    stopped = [s for s in servers if await manager.api.get_injection_enter_count(s.ip_addr, injection)]
    await abort_export(manager, servers[0], export_arn)
    if injection == BACKUP_UPLOAD_PAUSE:
        log = await manager.server_open_log(stopped[0].server_id)
        # The stop of the backup and the stop of the snapshot race, and only the first one logs.
        await log.wait_for('Stopping the uploads of the (backup|snapshot)', timeout=60)
        await release_injection(manager, servers, injection)
    # The read stays stopped for at least 2 minutes, unless the abort ends it.
    desc = await wait_for_export(get_alternator(servers[0].ip_addr), export_arn, timeout=60)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'ExportAborted'
    assert backup_objects(s3_storage) == []


# Test that an abort also ends the uploads of a backup whose coordinating node stopped. The other nodes
# continue their uploads, and no request stops them. The cleanup deletes the backup only after these
# uploads end, so none of their objects stays in the bucket.
async def test_export_abort_after_backup_node_stopped(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=2)
    for s in servers:
        await manager.api.enable_injection(s.ip_addr, BACKUP_UPLOAD_PAUSE, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    for s in servers:
        await wait_for_injection(manager, [s], BACKUP_UPLOAD_PAUSE)
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    [backup_node] = [s for s, log in zip(servers, logs) if await log.grep('Requesting backup .* of ')]
    await manager.server_stop(backup_node.server_id, convict=True)
    alive = [s for s in servers if s != backup_node]
    await abort_export(manager, alive[0], export_arn)
    for s, log in zip(servers, logs):
        if s != backup_node:
            await log.wait_for('Stopping the uploads of the snapshot', timeout=60)
    await release_injection(manager, alive, BACKUP_UPLOAD_PAUSE)
    desc = await wait_for_export(get_alternator(alive[0].ip_addr), export_arn, timeout=60)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'ExportAborted'
    assert backup_objects(s3_storage) == []


# Test that the cleanup in S3 of a failed export continues after the export ends. An error injection
# fails the export after the upload of its backup. S3 refuses the deletion of the backup, so the
# export ends FAILED in the phase CLEANUP, with its backup. When S3 accepts the deletion again, the
# coordinator deletes the backup and clears the phase.
async def test_export_cleanup_continues_after_failure(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage, dcs=(1,))
    table = await create_table_with_items(manager, servers, tablets=2)
    server = servers[0]
    await manager.api.enable_injection(server.ip_addr, FAILURE_AFTER_BACKUP_UPLOAD, one_shot=True)
    await manager.api.enable_injection(server.ip_addr, BACKUP_DELETION_FAIL, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    desc = await wait_for_export(get_alternator(server.ip_addr), export_arn)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'InternalError'
    async def in_cleanup():
        return await export_state(manager, servers, export_arn) == ('FAILED', 'CLEANUP') or None
    await wait_for(in_cleanup, time.time() + 60, period=0.5, label='the phase CLEANUP')
    assert backup_objects(s3_storage)
    await manager.api.disable_injection(server.ip_addr, BACKUP_DELETION_FAIL)
    await wait_for_cleanup(manager, servers, export_arn)
    assert backup_objects(s3_storage) == []


# Test that an export continues when the group0 leader, which coordinates the exports, changes during the
# backup, the conversion or the finalization: another node becomes the leader, or the leader stops and
# does not start again. The first leader is also the node that accepted the request. If the first leader
# continues to run, the new one joins the running step and does not start it again.
@pytest.mark.parametrize('pause', [AFTER_BACKUP_UPLOAD, CONVERSION_PAUSE, FINALIZATION_PAUSE], ids=['backup', 'conversion', 'finalization'])
@pytest.mark.parametrize('leader_stops', [False, True], ids=['new_leader', 'leader_stopped'])
async def test_export_leader_changes(manager: ScyllaClusterManager, s3_storage: Storage, pause, leader_stops):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=8)
    await ensure_group0_leader_on(manager, servers[0])
    for s in servers:
        await manager.api.enable_injection(s.ip_addr, pause, one_shot=False)
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]
    export_arn = export_table(table, s3_storage.bucket_name)
    await wait_for_injection(manager, servers, pause)
    alive = servers[1:] if leader_stops else servers
    if leader_stops:
        await manager.server_stop(servers[0].server_id, convict=True)
    else:
        await ensure_group0_leader_on(manager, servers[1])
        if pause == CONVERSION_PAUSE:
            # The conversions of the second leader wait for the shards. After another change of the leader,
            # they have an old Raft term, so the shards refuse them.
            log = await manager.server_open_log(servers[1].server_id)
            await log.wait_for('this node coordinates the export', timeout=60)
            await ensure_group0_leader_on(manager, servers[2])
            await release_injection(manager, servers, pause)
            refused = [asyncio.create_task(l.wait_for('The Raft term of the coordinator is', from_mark=mark, timeout=60)) for l, mark in zip(logs, marks)]
            done, pending = await asyncio.wait(refused, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for task in done:
                task.result()
        else:
            joined = [asyncio.create_task(log.wait_for('already runs on this node', from_mark=mark, timeout=60)) for log, mark in zip(logs, marks)]
            done, pending = await asyncio.wait(joined, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for task in done:
                task.result()
            # One node entered the step, once.
            assert sum([await manager.api.get_injection_enter_count(s.ip_addr, pause) for s in servers]) == 1
    if leader_stops:
        # The new leader sends the step to a node that is paused too, or that was paused before.
        await wait_for_injection(manager, alive, pause)
    await release_injection(manager, alive, pause)
    desc = await wait_for_export(get_alternator(servers[1].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, get_alternator(servers[1].ip_addr).Table(table.name))
    await wait_for_cleanup(manager, alive, export_arn)
    assert backup_objects(s3_storage) == []


# Test that an export completes when a node that is not the group0 leader stops during its conversion of
# a tablet: the conversion RPC fails, and another shard converts the tablet.
async def test_export_converting_node_stopped(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=8)
    await ensure_group0_leader_on(manager, servers[0])
    stopped = servers[2]
    await manager.api.enable_injection(stopped.ip_addr, CONVERSION_PAUSE, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    await wait_for_injection(manager, [stopped], CONVERSION_PAUSE)
    await manager.server_stop(stopped.server_id, convict=True)
    desc = await wait_for_export(get_alternator(servers[0].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, table)


# Test that the snapshot of an export holds the tablet operations only while the snapshot request
# runs. A tablet migration waits for the request. After the snapshot, while the export waits after
# the upload of its backup, a migration, a split and a merge complete. The export then converts the
# tablets of its snapshot.
async def test_export_tablet_operations(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage, dcs=(1,))
    server = servers[0]
    table = await create_table_with_items(manager, servers, tablets=2)
    ks, cf = f'alternator_{table.name}', table.name
    async def move_a_tablet():
        tablet = (await get_all_tablet_replicas(manager, server, ks, cf))[0]
        host, shard = tablet.replicas[0]
        await manager.api.move_tablet(server.ip_addr, ks, cf, host, shard, host, 1 - shard, tablet.last_token)
    log = await manager.server_open_log(server.server_id)
    async def resize(injection, operation):
        before = await get_tablet_count(manager, server, ks, cf)
        mark = await log.mark()
        await manager.api.enable_injection(server.ip_addr, injection, one_shot=False)
        await log.wait_for(f'Detected tablet {operation} for table', from_mark=mark, timeout=120)
        await manager.api.disable_injection(server.ip_addr, injection)
        assert (await get_tablet_count(manager, server, ks, cf) > before) == (operation == 'split')
    await manager.api.set_logger_level(server.ip_addr, 'raft_topology', 'debug')
    await manager.api.enable_injection(server.ip_addr, DISK_CHECK_PAUSE, one_shot=False)
    await manager.api.enable_injection(server.ip_addr, AFTER_BACKUP_UPLOAD, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    await wait_for_injection(manager, servers, DISK_CHECK_PAUSE)
    mark = await log.mark()
    migration = asyncio.create_task(move_a_tablet())
    await log.wait_for('transit_tablet\\(\\): topology state machine is busy: snapshot tables', from_mark=mark, timeout=60)
    assert not migration.done()
    await release_injection(manager, servers, DISK_CHECK_PAUSE)
    await migration
    await wait_for_injection(manager, servers, AFTER_BACKUP_UPLOAD)
    await move_a_tablet()
    await resize('tablet_force_tablet_count_increase', 'split')
    await resize('tablet_force_tablet_count_decrease', 'merge')
    await release_injection(manager, servers, AFTER_BACKUP_UPLOAD)
    desc = await wait_for_export(get_alternator(server.ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, table)
