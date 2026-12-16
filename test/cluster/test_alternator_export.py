#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests of the Alternator export to S3 (ExportTableToPointInTime) on a cluster. The export backs up
# the table in the datacenter of the node that accepts the request, all shards of that datacenter
# convert the backup, and the export continues after the failure of a node or of its coordinator.
# The tests of the API are in test/alternator/test_export.py.

import asyncio
import logging
import re
import time
import uuid

import pytest

from test.alternator.util import export_id_of, full_scan, read_exported_items, unique_table_name
from test.cluster.test_alternator import alternator_config, get_alternator
from test.pylib.object_storage import Storage
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_count
from test.pylib.util import wait_for

logger = logging.getLogger(__name__)

# The failure rules of the export are shorter in these tests (see alternator/export_service.cc): a
# node that the export needs and that is absent for this many seconds, or a step that keeps failing
# for so long, fails the export. The watchdog removes a coordinator that is absent for so long.
FAILURE_TIMEOUT_SECONDS = 20
# How often the coordinator checks an absent node, and the watchdog checks the coordinators.
CHECK_PERIOD_SECONDS = 1

# The prefix of the backups of the exports in the bucket of the test. The exports themselves go
# under EXPORT_PREFIX in the same bucket.
BACKUP_PREFIX = 'backups'
EXPORT_PREFIX = 'exports'

# Error injections in alternator/export_service.cc that stop an export.
BEFORE_SNAPSHOT = 'alternator_export_before_snapshot'
AFTER_BACKUP_UPLOAD = 'alternator_export_after_backup_upload'
CONVERSION_PAUSE = 'alternator_export_conversion_pause'
FINALIZATION_PAUSE = 'alternator_export_finalization_pause'
MANIFEST_UPLOAD_PAUSE = 'alternator_export_manifest_upload_pause'
# An error injection in service/storage_proxy.cc that stops the snapshot request of an export in its
# check of the free disk space, while the request holds the tablet operations.
DISK_CHECK_PAUSE = 'snapshot_disk_space_check_pause'
# An error injection in db/snapshot/cluster_backup.cc that stops the upload of each SSTable file.
UPLOAD_PAUSE = 'backup_task_pause'
# An error injection in sstables/storage.cc that stops the open of each SSTable component in object
# storage, as a stalled S3 endpoint stops a read. Only the abort source of the storage ends the stop.
OPEN_COMPONENT_PAUSE = 'object_storage_open_component_pause'
# An error injection in alternator/export_service.cc that fails an export after the upload of its
# backup.
FAILURE_AFTER_BACKUP_UPLOAD = 'alternator_export_failure_after_backup_upload'
# An error injection in alternator/export_service.cc that refuses the deletion of the backup of a
# failed export, as S3 refuses an access.
BACKUP_DELETION_FAIL = 'alternator_export_backup_deletion_fail'
# Error injections that stop the application of group0 commands, and the group0 read barrier.
BLOCK_APPLY = 'group0_state_machine::block_apply'
BLOCK_BARRIER = 'migration_manager_block_group0_barrier'

pytestmark = pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')


# The configuration and the command line of a node: the S3 server of the test is its only object
# storage endpoint, and the failure rules of the export are shorter.
def node_config(s3_storage: Storage):
    config = alternator_config | {
        'object_storage_endpoints': s3_storage.create_endpoint_conf(),
        'tablets_mode_for_new_keyspaces': 'enabled',
        # A node that was down gets no hints, so it keeps the items that it missed.
        'hinted_handoff_enabled': False,
        'error_injections_at_startup': [
            {'name': 'alternator_export_failure_timeout_seconds', 'value': str(FAILURE_TIMEOUT_SECONDS)},
            {'name': 'alternator_export_check_period_seconds', 'value': str(CHECK_PERIOD_SECONDS)},
            {'name': 'alternator_export_cleanup_retry_period_seconds', 'value': str(CHECK_PERIOD_SECONDS)},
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


# The status and the phase of an export in system.alternator_exports, as one of `servers` has them.
async def export_state(manager: ScyllaClusterManager, servers, export_arn):
    cql, _ = await manager.get_ready_cql(servers)
    rows = await cql.run_async('SELECT export_arn, export_status, phase FROM system.alternator_exports')
    return next((row.export_status, row.phase) for row in rows if row.export_arn == export_arn)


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
# the other datacenter have no snapshot of it.
async def test_export_snapshot_of_one_datacenter(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage, dcs=(3, 3))
    table = await create_table_with_items(manager, servers[:3], tablets=4)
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


# Test that another node of the request datacenter completes an export whose coordinator stops for
# good: after the upload of the backup, during the conversion, and during the finalization. The node
# that accepts the request is the coordinator. The watchdog removes it, and another node takes the export over. A coordinator
# that stops before the end of the upload holds replicas that the backup needs, so the export fails,
# as test_export_needed_node_absent shows. test_export_more_nodes_than_replicas stops a coordinator
# without replicas during the upload.
@pytest.mark.parametrize('injection', [AFTER_BACKUP_UPLOAD, CONVERSION_PAUSE, FINALIZATION_PAUSE],
        ids=['after_upload', 'conversion', 'finalization'])
async def test_export_coordinator_stopped(manager: ScyllaClusterManager, s3_storage: Storage, injection):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=8)
    coordinator = servers[0]
    survivors = servers[1:]
    # In the conversion case only the conversions of the survivors stop: their 4 shards hold one
    # tablet each, and the 2 shards of the coordinator convert the other 4 tablets.
    stopped = survivors if injection == CONVERSION_PAUSE else servers
    for s in stopped:
        await manager.api.enable_injection(s.ip_addr, injection, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    await wait_for_injection(manager, stopped, injection)
    if injection == CONVERSION_PAUSE:
        async def coordinator_converted_its_tablets():
            return await converted_tablets(manager, coordinator) == 4 or None
        await wait_for(coordinator_converted_its_tablets, time.time() + 120, period=0.2, label='4 tablets converted by the coordinator')
    logger.info(f'Stopping the coordinator {coordinator}')
    converted_before = sum([await converted_tablets(manager, s) for s in survivors])
    await manager.server_stop(coordinator.server_id, convict=True)
    await release_injection(manager, survivors, injection)
    desc = await wait_for_export(get_alternator(survivors[0].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, get_alternator(survivors[0].ip_addr).Table(table.name))
    if injection == CONVERSION_PAUSE:
        # The export keeps the tablets that the old coordinator converted: the survivors convert only
        # the other 4.
        assert sum([await converted_tablets(manager, s) for s in survivors]) == 4
    if injection == FINALIZATION_PAUSE:
        # Each tablet has its data file, so the new coordinator converts no tablet again.
        assert sum([await converted_tablets(manager, s) for s in survivors]) == converted_before


# Test that an export completes when its coordinator stops responding, and later responds again:
# another node takes the export over, and the old coordinator, which has an older generation of the
# export, cannot change the export or add data files to it. The old coordinator applies no group0
# command after its pause, so its group0 state of the export stays old: its conversions must do a
# group0 read barrier before they complete their uploads.
async def test_export_coordinator_cut_off(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage)
    # The export keeps its backup. Else the conversions of the old coordinator fail when they read
    # the deleted backup, and do not reach the read barrier.
    await set_cluster_option(manager, servers, 'alternator_export_keep_backup', True)
    table = await create_table_with_items(manager, servers, tablets=8)
    for s in servers:
        await manager.api.enable_injection(s.ip_addr, CONVERSION_PAUSE, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    coordinator = servers[0]
    # A conversion of the coordinator waits at the injection: it continues after the pause.
    await wait_for_injection(manager, [coordinator], CONVERSION_PAUSE)
    await manager.api.enable_injection(coordinator.ip_addr, BLOCK_APPLY, one_shot=True)
    await manager.api.enable_injection(coordinator.ip_addr, BLOCK_BARRIER, one_shot=False)
    # The old coordinator does not fail the export on its own. Else it stops its conversions before
    # they complete their uploads. An enabled injection keeps its parameters, so disable it first.
    await manager.api.disable_injection(coordinator.ip_addr, 'alternator_export_failure_timeout_seconds')
    await manager.api.enable_injection(coordinator.ip_addr, 'alternator_export_failure_timeout_seconds', one_shot=False,
            parameters={'value': '3600'})
    logger.info(f'Pausing the coordinator {coordinator}')
    await manager.server_pause(coordinator.server_id)
    survivors = servers[1:]
    await release_injection(manager, survivors, CONVERSION_PAUSE)
    alternator = get_alternator(survivors[0].ip_addr)
    desc = await wait_for_export(alternator, export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    await manager.server_unpause(coordinator.server_id)
    # The conversions of the old coordinator continue now. A conversion with an old group0 state
    # would complete its upload. The read barrier holds it instead.
    await release_injection(manager, [coordinator], CONVERSION_PAUSE)
    async def conversions_running():
        metrics = await manager.metrics.query(coordinator.ip_addr)
        return metrics.get('scylla_alternator_export_conversions_running') or 0
    async def uploaded_or_held():
        if await manager.api.get_injection_enter_count(coordinator.ip_addr, BLOCK_BARRIER) > 0:
            return True
        return await conversions_running() == 0 or None
    await wait_for(uploaded_or_held, time.time() + 120, period=0.5, label='the uploads or the read barrier of the old coordinator')
    # The old coordinator applies the group0 commands, and its conversions see that the export ended.
    await manager.api.message_injection(coordinator.ip_addr, BLOCK_APPLY)
    await release_injection(manager, [coordinator], BLOCK_BARRIER)
    async def conversions_ended():
        return await conversions_running() == 0 or None
    await wait_for(conversions_ended, time.time() + 120, period=0.5, label='the end of the conversions of the old coordinator')
    await manager.server_sees_others(coordinator.server_id, len(survivors))
    assert alternator.meta.client.describe_export(ExportArn=export_arn)['ExportDescription'] == desc
    check_exported_items(s3_storage, desc, alternator.Table(table.name))


# Test exports in a datacenter of 4 nodes in 3 racks, with 3 replicas of each tablet:
# - The shards of all nodes convert the tablets, also of the tablets of which their node holds no
#   replica.
# - The coordinator of an export of a table with one tablet holds no replica of it. It stops for good
#   during the upload of the backup. Another node takes the export over, and sends new upload requests
#   while the requests of the first coordinator still run. The export completes, and leaves no backup
#   and no snapshot.
async def test_export_more_nodes_than_replicas(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage, dcs=(4,), racks=['rack1', 'rack2', 'rack3', 'rack3'])
    table = await create_table_with_items(manager, servers, tablets=32)
    export_arn = export_table(table, s3_storage.bucket_name)
    desc = await wait_for_export(get_alternator(servers[0].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, table)
    for s in servers:
        assert await converted_tablets(manager, s) > 0

    table = await create_table_with_items(manager, servers, tablets=1)
    cql, _ = await manager.get_ready_cql(servers)
    rows = await cql.run_async(f"SELECT replicas FROM system.tablets WHERE keyspace_name = 'alternator_{table.name}' "
            f"AND table_name = '{table.name}' ALLOW FILTERING")
    replica_hosts = {str(host) for host, _ in rows[0].replicas}
    replicas = [s for s in servers if str(await manager.get_host_id(s.server_id)) in replica_hosts]
    [coordinator] = [s for s in servers if s not in replicas]
    for s in replicas:
        await manager.api.enable_injection(s.ip_addr, UPLOAD_PAUSE, one_shot=False)
    export_arn = export_table(get_alternator(coordinator.ip_addr).Table(table.name), s3_storage.bucket_name)
    await wait_for_injection(manager, replicas, UPLOAD_PAUSE)
    logs = [await manager.server_open_log(s.server_id) for s in replicas]
    marks = [await log.mark() for log in logs]
    logger.info(f'Stopping the coordinator {coordinator}')
    await manager.server_stop(coordinator.server_id, convict=True)
    took_over = [asyncio.create_task(log.wait_for('took over the export', from_mark=mark, timeout=120)) for log, mark in zip(logs, marks)]
    done, pending = await asyncio.wait(took_over, return_when=asyncio.FIRST_COMPLETED)
    for task in pending:
        task.cancel()
    task = next(iter(done))
    position, _ = task.result()
    # The new coordinator is a replica too, so it sends an upload request to itself. That upload
    # waits at the pause too, so the uploads of the two coordinators overlap.
    await logs[took_over.index(task)].wait_for('Got backup request for snapshot', from_mark=position, timeout=120)
    await release_injection(manager, replicas, UPLOAD_PAUSE)
    desc = await wait_for_export(get_alternator(replicas[0].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, get_alternator(replicas[0].ip_addr).Table(table.name))
    await wait_for_cleanup(manager, replicas, export_arn)
    assert backup_objects(s3_storage) == []
    for s in replicas:
        assert export_id_of(export_arn) not in await snapshot_tags(manager, s)


# Test that an export fails when a node that it needs is absent for too long: a replica node that the
# snapshot needs, or a node that stops with SSTables to upload. The failure message names the node
# and the step. The node that stops during the upload keeps its snapshot of the export, and deletes
# it when it starts again.
@pytest.mark.parametrize('needed_for', ['the snapshot', 'the upload of the backup'], ids=['snapshot', 'upload'])
async def test_export_needed_node_absent(manager: ScyllaClusterManager, s3_storage: Storage, needed_for):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=4)
    absent = servers[2]
    absent_host_id = await manager.get_host_id(absent.server_id)
    if needed_for == 'the snapshot':
        await manager.server_stop(absent.server_id, convict=True)
        export_arn = export_table(table, s3_storage.bucket_name)
    else:
        await manager.api.enable_injection(absent.ip_addr, UPLOAD_PAUSE, one_shot=False)
        export_arn = export_table(table, s3_storage.bucket_name)
        await wait_for_injection(manager, [absent], UPLOAD_PAUSE)
        await manager.server_stop(absent.server_id, convict=True)
    desc = await wait_for_export(get_alternator(servers[0].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'NodeUnavailable'
    assert f'Node {absent_host_id}, which {needed_for} needs' in desc['FailureMessage']
    assert backup_objects(s3_storage) == []
    if needed_for == 'the upload of the backup':
        export_id = export_id_of(export_arn)
        await manager.server_start(absent.server_id)
        async def snapshot_deleted():
            return export_id not in await snapshot_tags(manager, absent) or None
        await wait_for(snapshot_deleted, time.time() + 60, period=0.5, label='the deletion of the snapshot of the absent node')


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


# Test that a coordinator which another node replaced takes no snapshot when it continues. The old
# coordinator stops before its snapshot. It holds replicas, so the export fails without it. Then the
# old coordinator continues with its old group0 state, in which it still coordinates the export.
async def test_export_replaced_coordinator_takes_no_snapshot(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=4)
    coordinator = servers[0]
    await manager.api.enable_injection(coordinator.ip_addr, BEFORE_SNAPSHOT, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    await wait_for_injection(manager, [coordinator], BEFORE_SNAPSHOT)
    await manager.api.enable_injection(coordinator.ip_addr, BLOCK_APPLY, one_shot=True)
    await manager.server_pause(coordinator.server_id)
    desc = await wait_for_export(get_alternator(servers[1].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'NodeUnavailable'
    log = await manager.server_open_log(coordinator.server_id)
    mark = await log.mark()
    await manager.server_unpause(coordinator.server_id)
    await release_injection(manager, [coordinator], BEFORE_SNAPSHOT)
    # The old coordinator starts its read barrier while its group0 state is old.
    await log.wait_for('checks after a group0 read barrier that generation 1 still coordinates it', from_mark=mark, timeout=60)
    await manager.api.message_injection(coordinator.ip_addr, BLOCK_APPLY)
    # The old coordinator ends, and each topology request that it sent is done.
    await log.wait_for('no longer coordinates generation 1', from_mark=mark, timeout=120)
    await manager.api.quiesce_topology(servers[1].ip_addr)
    export_id = export_id_of(export_arn)
    for s in servers:
        assert export_id not in await snapshot_tags(manager, s)
    assert backup_objects(s3_storage) == []


# Test that an abort ends an export whose conversion is stopped in a read of the backup, as a stalled
# S3 endpoint stops it. The abort of the conversion reaches the storage of the backup SSTables, so the
# export fails at once, and does not wait for the read.
async def test_export_abort_stops_a_stalled_read(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage, dcs=(1,))
    table = await create_table_with_items(manager, servers, tablets=2)
    await manager.api.enable_injection(servers[0].ip_addr, OPEN_COMPONENT_PAUSE, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    await wait_for_injection(manager, servers, OPEN_COMPONENT_PAUSE)
    await abort_export(manager, servers[0], export_arn)
    # The read stays stopped for 5 minutes, unless the abort ends it.
    desc = await wait_for_export(get_alternator(servers[0].ip_addr), export_arn, timeout=60)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'ExportAborted'
    await manager.api.disable_injection(servers[0].ip_addr, OPEN_COMPONENT_PAUSE)


# Test that the cleanup in S3 of a failed export continues after the export ends. An error injection
# fails the export after the upload of its backup. S3 refuses the deletion of the backup, so the
# export ends FAILED in the phase CLEANUP, with its backup. When S3 accepts the deletion again, a node
# deletes the backup and clears the phase: the coordinator, or another node of the request DC after
# the coordinator stops.
@pytest.mark.parametrize('stop_coordinator', [False, True])
async def test_export_cleanup_continues_after_failure(manager: ScyllaClusterManager, s3_storage: Storage, stop_coordinator):
    servers = await start_cluster(manager, s3_storage, dcs=(3 if stop_coordinator else 1,))
    coordinator = servers[0]
    table = await create_table_with_items(manager, servers, tablets=2)
    await manager.api.enable_injection(coordinator.ip_addr, FAILURE_AFTER_BACKUP_UPLOAD, one_shot=True)
    for s in servers:
        await manager.api.enable_injection(s.ip_addr, BACKUP_DELETION_FAIL, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    desc = await wait_for_export(get_alternator(coordinator.ip_addr), export_arn)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'InternalError'
    if stop_coordinator:
        await manager.server_stop_gracefully(coordinator.server_id)
        servers = servers[1:]
    # Another node can apply the end of the export later than the coordinator.
    async def in_cleanup():
        return await export_state(manager, servers, export_arn) == ('FAILED', 'CLEANUP') or None
    await wait_for(in_cleanup, time.time() + 60, period=0.5, label='the phase CLEANUP')
    assert backup_objects(s3_storage)
    for s in servers:
        await manager.api.disable_injection(s.ip_addr, BACKUP_DELETION_FAIL)
    await wait_for_cleanup(manager, servers, export_arn)
    assert backup_objects(s3_storage) == []


# Test that a coordinator that restarts during the conversion continues its export with the same
# generation, as in a rolling restart. The failure timeout of the other nodes is one hour here, so no
# other node takes the export over.
async def test_export_coordinator_restarted(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage)
    table = await create_table_with_items(manager, servers, tablets=8)
    coordinator = servers[0]
    for s in servers[1:]:
        # An enabled injection keeps its parameters, so disable it first.
        await manager.api.disable_injection(s.ip_addr, 'alternator_export_failure_timeout_seconds')
        await manager.api.enable_injection(s.ip_addr, 'alternator_export_failure_timeout_seconds', one_shot=False,
                parameters={'value': '3600'})
    await manager.api.enable_injection(coordinator.ip_addr, CONVERSION_PAUSE, one_shot=False)
    export_arn = export_table(table, s3_storage.bucket_name)
    await wait_for_injection(manager, [coordinator], CONVERSION_PAUSE)
    # The node starts without the pause.
    await manager.server_restart(coordinator.server_id)
    desc = await wait_for_export(get_alternator(servers[1].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, table)
    cql, _ = await manager.get_ready_cql(servers)
    rows = await cql.run_async('SELECT export_arn, coordinator_generation FROM system.alternator_exports')
    assert [row.coordinator_generation for row in rows if row.export_arn == export_arn] == [1]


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


# Test that a coordinator which cannot confirm that it still coordinates the export stops its S3
# requests: the upload of the manifests waits, and no group0 read barrier of the node completes. After
# a third of the failure timeout the coordinator stops. When the barriers complete again, the node
# starts the coordinator again, and the export completes.
async def test_export_coordinator_lease(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage, dcs=(1,))
    server = servers[0]
    table = await create_table_with_items(manager, servers, tablets=2)
    await manager.api.enable_injection(server.ip_addr, MANIFEST_UPLOAD_PAUSE, one_shot=True)
    export_arn = export_table(table, s3_storage.bucket_name)
    await wait_for_injection(manager, servers, MANIFEST_UPLOAD_PAUSE)
    log = await manager.server_open_log(server.server_id)
    mark = await log.mark()
    await manager.api.enable_injection(server.ip_addr, BLOCK_BARRIER, one_shot=False)
    await log.wait_for('cannot confirm that generation 1 coordinates the export', from_mark=mark, timeout=60)
    await release_injection(manager, servers, BLOCK_BARRIER)
    desc = await wait_for_export(get_alternator(server.ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc, table)
