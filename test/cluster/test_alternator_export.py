#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests of the Alternator export to S3 (ExportTableToPointInTime) on a cluster of several nodes:
# the tablets of the table are exported by all the nodes, and the export survives the loss of a
# node which exports a tablet, the loss of the topology coordinator, and the resize of the table.
# The tests of the API itself are in test/alternator/test_export.py.

import asyncio
import gzip
import json
import logging
import time

import pytest

from test.cluster.test_alternator import alternator_config, get_alternator
from test.cluster.util import get_topology_coordinator
from test.pylib.object_storage import Storage, StorageFactory
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for

logger = logging.getLogger(__name__)

# Stops a tablet export before it writes an item (see export_service::export_tablet()).
EXPORT_PAUSE_INJECTION = 'alternator_export_tablet_pause'

ITEM_COUNT = 100


@pytest.fixture
async def s3_storage(object_storage_factory: StorageFactory) -> Storage:
    return await object_storage_factory("s3")


# Starts `node_count` nodes in one datacenter, with the S3 server of the test as their only
# object storage endpoint, and returns them.
async def start_cluster(manager: ScyllaClusterManager, s3_storage: Storage, node_count: int = 3):
    config = alternator_config | {
        'object_storage_endpoints': s3_storage.create_endpoint_conf(),
        'tablets_mode_for_new_keyspaces': 'enabled',
    }
    cmdline = ['--smp', '2', '--logger-log-level', 'raft_topology=debug', '--logger-log-level', 'alternator-export=debug']
    return await manager.servers_add(node_count, config=config, cmdline=cmdline, auto_rack_dc='dc1')


# Creates a table with `tablets` tablets, replicated to all three nodes, with ITEM_COUNT items.
def create_table_with_items(alternator, tablets: int):
    table = alternator.create_table(TableName=f'export_{int(time.time() * 1000)}',
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
        Tags=[{'Key': 'system:initial_tablets', 'Value': str(tablets)}])
    with table.batch_writer() as batch:
        for i in range(ITEM_COUNT):
            batch.put_item(Item={'p': f'item{i}', 'v': i})
    return table


def start_export(table, bucket):
    client = table.meta.client
    return client.export_table_to_point_in_time(TableArn=client.describe_table(TableName=table.name)['Table']['TableArn'],
        S3Bucket=bucket)['ExportDescription']['ExportArn']


async def wait_for_export(alternator, export_arn, timeout=120):
    client = alternator.meta.client
    async def finished():
        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
        return desc if desc['ExportStatus'] != 'IN_PROGRESS' else None
    return await wait_for(finished, time.time() + timeout, period=0.2, label=f'export {export_arn}')


# Reads the export through its manifests, and checks that it has each item of the table exactly
# once.
def check_exported_items(s3_storage: Storage, desc):
    s3 = s3_storage.get_resource().meta.client
    bucket = s3_storage.bucket_name
    summary = json.loads(s3.get_object(Bucket=bucket, Key=desc['ExportManifest'])['Body'].read())
    manifest_files = s3.get_object(Bucket=bucket, Key=summary['manifestFilesS3Key'])['Body'].read()
    exported = []
    for line in manifest_files.decode().splitlines():
        data_file = s3.get_object(Bucket=bucket, Key=json.loads(line)['dataFileS3Key'])['Body'].read()
        exported += [json.loads(item)['Item']['p']['S'] for item in gzip.decompress(data_file).decode().splitlines()]
    assert sorted(exported) == sorted(f'item{i}' for i in range(ITEM_COUNT))
    assert desc['ItemCount'] == ITEM_COUNT
    assert summary['itemCount'] == ITEM_COUNT


async def enable_pause(manager: ScyllaClusterManager, servers):
    for s in servers:
        await manager.api.enable_injection(s.ip_addr, EXPORT_PAUSE_INJECTION, one_shot=False)


async def release_pause(manager: ScyllaClusterManager, servers):
    for s in servers:
        await manager.api.message_injection(s.ip_addr, EXPORT_PAUSE_INJECTION)
        await manager.api.disable_injection(s.ip_addr, EXPORT_PAUSE_INJECTION)


# Waits until a node stops a tablet export, and returns that node.
async def wait_for_paused_node(manager: ScyllaClusterManager, servers):
    async def paused_node():
        for s in servers:
            if await manager.api.get_injection_enter_count(s.ip_addr, EXPORT_PAUSE_INJECTION) > 0:
                return s
        return None
    return await wait_for(paused_node, time.time() + 60, period=0.1, label='a paused tablet export')


# Test that the tablets of a table are exported by the nodes of the cluster, and that the export
# has all the items once. The export is described through every node.
async def test_export_on_all_nodes(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage)
    alternators = [get_alternator(s.ip_addr) for s in servers]
    table = create_table_with_items(alternators[0], tablets=8)
    export_arn = start_export(table, s3_storage.bucket_name)
    desc = await wait_for_export(alternators[1], export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc)
    for alternator in alternators:
        assert alternator.meta.client.describe_export(ExportArn=export_arn)['ExportDescription'] == desc


# Test that the export of a tablet is started again on another replica when the node which exports
# it goes down, and that the export completes with each item once: the data file which the node
# did not finish is not in the manifest.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_export_node_down_during_tablet_export(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage)
    alternator = get_alternator(servers[0].ip_addr)
    table = create_table_with_items(alternator, tablets=4)
    coordinator = await manager.find_server_by_host_id(servers, await get_topology_coordinator(manager))
    # Pause only on the nodes which are not the coordinator, so that the one stopped is a worker.
    workers = [s for s in servers if s.server_id != coordinator.server_id]
    await enable_pause(manager, workers)
    export_arn = start_export(table, s3_storage.bucket_name)
    paused = await wait_for_paused_node(manager, workers)
    logger.info(f'Stopping {paused}, which exports a tablet')
    await manager.server_stop(paused.server_id, convict=True)
    await release_pause(manager, [s for s in workers if s.server_id != paused.server_id])
    desc = await wait_for_export(get_alternator(coordinator.ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc)


# Test that an export continues after the topology coordinator goes down: the new coordinator finds
# the export and its progress in group0, and completes it.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_export_coordinator_failover(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage)
    table = create_table_with_items(get_alternator(servers[0].ip_addr), tablets=4)
    await enable_pause(manager, servers)
    export_arn = start_export(table, s3_storage.bucket_name)
    await wait_for_paused_node(manager, servers)
    coordinator = await manager.find_server_by_host_id(servers, await get_topology_coordinator(manager))
    logger.info(f'Stopping the topology coordinator {coordinator}')
    await manager.server_stop(coordinator.server_id, convict=True)
    survivors = [s for s in servers if s.server_id != coordinator.server_id]
    await release_pause(manager, survivors)
    desc = await wait_for_export(get_alternator(survivors[0].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc)


# Test that a table can be split while it is exported. A tablet which still has to be exported
# leaves the export to both of its halves, so the export has each item once. The split is decided
# while a tablet export is stopped, and it is finished between the tablet exports, because a
# tablet in transition holds it back.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_export_during_split(manager: ScyllaClusterManager, s3_storage: Storage):
    servers = await start_cluster(manager, s3_storage)
    table = create_table_with_items(get_alternator(servers[0].ip_addr), tablets=2)
    await enable_pause(manager, servers)
    export_arn = start_export(table, s3_storage.bucket_name)
    await wait_for_paused_node(manager, servers)
    cql = manager.get_cql()
    ks = f'alternator_{table.name}'
    await cql.run_async(f'ALTER TABLE "{ks}"."{table.name}" WITH tablets = {{\'min_tablet_count\': 8}}')
    async def tablets(condition):
        rows = await cql.run_async(f"SELECT tablet_count, resize_type FROM system.tablets WHERE keyspace_name = '{ks}' ALLOW FILTERING")
        return condition(rows[0]) or None
    await wait_for(lambda: tablets(lambda row: row.resize_type == 'split'), time.time() + 120, period=0.5, label='split decision')
    await release_pause(manager, servers)
    desc = await wait_for_export(get_alternator(servers[0].ip_addr), export_arn)
    assert desc['ExportStatus'] == 'COMPLETED', desc
    check_exported_items(s3_storage, desc)
    await wait_for(lambda: tablets(lambda row: row.tablet_count >= 8), time.time() + 120, period=0.5, label='split')
