#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Multi-node tests for Alternator.
#
# Please note that most tests for Alternator are single-node tests and can
# be found in the test/alternator directory. Most functional testing of the
# many different syntax features that Alternator provides don't need more
# than a single node to be tested, and should be able to run also on DynamoDB
# - not just on Alternator, which the test/alternator framework allows to do.
# So only the minority of tests that do need a bigger cluster should be here.

import http.client
from contextlib import ExitStack, asynccontextmanager

import pytest
import asyncio
import logging
import os
import time
import boto3
import botocore
from botocore.exceptions import ClientError, ConnectionClosedError, SSLError
import requests
import json
from cassandra.auth import PlainTextAuthProvider
from cassandra.protocol import InvalidRequest
from cassandra.query import SimpleStatement
from cassandra import ConsistencyLevel
import threading
import random
import re

from test.alternator.util import client_headers, get_signed_request
from test.cqlpy.vector_store_mock import VectorStoreMock
from test.cluster.util import get_replication, FeatureConfig
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for
from test.pylib.rest_client import inject_error
from test.pylib.tablets import get_all_tablet_replicas
from test.pylib.tablets import get_tablet_replica

logger = logging.getLogger(__name__)

def system(cmd):
    """Like os.system(), but asserts the command succeeded (exit code 0)."""
    assert os.system(cmd) == 0, f'Command failed: {cmd}'

# Convenience function to open a connection to Alternator usable by the
# AWS SDK.
alternator_config = {
    'alternator_port': 8000,
    'alternator_write_isolation': 'only_rmw_uses_lwt',
    'alternator_ttl_period_in_seconds': '0.5',
}
def get_alternator(ip, user='alternator', passwd='secret_pass'):
    url = f"http://{ip}:{alternator_config['alternator_port']}"
    return boto3.resource('dynamodb', endpoint_url=url,
        region_name='us-east-1',
        aws_access_key_id=user,
        aws_secret_access_key=passwd,
        config=botocore.client.Config(
            retries={"max_attempts": 0},
            read_timeout=300)
    )


@asynccontextmanager
async def held_request_memory(server_ip, count):
    """Opens `count` requests that announce a 16 MiB body and never send it.
    Each one holds about 32 MiB of the request memory of the shard."""
    writers = []
    try:
        for _ in range(count):
            _, writer = await asyncio.wait_for(asyncio.open_connection(server_ip, 8000), timeout=5)
            writers.append(writer)
            writer.write(b'POST / HTTP/1.1\r\nHost: localhost\r\n'
                         b'X-Amz-Target: DynamoDB_20120810.GetItem\r\n'
                         b'Content-Length: 16777216\r\n\r\n')
            await asyncio.wait_for(writer.drain(), timeout=5)
        yield
    finally:
        for writer in writers:
            writer.close()
        await asyncio.wait_for(asyncio.gather(
            *(writer.wait_closed() for writer in writers), return_exceptions=True), timeout=5)


@asynccontextmanager
async def vector_search_table(manager, projection):
    """Yields the server, a client, a table with a 3-dimension vector index, and the vector-store mock."""
    mock = VectorStoreMock()
    mock.start('127.0.0.1')
    with ExitStack() as cleanup:
        cleanup.callback(mock.stop)
        [server] = await manager.servers_add(1, config={**alternator_config,
            'vector_store_primary_uri': f'http://127.0.0.1:{mock.port}'})
        resource = get_alternator(server.ip_addr)
        cleanup.callback(resource.meta.client.close)
        table = resource.create_table(TableName=unique_table_name(), BillingMode='PAY_PER_REQUEST',
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
            VectorIndexes=[{'IndexName': 'vind', 'VectorAttribute': {'AttributeName': 'v'},
                            'Dimensions': 3, 'DistanceFunction': 'COSINE', 'Projection': {'ProjectionType': projection}}])
        cleanup.callback(table.delete)
        yield server, resource.meta.client, table, mock


async def test_alternator_request_timeout_waiting_for_memory(manager: ScyllaClusterManager):
    """A queued memory admission expires and drains its body (#31652)."""
    server = await manager.server_add(config=alternator_config, cmdline=['--smp', '1', '-m', '1G'])
    resource = get_alternator(server.ip_addr)
    table = resource.create_table(TableName=unique_table_name(), BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])
    pending = None
    metric = 'scylla_alternator_requests_blocked_memory'
    timeout_metric = 'scylla_alternator_requests_timed_out_before_execution'
    metrics = await manager.metrics.query(server.ip_addr)
    before = metrics.get(metric) or 0
    timeouts_before = metrics.get(timeout_metric) or 0
    connection = http.client.HTTPConnection(server.ip_addr, 8000, timeout=5)

    def post(req):
        connection.request('POST', '/', body=req.body, headers=req.headers)
        response = connection.getresponse()
        return response.status, response.read().decode()

    try:
        try:
            # With one 1-GiB shard, four unfinished bodies fill the limiter
            # and leave a waiter ahead of the small timed request.
            async with held_request_memory(server.ip_addr, 4):
                async def waiting_for_memory():
                    count = (await manager.metrics.query(server.ip_addr)).get(metric) or 0
                    return True if count > before else None

                await wait_for(waiting_for_memory, deadline=time.time() + 10)
                payload = json.dumps({'TableName': table.name, 'Key': {'p': {'S': 'memory_timeout'}}})
                req = get_signed_request(resource, 'GetItem', payload, {'X-Scylla-Timeout': '100ms'})
                pending = asyncio.create_task(asyncio.to_thread(post, req))
                status, body = await asyncio.wait_for(asyncio.shield(pending), timeout=10)
                assert status == 500
                assert 'timed out before execution' in body
                original_socket = connection.sock
                assert original_socket is not None
                assert (await manager.metrics.query(server.ip_addr)).get(timeout_metric) == timeouts_before + 1
        finally:
            # Wait for the timed request only after the held connections close.
            if pending is not None:
                await asyncio.wait_for(asyncio.gather(pending, return_exceptions=True), timeout=10)
        # The timed request's unread body was drained, so reuse its HTTP
        # connection for a request without a header after releasing memory.
        req = get_signed_request(resource, 'GetItem', payload)
        status, _ = await asyncio.to_thread(post, req)
        assert status == 200
        assert connection.sock is original_socket
    finally:
        connection.close()
        table.delete()
        resource.meta.client.close()


@pytest.mark.parametrize('header', [None, '30s'])
async def test_alternator_client_gone_waiting_for_memory(manager: ScyllaClusterManager, header):
    """A request that waits for request memory stops when its client closes the
    connection, with or without a deadline."""
    server = await manager.server_add(config=alternator_config, cmdline=['--smp', '1', '-m', '1G'])
    resource = get_alternator(server.ip_addr)
    table = resource.create_table(TableName=unique_table_name(), BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])

    async def metric(name):
        return (await manager.metrics.query(server.ip_addr)).get(name) or 0

    async def increased(name, value):
        async def check():
            return True if await metric(name) > value else None
        await wait_for(check, deadline=time.time() + 10)

    blocked = 'scylla_alternator_requests_blocked_memory'
    cancelled = 'scylla_alternator_requests_cancelled_client_gone'
    try:
        blocked_before = await metric(blocked)
        # With one 1-GiB shard, four unfinished bodies fill the limiter.
        async with held_request_memory(server.ip_addr, 4):
            await increased(blocked, blocked_before)
            blocked_before = await metric(blocked)
            cancelled_before = await metric(cancelled)
            payload = json.dumps({'TableName': table.name, 'Key': {'p': {'S': 'client_gone'}}})
            req = get_signed_request(resource, 'GetItem', payload, {'X-Scylla-Timeout': header} if header else None)
            connection = http.client.HTTPConnection(server.ip_addr, 8000, timeout=5)
            try:
                connection.request('POST', '/', body=req.body, headers=req.headers)
                await increased(blocked, blocked_before)
            finally:
                connection.close()
            # The memory is still held, so only the close ends the wait.
            await increased(cancelled, cancelled_before)
            assert await metric(cancelled) == cancelled_before + 1
    finally:
        table.delete()
        resource.meta.client.close()


async def test_alternator_request_timeout_releases_concurrency_slot(manager: ScyllaClusterManager):
    """A request that times out waiting for memory gives back its concurrency slot (#31652)."""
    server = await manager.server_add(config={**alternator_config, 'max_concurrent_requests_per_shard': 8},
        cmdline=['--smp', '1', '-m', '1G'])
    resource = get_alternator(server.ip_addr)
    table = resource.create_table(TableName=unique_table_name(), BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])
    metric = 'scylla_alternator_requests_blocked_memory'
    before = (await manager.metrics.query(server.ip_addr)).get(metric) or 0
    connection = http.client.HTTPConnection(server.ip_addr, 8000, timeout=5)
    payload = json.dumps({'TableName': table.name, 'Key': {'p': {'S': 'memory_timeout'}}})

    def post():
        req = get_signed_request(resource, 'GetItem', payload, {'X-Scylla-Timeout': '100ms'})
        connection.request('POST', '/', body=req.body, headers=req.headers)
        response = connection.getresponse()
        return response.status, response.read().decode()

    try:
        # Three bodies hold the memory, and two waiters without a deadline wait
        # ahead of the timed requests.
        async with held_request_memory(server.ip_addr, 5):
            async def two_waiters():
                count = (await manager.metrics.query(server.ip_addr)).get(metric) or 0
                return True if count >= before + 2 else None

            await wait_for(two_waiters, deadline=time.time() + 10)
            # The held requests use 5 of the 8 slots. More than 3 requests that
            # time out pass only if each one gives back its slot.
            for _ in range(8):
                status, body = await asyncio.to_thread(post)
                assert status == 500
                assert 'timed out before execution' in body
        # After the memory is released, a request is accepted at once.
        response = await asyncio.to_thread(table.get_item, Key={'p': 'after_timeout'})
        assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    finally:
        connection.close()
        table.delete()
        resource.meta.client.close()


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_alternator_recovery_preimage_request_timeout(manager: ScyllaClusterManager):
    """Recovering an accepted Paxos proposal must retain the HTTP deadline (#31652)."""
    server = await manager.server_add(config=alternator_config, cmdline=['--smp', '1'])
    resource = get_alternator(server.ip_addr)
    table = resource.create_table(TableName=unique_table_name(), BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
        StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'OLD_IMAGE'})
    pending = None
    try:
        table.put_item(Item={'p': 'recovery', 'v': 'original'})
        # Persist a proposal without learning it. The next conditional write
        # must finish that proposal before attempting its own update.
        async with inject_error(manager.api, server.ip_addr, 'paxos_error_after_save_proposal'):
            with pytest.raises(ClientError, match='InternalServerError'):
                await asyncio.to_thread(table.put_item, Item={'p': 'recovery', 'v': 'accepted'},
                    ConditionExpression='attribute_exists(p)')

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        try:
            async with inject_error(manager.api, server.ip_addr, 'paxos_accept_proposal_wait') as accept:
                with client_headers(table.meta.client, {'X-Scylla-Timeout': '1s'}):
                    pending = asyncio.create_task(asyncio.to_thread(table.put_item,
                        Item={'p': 'recovery', 'v': 'current'}, ConditionExpression='attribute_exists(p)'))
                    await manager.api.wait_for_injection_enter(server.ip_addr, 'paxos_accept_proposal_wait',
                        deadline=time.time() + 5)
                    # Prepare also reads the base row. Hold reads only after
                    # prepare, while the recovery accept is paused, so the
                    # blocked read belongs to CDC's recovery preimage.
                    async with inject_error(manager.api, server.ip_addr, 'replica_query_wait', {'table': table.name}):
                        await accept.message()
                        with pytest.raises(ClientError, match='InternalServerError.*([Tt]imeout|timed out)'):
                            await asyncio.wait_for(asyncio.shield(pending), timeout=5)
                        await log.wait_for('replica_query_wait: waiting', from_mark=mark, timeout=5)
        finally:
            if pending is not None:
                await asyncio.wait_for(asyncio.gather(pending, return_exceptions=True), timeout=15)
        # Recovery still works without a header, after the blocked read is
        # released, and the timed-out request did not propose its own value.
        result = table.update_item(Key={'p': 'recovery'}, UpdateExpression='SET marker = :v',
            ExpressionAttributeValues={':v': True}, ReturnValues='ALL_OLD')
        assert result['Attributes']['v'] == 'accepted'
    finally:
        table.delete()
        resource.meta.client.close()


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize('isolation', ['only_rmw_uses_lwt', 'always_use_lwt', 'unsafe_rmw'])
@pytest.mark.parametrize('endpoint', ['replica', 'non_replica'])
async def test_alternator_request_timeout_on_non_replica(manager: ScyllaClusterManager, isolation, endpoint):
    """The HTTP deadline must survive remote coordination and LWT shard hops (#31652)."""
    servers = await manager.servers_add(2, config=alternator_config, auto_rack_dc='dc1')
    cql, _ = await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()
    resources = [get_alternator(server.ip_addr) for server in servers]
    try:
        name = unique_table_name()
        ks = 'alternator_' + name
        # With RF=1 and a single tablet, one endpoint is a replica and
        # the other must coordinate the request on a remote replica.
        await cql.run_async(f"CREATE KEYSPACE {ks} WITH replication = "
                           "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                           "AND tablets = {'initial': 1}")
        table = resources[0].create_table(TableName=name,
            BillingMode='PAY_PER_REQUEST',
            Tags=[{'Key': 'system:write_isolation', 'Value': isolation},
                  {'Key': 'system:initial_tablets', 'Value': '1'}],
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])
        try:
            replica_ids = await nodes_with_data(manager, ks, name, servers[0])
            assert len(replica_ids) == 1
            [replica] = [server for server in servers
                         if await manager.get_host_id(server.server_id) in replica_ids]
            replica_log = await manager.server_open_log(replica.server_id)
            server = replica if endpoint == 'replica' else next(s for s in servers if s != replica)
            resource = resources[servers.index(server)]
            endpoint_table = resource.Table(name)
            client = endpoint_table.meta.client

            def operations():
                endpoint_table.get_item(Key={'p': 'timeout'}, ConsistentRead=True)
                endpoint_table.update_item(Key={'p': 'timeout'}, UpdateExpression='SET a = :v',
                    ExpressionAttributeValues={':v': 'value'}, ReturnValues='ALL_OLD')
                client.batch_write_item(RequestItems={name: [
                    {'PutRequest': {'Item': {'p': str(i)}}} for i in range(8)]})

            # A generous header permits work through either endpoint.
            with client_headers(client, {'X-Scylla-Timeout': '1m'}):
                await asyncio.to_thread(operations)
            reads = [
                lambda: endpoint_table.get_item(Key={'p': 'timeout'}, ConsistentRead=True),
                lambda: endpoint_table.query(KeyConditionExpression='p = :p',
                    ExpressionAttributeValues={':p': 'timeout'}, ConsistentRead=True),
                lambda: endpoint_table.scan(ConsistentRead=True),
                lambda: client.batch_get_item(RequestItems={name: {'Keys': [{'p': 'timeout'}], 'ConsistentRead': True}}),
            ]
            operations_with_delays = [(operation, replica, 'replica_query_wait', {'table': name}) for operation in reads]
            writes = [
                lambda: endpoint_table.put_item(Item={'p': 'timeout', 'a': 'value'}, ReturnValues='ALL_OLD'),
                lambda: endpoint_table.update_item(Key={'p': 'timeout'}, UpdateExpression='SET a = :v',
                    ExpressionAttributeValues={':v': 'value'}, ReturnValues='ALL_OLD'),
                lambda: endpoint_table.delete_item(Key={'p': 'timeout'}, ReturnValues='ALL_OLD'),
            ]
            # cas_timeout_after_lock sleeps until the write timeout that cas()
            # got, plus 100 ms. So it shows that cas() got the header deadline,
            # not that a Paxos round stops at it: paxos_accept_proposal_wait does.
            for operation in writes:
                operations_with_delays.append((operation,
                    replica if isolation == 'unsafe_rmw' else server,
                    'replica_query_wait' if isolation == 'unsafe_rmw' else 'cas_timeout_after_lock',
                    {'table': name} if isolation == 'unsafe_rmw' else {}))
            if isolation == 'always_use_lwt' or server != replica:
                # Ordinary writes must be held at a remote replica, while
                # always-LWT batches can be held at the CAS coordinator.
                ordinary_writes = [lambda: client.batch_write_item(RequestItems={name: [
                    {'PutRequest': {'Item': {'p': str(i)}}} for i in range(8)]})]
                if isolation != 'always_use_lwt':
                    ordinary_writes += [
                        lambda: endpoint_table.put_item(Item={'p': 'plain', 'a': 'value'}),
                        lambda: endpoint_table.update_item(Key={'p': 'plain'}, UpdateExpression='SET a = :v',
                            ExpressionAttributeValues={':v': 'value'}),
                        lambda: endpoint_table.delete_item(Key={'p': 'plain'}),
                    ]
                for operation in ordinary_writes:
                    operations_with_delays.append((operation,
                        server if isolation == 'always_use_lwt' else replica,
                        'cas_timeout_after_lock' if isolation == 'always_use_lwt' else 'database_apply',
                        {} if isolation == 'always_use_lwt' else {'ks_name': ks, 'cf_name': name, 'what': 'wait'}))
            if server != replica and isolation != 'unsafe_rmw':
                # Hold an accept RPC at the remote Paxos participant, beyond
                # the coordinator lock covered above. Keep it held until reply.
                operations_with_delays.extend([
                    (lambda: endpoint_table.put_item(Item={'p': 'timeout', 'a': 'value'},
                        ConditionExpression='attribute_exists(p)'), replica, 'paxos_accept_proposal_wait', {}),
                    (lambda: endpoint_table.update_item(Key={'p': 'timeout'}, UpdateExpression='SET a = :v',
                        ExpressionAttributeValues={':v': 'value'}, ReturnValues='ALL_OLD'),
                        replica, 'paxos_accept_proposal_wait', {}),
                ])
            for index, (operation, injection_server, injection, parameters) in enumerate(operations_with_delays):
                mark = await replica_log.mark()
                pending = None
                try:
                    # Delay backend work: a frontend delay cannot verify
                    # that remote reads or CAS received the deadline.
                    async with inject_error(manager.api, injection_server.ip_addr, injection, parameters):
                        with client_headers(client, {'X-Scylla-Timeout': '1s'}):
                            start = time.monotonic()
                            pending = asyncio.create_task(asyncio.to_thread(operation))
                            with pytest.raises(ClientError, match='InternalServerError.*([Tt]imeout|timed out)'):
                                await asyncio.wait_for(asyncio.shield(pending), timeout=5)
                            assert time.monotonic() - start < 5, f'operation {index}, held by {injection}'
                        if injection in ['cas_timeout_after_lock', 'paxos_accept_proposal_wait']:
                            assert await manager.api.get_injection_enter_count(injection_server.ip_addr, injection) > 0
                        else:
                            message = 'replica_query_wait: waiting' if injection == 'replica_query_wait' else 'database_apply: wait'
                            await replica_log.wait_for(message, from_mark=mark, timeout=5)
                finally:
                    if pending is not None:
                        await asyncio.gather(pending, return_exceptions=True)
            # Disabling the injections must leave both endpoints usable,
            # including requests without timeout headers.
            await asyncio.to_thread(operations)
        finally:
            table.delete()
    finally:
        for resource in resources:
            resource.meta.client.close()


@pytest.mark.parametrize('timeout', ['0ms', '100ms', '1m'])
async def test_alternator_search_vectors_request_timeout(manager: ScyllaClusterManager, timeout):
    """SearchVectors must bound the actual ANN HTTP call, not just dispatch (#31652)."""
    async with vector_search_table(manager, 'KEYS_ONLY') as (server, client, table, mock):
        mock.set_next_ann_response(200, json.dumps({'primary_keys': {'p': []}, 'similarity_scores': []}))
        arguments = {'TableName': table.name, 'IndexName': 'vind', 'SearchVector': [1, 0, 0], 'TopK': 1}

        async def ready():
            try:
                return await asyncio.to_thread(client.search_vectors, **arguments)
            except ClientError:
                return None

        await wait_for(ready, time.time() + 30)
        before = len(mock.ann_requests)
        mock.set_ann_response_delay(0.25)
        start = time.monotonic()
        with client_headers(client, {'X-Scylla-Timeout': timeout}):
            if timeout == '1m':
                await asyncio.to_thread(client.search_vectors, **arguments)
            else:
                with pytest.raises(ClientError, match='InternalServerError.*(timed out|aborted)'):
                    await asyncio.to_thread(client.search_vectors, **arguments)
        assert time.monotonic() - start < 5
        assert len(mock.ann_requests) == before + (0 if timeout == '0ms' else 1)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_alternator_search_vectors_base_read_timeout(manager: ScyllaClusterManager):
    """SearchVectors must bound the base-table reads after the ANN call (#31652)."""
    # ProjectionType ALL requires reading the matching items from the base table.
    async with vector_search_table(manager, 'ALL') as (server, client, table, mock):
        table.put_item(Item={'p': 'match', 'a': 'value'})
        mock.set_next_ann_response(200, json.dumps({'primary_keys': {'p': ['match']}, 'similarity_scores': [0.5]}))
        arguments = {'TableName': table.name, 'IndexName': 'vind', 'SearchVector': [1, 0, 0], 'TopK': 1}

        async def ready():
            try:
                return await asyncio.to_thread(client.search_vectors, **arguments)
            except ClientError:
                return None

        await wait_for(ready, time.time() + 30)
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        async with inject_error(manager.api, server.ip_addr, 'replica_query_wait', {'table': table.name}):
            start = time.monotonic()
            with client_headers(client, {'X-Scylla-Timeout': '1s'}):
                with pytest.raises(ClientError, match='InternalServerError.*([Tt]imeout|timed out)'):
                    await asyncio.to_thread(client.search_vectors, **arguments)
            assert time.monotonic() - start < 5
            await log.wait_for('replica_query_wait: waiting', from_mark=mark, timeout=5)
        response = await asyncio.to_thread(client.search_vectors, **arguments)
        assert [result['Item']['p'] for result in response['SearchResults']] == ['match']


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize('operation', ['UpdateItem', 'BatchWriteItem'])
async def test_alternator_timeout_after_observed_shard_bounce(manager: ScyllaClusterManager, operation):
    """Verify the deadline survives an observed executor shard hop (#31652)."""
    [server] = await manager.servers_add(1, config=alternator_config, cmdline=['--smp', '2'])
    resource = get_alternator(server.ip_addr)
    # The BatchWriteItem hop in executor::cas_write() happens only for LWT writes.
    tags = [{'Key': 'system:write_isolation', 'Value': 'always_use_lwt'}] if operation == 'BatchWriteItem' else []
    table = resource.create_table(TableName=unique_table_name(), BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}], Tags=tags)
    try:
        table.put_item(Item={'p': 'timeout', 'n': 0})
        metric = 'scylla_alternator_shard_bounce_for_lwt'
        async with inject_error(manager.api, server.ip_addr, 'cas_timeout_after_lock'):
            # New connections can enter different HTTP shards. Require a metric
            # increase on the timed request instead of assuming smp=2 made it hop.
            for _ in range(32):
                connection = get_alternator(server.ip_addr)
                try:
                    before = (await manager.metrics.query(server.ip_addr)).get(metric) or 0
                    entered_before = await manager.api.get_injection_enter_count(server.ip_addr, 'cas_timeout_after_lock')
                    start = time.monotonic()
                    if operation == 'BatchWriteItem':
                        write = lambda: connection.meta.client.batch_write_item(RequestItems={table.name: [
                            {'PutRequest': {'Item': {'p': 'timeout', 'n': 1}}}]})
                    else:
                        write = lambda: connection.Table(table.name).update_item(
                            Key={'p': 'timeout'}, UpdateExpression='ADD n :one',
                            ExpressionAttributeValues={':one': 1}, ReturnValues='ALL_NEW')
                    with client_headers(connection.meta.client, {'X-Scylla-Timeout': '1s'}):
                        with pytest.raises(ClientError, match='InternalServerError.*([Tt]imeout|timed out)'):
                            await asyncio.to_thread(write)
                    # The injection sleeps past the request deadline, so a deadline
                    # lost on the hop would fall back to the global timeout.
                    assert time.monotonic() - start < 5
                    after = (await manager.metrics.query(server.ip_addr)).get(metric) or 0
                    entered_after = await manager.api.get_injection_enter_count(server.ip_addr, 'cas_timeout_after_lock')
                    # A short deadline can expire before CAS, especially in debug.
                    # Require both the hop and backend delay on this request.
                    if after > before and entered_after > entered_before:
                        break
                finally:
                    connection.meta.client.close()
            else:
                pytest.fail('No timed request crossed executor shards and entered the CAS timeout injection')
        assert table.get_item(Key={'p': 'timeout'}, ConsistentRead=True)['Item']['n'] == 0
    finally:
        table.delete()
        resource.meta.client.close()


# Alternator convenience function for fetching the entire result set of a
# query into an array of items.
def full_query(table, ConsistentRead=True, **kwargs):
    response = table.query(ConsistentRead=ConsistentRead, **kwargs)
    items = response['Items']
    while 'LastEvaluatedKey' in response:
        response = table.query(ExclusiveStartKey=response['LastEvaluatedKey'],
            ConsistentRead=ConsistentRead, **kwargs)
        items.extend(response['Items'])
    return items

# FIXME: boto3 is NOT async. So all tests that use it are not really async.
# We could use the aioboto3 library to write a really asynchronous test, or
# implement an async wrapper to the boto3 functions ourselves (e.g., run them
# in a separate thread) ourselves.


test_table_prefix = 'alternator_Test_'
def unique_table_name():
    current_ms = int(round(time.time() * 1000))
    # If unique_table_name() is called twice in the same millisecond...
    if unique_table_name.last_ms >= current_ms:
        current_ms = unique_table_name.last_ms + 1
    unique_table_name.last_ms = current_ms
    return test_table_prefix + str(current_ms)
unique_table_name.last_ms = 0


async def test_alternator_ttl_scheduling_group(manager: ScyllaClusterManager):
    """A reproducer for issue #18719: The expiration scans and deletions
       initiated by the Alternator TTL feature are supposed to run entirely in
       the "streaming" scheduling group. But because of a bug in inheritance
       of scheduling groups through RPC, some of the work ended up being done
       on the "statement" scheduling group.
       This test verifies that Alternator TTL work is done on the right
       scheduling group.
       This test assumes that the cluster is not concurrently busy with
       running any other workload - so we won't see any work appearing
       in the wrong scheduling group. We can assume this because we don't
       run multiple tests in parallel on the same cluster.
    """
    servers = await manager.servers_add(3, config=alternator_config, auto_rack_dc='dc1')
    alternator = get_alternator(servers[0].ip_addr)
    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[
            {'AttributeName': 'p', 'KeyType': 'HASH' },
        ],
        AttributeDefinitions=[
            {'AttributeName': 'p', 'AttributeType': 'N' },
        ])
    # Enable expiration (TTL) on attribute "expiration"
    table.meta.client.update_time_to_live(TableName=table.name, TimeToLiveSpecification={'AttributeName': 'expiration', 'Enabled': True})

    # Insert N rows, setting them all to expire 3 seconds from now.
    N = 100
    expiration = int(time.time())+3
    with table.batch_writer() as batch:
        for p in range(N):
            batch.put_item(Item={'p': p, 'expiration': expiration})


    # Unfortunately, Alternator has no way of doing the writes above with
    # CL=ALL, only CL=QUORUM. So at this point we're not sure all the writes
    # above have completed. We want to wait until they are over, so that we
    # won't measure any of those writes in the statement scheduling group.
    # Let's do it by checking the metrics of background writes and wait for
    # them to drop to zero.
    ips = [server.ip_addr for server in await manager.running_servers()]
    timeout = time.time() + 60
    while True:
        if time.time() > timeout:
            pytest.fail("timed out waiting for background writes to complete")
        bg_writes = 0
        for ip in ips:
            metrics = await manager.metrics.query(ip)
            bg_writes += metrics.get('scylla_storage_proxy_coordinator_background_writes')
        if bg_writes == 0:
            break # done waiting for the background writes to finish
        await asyncio.sleep(0.1)

    # Get the current amount of work (in CPU ms) done across all nodes and
    # shards in different scheduling groups. We expect this to increase
    # considerably for the streaming group while expiration scanning is
    # proceeding, but not increase at all for the statement group because
    # there are no requests being executed.
    async def get_cpu_metrics():
        ms_streaming = 0
        ms_statement = 0
        for ip in ips:
            metrics = await manager.metrics.query(ip)
            ms_streaming += metrics.get('scylla_scheduler_runtime_ms', {'group': 'streaming'})
            # in enterprise, default execution is in sl:default, not statement
            ms_statement += metrics.get('scylla_scheduler_runtime_ms', {'group': 'sl:default'})
        return (ms_streaming, ms_statement)

    ms_streaming_before, ms_statement_before = await get_cpu_metrics()

    # Wait until all rows expire, and get the CPU metrics again. All items
    # were set to expire in 3 seconds, and the expiration thread is set up
    # in alternator_config to scan the whole table in 0.5 seconds, and the
    # whole table is just 100 rows, so we expect all the data to be gone in
    # 4 seconds. Let's wait 5 seconds just in case. Even if not all the data
    # will have been deleted by then, we do expect some deletions to have
    # happened, and certainly several scans, all taking CPU which we expect
    # to be in the right scheduling group.
    await asyncio.sleep(5)
    ms_streaming_after, ms_statement_after = await get_cpu_metrics()

    # As a sanity check, verify some of the data really expired, so there
    # was some TTL work actually done. We actually expect all of the data
    # to have been expired by now, but in some extremely slow builds and
    # test machines, this may not be the case.
    assert N > table.scan(ConsistentRead=True, Select='COUNT')['Count']

    # Between the calls to get_cpu_metrics() above, several expiration scans
    # took place (we configured scans to happen every 0.5 seconds), and also
    # a lot of deletes when the expiration time was reached. We expect all
    # that work to have happened in the streaming group, not statement group,
    # so "ratio" calculate below should be tiny, even exactly zero. Before
    # issue #18719 was fixed, it was not tiny at all - 0.58.
    # Just in case there are other unknown things happening, let's assert it
    # is <0.1 instead of zero.
    ms_streaming = ms_streaming_after - ms_streaming_before
    ms_statement = ms_statement_after - ms_statement_before
    ratio = ms_statement / ms_streaming
    assert ratio < 0.1

    table.delete()

@pytest.mark.parametrize("with_down_node", [False, True], ids=["all_nodes_up", "one_node_down"])
async def test_alternator_ttl_multinode_expiration(manager: ScyllaClusterManager, with_down_node):
    """When the cluster has multiple nodes, different nodes are responsible
       for checking expiration in different token ranges - each node is
       responsible for its "primary ranges". Let's check that this expiration
       really does happen - for the entire token range - by writing many
       partitions that will span the entire token range, and seeing that they
       all expire. We don't check that nodes don't do more work than they
       should - an inefficient implementation where every node scans the
       entire data set will also pass this test.
       When the test is run a second time with with_down_node=True, we verify
       that TTL expiration works correctly even when one of the nodes is
       brought down. This node's TTL scanner is responsible for scanning part
       of the token range, so when this node is down, part of the data might
       not get expired. At that point - other node(s) should take over
       expiring data in that range - and this test verifies that this indeed
       happens. Reproduces issue #9787 and SCYLLADB-777.
    """
    servers = await manager.servers_add(3, config=alternator_config, auto_rack_dc='dc1')
    alternator = get_alternator(servers[0].ip_addr)

    if with_down_node:
        # Bring down one of nodes. Everything we do below, like creating a
        # table, reading and writing, should continue to work with one node
        # down.
        await manager.server_stop_gracefully(servers[2].server_id)

    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[
            {'AttributeName': 'p', 'KeyType': 'HASH' },
        ],
        AttributeDefinitions=[
            {'AttributeName': 'p', 'AttributeType': 'N' },
        ])
    # Set the "expiration" column to mark item's expiration time
    table.meta.client.update_time_to_live(TableName=table.name, TimeToLiveSpecification={'AttributeName': 'expiration', 'Enabled': True})

    # Insert 50 rows, in different partitions, so the murmur3 hash maps them
    # all over the token space so different nodes would be responsible for
    # expiring them. All items are marked to expire 10 seconds in the past,
    # so should all expire as soon as possible, during this test.
    expiration = int(time.time()) - 10
    with table.batch_writer() as batch:
        for p in range(50):
            batch.put_item({'p': p, 'expiration': expiration})
    # Expect that after a short delay, all items in the table will have
    # expired - so a scan should return no responses. This should happen
    # even though one of the nodes is down and not doing its usual
    # expiration-scanning work.
    timeout = time.time() + 60
    items = -1
    while items != 0 and time.time() < timeout:
        response = table.scan(ConsistentRead=True)
        items = len(response['Items'])
        # In theory (though probably not in practice in this test), a scan()
        # can return zero items but have more pages - so we need to be more
        # diligent and scan all pages to check it's completely empty.
        while items == 0 and 'LastEvaluatedKey' in response:
            response = table.scan(ExclusiveStartKey=response['LastEvaluatedKey'], ConsistentRead=True)
            items += len(response['Items'])
        if items == 0:
            break
        time.sleep(0.1)
    assert items == 0

async def test_localnodes_broadcast_rpc_address(manager: ScyllaClusterManager):
    """Test that if the "broadcast_rpc_address" of a node is set, the
       "/localnodes" request returns not the node's internal IP address,
       but rather the one set in broadcast_rpc_address as passed between
       nodes via gossip. The case where this parameter is not configured is
       tested separately, in test/alternator/test_scylla.py.
       Reproduces issue #18711.
    """
    # Run two Scylla nodes telling both their broadcast_rpc_address is 127.0.0.0
    # (this is silly, but servers_add() doesn't let us use a different config
    # per server). We need to run two nodes to check that the node to which
    # we send the /localnodes request knows not only its own modified
    # address, but also the other node's (which it learnt by gossip).
    # This address isn't used for any communication, but it will be
    # produced by "/localnodes" and this is what we want to check
    # The address "127.0.0.0" is a silly non-existing address which connecting
    # to fails immediately (this is useful in the test shutdown - we don't want
    # it to hang trying to reach this node, as happened in issue #22744).
    config = alternator_config | {
        'broadcast_rpc_address': '127.0.0.0'
    }
    servers = await manager.servers_add(
        2,
        config=config,
        # Normal pools target the intentionally unreachable advertised address;
        # fallback lets the harness run its CQL setup over the control connection.
        driver_connect_opts={"control_connection_fallback": True},
    )
    for server in servers:
        # We expect /localnodes to return ["127.0.0.0", "127.0.0.0"]
        # (since we configured both nodes with the same broadcast_rpc_address).
        # We need the retry loop below because the second node might take a
        # bit of time to bootstrap after coming up, and only then will it
        # appear on /localnodes (see #19694).
        url = f"http://{server.ip_addr}:{config['alternator_port']}/localnodes"
        timeout = time.time() + 60
        while True:
            assert time.time() < timeout
            response = requests.get(url, verify=False)
            j = json.loads(response.content.decode('utf-8'))
            if j == ['127.0.0.0', '127.0.0.0']:
                break # done
            await asyncio.sleep(0.1)

async def test_localnodes_drained_node(manager: ScyllaClusterManager):
    """Test that if in a cluster one node is brought down with "nodetool drain"
       a "/localnodes" request should NOT return that node. This test does
       NOT reproduce issue #19694 - a DRAINED node is not considered is_alive()
       and even before the fix of that issue, "/localnodes" didn't return it.
    """
    # Start a cluster with two nodes and verify that at this point,
    # "/localnodes" on the first node returns both nodes.
    # We the retry loop below because the second node might take a
    # bit of time to bootstrap after coming up, and only then will it
    # appear on /localnodes (see #19694).
    servers = await manager.servers_add(2, config=alternator_config)
    localnodes_request = f"http://{servers[0].ip_addr}:{alternator_config['alternator_port']}/localnodes"
    async def check_localnodes_two():
        response = requests.get(localnodes_request)
        j = json.loads(response.content.decode('utf-8'))
        if set(j) == {servers[0].ip_addr, servers[1].ip_addr}:
            return True
        elif set(j).issubset({servers[0].ip_addr, servers[1].ip_addr}):
            return None # try again
        else:
            return False
    assert await wait_for(check_localnodes_two, time.time() + 60)
    # Now "nodetool" drain on the second node, leaving the second node
    # in DRAINED state.
    await manager.api.client.post("/storage_service/drain", host=servers[1].ip_addr)
    # After that, "/localnodes" should no longer return the second node.
    # It might take a short while until the first node learns what happened
    # to node 1, so we may need to retry for a while
    async def check_localnodes_one():
        response = requests.get(localnodes_request)
        j = json.loads(response.content.decode('utf-8'))
        if set(j) == {servers[0].ip_addr, servers[1].ip_addr}:
            return None # try again
        elif set(j) == {servers[0].ip_addr}:
            return True
        else:
            return False
    assert await wait_for(check_localnodes_one, time.time() + 60)


async def test_localnodes_down_normal_node(manager: ScyllaClusterManager):
    """Test that if in a cluster one node reaches "normal" state and then
       brought down (so is now in "DN" state), a "/localnodes" request
       should NOT return that node. Reproduces issue #21538.
    """
    # Start a cluster with two nodes and verify that at this point,
    # "/localnodes" on the first node returns both nodes.
    # We the retry loop below because the second node might take a
    # bit of time to bootstrap after coming up, and only then will it
    # appear on /localnodes (see #19694).
    servers = await manager.servers_add(2, config=alternator_config)
    localnodes_request = f"http://{servers[0].ip_addr}:{alternator_config['alternator_port']}/localnodes"
    async def check_localnodes_two():
        response = requests.get(localnodes_request)
        j = json.loads(response.content.decode('utf-8'))
        if set(j) == {servers[0].ip_addr, servers[1].ip_addr}:
            return True
        elif set(j).issubset({servers[0].ip_addr, servers[1].ip_addr}):
            return None # try again
        else:
            return False
    assert await wait_for(check_localnodes_two, time.time() + 60)
    # Now stop the second node abruptly with server_stop(). The server will
    # be down, the gossiper on the first node will soon realize it is down,
    # but still consider it in a "normal" state - "DN" (down and normal).
    # We then want to check that "/localnodes" handles this state correctly.
    await manager.server_stop(servers[1].server_id, convict=True)
    # After that, "/localnodes" should no longer return the second node.
    # It might take a short while until the first node learns what happened
    # to the second, so we may need to retry for a while.
    async def check_localnodes_one():
        response = requests.get(localnodes_request)
        j = json.loads(response.content.decode('utf-8'))
        if set(j) == {servers[0].ip_addr, servers[1].ip_addr}:
            return None # try again
        elif set(j) == {servers[0].ip_addr}:
            return True
        else:
            return False
    assert await wait_for(check_localnodes_one, time.time() + 60)


@pytest.mark.tier2
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_localnodes_joining_nodes(manager: ScyllaClusterManager):
    """Test that if a cluster is being enlarged and a node is coming up but
       not yet responsive, a "/localnodes" request should NOT return that node.
       Reproduces issue #19694.
    """
    # Start a cluster with one node, and then bring up a second node,
    # pausing its bootstrap (with an injection) in JOINING state.
    # The "delay_node_bootstrap" injection pauses the topology coordinator
    # (the first node) while the new node is still in "bootstrapping" state,
    # until we send the injection a message. An injection on the joining node
    # itself (such as "delay_bootstrap_120s") is not enough: it only delays
    # that node's own startup, while the coordinator may still complete the
    # bootstrap and make the node NORMAL.
    # We need to start the second node in the background, because server_add()
    # will wait for the bootstrap to complete - which we don't want to do.
    server = await manager.server_add(config=alternator_config)
    await manager.api.enable_injection(server.ip_addr, 'delay_node_bootstrap', one_shot=True)
    task = asyncio.create_task(manager.server_add(config=alternator_config))
    await manager.api.wait_for_injection_enter(server.ip_addr, 'delay_node_bootstrap', deadline=time.time() + 300)
    # Sleep until the first node knows of the second one as a "live node"
    # (we check this with the REST API's /gossiper/endpoint/live.
    async def check_two_live_nodes():
        j = await manager.api.client.get_json("/gossiper/endpoint/live", host=server.ip_addr)
        if len(j) == 1:
            return None # try again
        elif len(j) == 2:
            return True
        else:
            return False
    assert await wait_for(check_two_live_nodes, time.time() + 60)

    # At this point the second node is live, but hasn't finished bootstrapping
    # (we delayed that with the injection). So the "/localnodes" should still
    # return just one node - not both. Reproduces #19694 (two nodes used to
    # be returned)
    localnodes_request = f"http://{server.ip_addr}:{alternator_config['alternator_port']}/localnodes"
    response = requests.get(localnodes_request)
    j = json.loads(response.content.decode('utf-8'))
    assert len(j) == 1
    # Let the second node finish its bootstrap.
    # That both nodes are then visible in /localnodes is checked in
    # other tests, so we don't check it again here.
    await manager.api.message_injection(server.ip_addr, 'delay_node_bootstrap')
    await task

async def test_localnodes_multi_dc_multi_rack(manager: ScyllaClusterManager):
    """A test for /localnodes on a more general setup, with multiple DCs and
       multiple racks - an 8-node setup with two DCs, two racks in each, and
       two nodes in each rack.
       Test both the default of returning the nodes on DC of the server being
       connected - and the "dc" and "rack" options for explicitly choosing a
       specific dc and/or rack.
    """
    # Start 8 nodes on two different dcs (called "dc1" and "dc2") and two
    # different racks ("rack1" and "rack2"), two nodes in each rack.
    config = alternator_config | {
        'endpoint_snitch': 'GossipingPropertyFileSnitch'
    }
    servers = {}
    for dc in ['dc1', 'dc2']:
        for rack in ['rack1', 'rack2']:
            servers[dc,rack] = await manager.servers_add(2, config=config, property_file={
                'dc': dc, 'rack': rack})

    def localnodes_request(server):
        return f"http://{server.ip_addr}:{alternator_config['alternator_port']}/localnodes"

    # Before we test various variations of the /localnodes request, let's wait
    # until all nodes are visible to each other in /localnodes requests. This
    # can take time, while nodes finish bootstrapping and gossip to each other
    # (see #19694). After this one-time wait_for, the following checks will be
    # able to check things immediately - without retries.
    for dc in ['dc1', 'dc2']:
        for rack in ['rack1', 'rack2']:
            for server in servers[dc, rack]:
                async def check_localnodes_eight():
                    for option_dc in ['dc1', 'dc2']:
                        response = requests.get(localnodes_request(server), {'dc': option_dc})
                        if len(json.loads(response.content.decode('utf-8'))) < 4:
                            return None # try again
                    return True
                assert await wait_for(check_localnodes_eight, time.time() + 60)

    # Check that the option-less "/localnodes" returns for each of dc1's nodes
    # the four dc1 servers, and for each of dc2's nodes, the four dc2 servers:
    for dc in ['dc1', 'dc2']:
        dc_servers = servers[dc, 'rack1'] + servers[dc, 'rack2']
        expected_ips = [server.ip_addr for server in dc_servers]
        for server in dc_servers:
            response = requests.get(localnodes_request(server))
            assert sorted(json.loads(response.content.decode('utf-8'))) == sorted(expected_ips)

    # Check that the "dc" option works - it should return the nodes for the
    # specified DC, regardless of which node on which DC the request is sent
    # to (we test all combinations of one of 8 target nodes and 2 option dcs).
    all_servers = sum(servers.values(), [])
    for option_dc in ['dc1', 'dc2']:
        expected_servers = servers[option_dc, 'rack1'] + servers[option_dc, 'rack2']
        expected_ips = [server.ip_addr for server in expected_servers]
        for server in all_servers:
            response = requests.get(localnodes_request(server), {'dc': option_dc})
            assert sorted(json.loads(response.content.decode('utf-8'))) == sorted(expected_ips)

    # Check that the "rack" option works (without "dc") - it returns for each of dc1's
    # nodes the same two servers from the specified rack in dc1, and for each of dc2's
    # nodes, the same two dc2 servers in the specified rack:
    for dc in ['dc1', 'dc2']:
        dc_servers = servers[dc, 'rack1'] + servers[dc, 'rack2']
        for option_rack in ['rack1', 'rack2']:
            expected_ips = [server.ip_addr for server in servers[dc, option_rack]]
            for server in dc_servers:
                response = requests.get(localnodes_request(server), {'rack': option_rack})
                assert sorted(json.loads(response.content.decode('utf-8'))) == sorted(expected_ips)

    # Check that a combination of the "rack" and "dc" option works - it always returns
    # the same two nodes belonging to the given rack and dc, no matter which of the 8
    # servers the request is sent to.
    for option_dc in ['dc1', 'dc2']:
        for option_rack in ['rack1', 'rack2']:
            expected_ips = [server.ip_addr for server in servers[option_dc, option_rack]]
            for server in all_servers:
                response = requests.get(localnodes_request(server), {'dc': option_dc, 'rack': option_rack})
                assert sorted(json.loads(response.content.decode('utf-8'))) == sorted(expected_ips)


# We have in test/alternator/test_cql_rbac.py many functional tests for
# CQL-based Role Based Access Control (RBAC) and all those tests use the
# same one-node cluster with authentication and authorization enabled.
# Here in this file we have the opportunity to create clusters with different
# configurations, so we can check how these configuration settings affect RBAC.
async def test_alternator_enforce_authorization_false(manager: ScyllaClusterManager):
    """A basic test for how Alternator authentication and authorization
       work when alternator_enfore_authorization is *false* (and CQL's
       authenticator/authorizer options are also unset):
       1. Username and signature is not checked - a request with a bad
          username is accepted.
       2. Any user (or even non-existent user) has permissions to do any
          operation.
       3. With alternator_warn_authorization=true such requests are still
          accepted, but CreateTable is counted as an authorization failure
          just like the other operations.
    """
    servers = await manager.servers_add(1, config=alternator_config)
    # Requests from a non-existent user with garbage password work,
    # and can perform privildged operations like CreateTable, etc.
    alternator = get_alternator(servers[0].ip_addr, 'nonexistent_user', 'garbage')
    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[ {'AttributeName': 'p', 'KeyType': 'HASH' } ],
        AttributeDefinitions=[ {'AttributeName': 'p', 'AttributeType': 'N' } ])
    table.put_item(Item={'p': 42})
    table.get_item(Key={'p': 42})
    table.delete()

    await manager.get_cql().run_async("UPDATE system.config SET value = 'true' WHERE name = 'alternator_warn_authorization'")
    async def authorization_failures():
        metrics = await manager.metrics.query(servers[0].ip_addr)
        return metrics.get('scylla_alternator_authorization_failures') or 0
    before = await authorization_failures()
    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[ {'AttributeName': 'p', 'KeyType': 'HASH' } ],
        AttributeDefinitions=[ {'AttributeName': 'p', 'AttributeType': 'N' } ])
    after_create_table = await authorization_failures()
    table.get_item(Key={'p': 42})
    after_get_item = await authorization_failures()
    table.delete()
    assert after_create_table - before == 1
    assert after_get_item - after_create_table == 1

async def test_alternator_enforce_authorization_false2(manager: ScyllaClusterManager):
    """A variant of the above test for alternator_enforce_authorization=false
       Here we check what happens when CQL's authenticator/authorizer are
       enabled (in the previous test they were disabled).
       This combination of configuration options isn't very useful (setting
       authenticator/authorizer is only needed for RBAC, so why set it when
       RBAC is not supposed to be enabled?), but it also shouldn't break
       alternator_enfore_authorization=false - requests should be allowed
       regardless of how they are signed.
       Reproduces issue #20619.
    """
    config = alternator_config | {
        'alternator_enforce_authorization': False,
        'authenticator': 'PasswordAuthenticator',
        'authorizer': 'CassandraAuthorizer'
    }
    servers = await manager.servers_add(1, config=config,
        driver_connect_opts={'auth_provider': PlainTextAuthProvider(username='cassandra', password='cassandra')})
    # Requests from a non-existent user with garbage password work,
    # and can perform privildged operations like CreateTable, etc.
    # It is important to exercise CreateTable as well, because it has
    # special auto-grant code that we want to check as well.
    alternator = get_alternator(servers[0].ip_addr, 'nonexistent_user', 'garbage')
    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[ {'AttributeName': 'p', 'KeyType': 'HASH' } ],
        AttributeDefinitions=[ {'AttributeName': 'p', 'AttributeType': 'N' } ])
    table.put_item(Item={'p': 42})
    table.get_item(Key={'p': 42})
    table.delete()

async def get_secret_key(cql, user):
    """The secret key used for a user in Alternator is its role's salted_hash.
       This function retrieves it from the system table.
    """
    # The role may not be fully populated yet after server startup,
    # so retry with a generous deadline.
    async def secret_key_is_available():
        # Newer Scylla places the "roles" table in the "system" keyspace, but
        # older versions used "system_auth_v2" or "system_auth"
        for ks in ['system', 'system_auth_v2', 'system_auth']:
            try:
                rows = await cql.run_async(f"SELECT salted_hash FROM {ks}.roles WHERE role = '{user}'")
            except InvalidRequest:
                continue
            if rows and rows[0].salted_hash is not None:
                return rows[0].salted_hash
        return None

    return await wait_for(
        secret_key_is_available,
        deadline=time.time() + 60,
        label=f"secret key for role {user}")

async def test_alternator_enforce_authorization_true(manager: ScyllaClusterManager):
    """A basic test for how Alternator authentication and authorization
       work when authentication and authorization is enabled in CQL, and
       additionally alternator_enfore_authorization is *true*:
       1. The username and signature is verified (a request with a bad
          username or password is rejected)
       2. A new user works, and can do things that don't need permissions
          (such as ListTables) but can't perform operations that do need
          permissions (e.g., CreateTable).
    """
    config = alternator_config | {
        'alternator_enforce_authorization': True,
        'authenticator': 'PasswordAuthenticator',
        'authorizer': 'CassandraAuthorizer'
    }
    servers = await manager.servers_add(1, config=config,
        driver_connect_opts={'auth_provider': PlainTextAuthProvider(username='cassandra', password='cassandra')})
    cql = manager.get_cql()
    # Any requests from a non-existent user with garbage password is
    # rejected - even requests that don't need special permissions
    alternator = get_alternator(servers[0].ip_addr, 'nonexistent_user', 'garbage')
    with pytest.raises(ClientError, match='UnrecognizedClientException'):
        alternator.meta.client.list_tables()
    # We know that Scylla is set up with a "cassandra" user. If we retrieve
    # its correct secret key, the ListTables will work.
    alternator = get_alternator(servers[0].ip_addr, 'cassandra', await get_secret_key(cql, 'cassandra'))
    alternator.meta.client.list_tables()
    # Privileged operations also work for the superuser account "cassandra":
    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[ {'AttributeName': 'p', 'KeyType': 'HASH' } ],
        AttributeDefinitions=[ {'AttributeName': 'p', 'AttributeType': 'N' } ])
    table.put_item(Item={'p': 42})
    table.get_item(Key={'p': 42})
    table.delete()
    # Create a new role "user2" and make a new connection "alternator2" with it:
    cql.execute("CREATE ROLE user2 WITH PASSWORD = 'user2' AND LOGIN=TRUE")
    alternator2 = get_alternator(servers[0].ip_addr, 'user2', await get_secret_key(cql, 'user2'))
    # In the new role, ListTables works, but other privileged operations
    # don't.
    alternator2.meta.client.list_tables()
    with pytest.raises(ClientError, match='AccessDeniedException'):
        alternator2.create_table(TableName=unique_table_name(),
            BillingMode='PAY_PER_REQUEST',
            KeySchema=[ {'AttributeName': 'p', 'KeyType': 'HASH' } ],
            AttributeDefinitions=[ {'AttributeName': 'p', 'AttributeType': 'N' } ])
    # We could further test how GRANT works, but this would be unnecessary
    # repeating of the tests in test/alternator/test_cql_rbac.py.

async def test_index_in_rf_rack_valid_keyspace_does_not_require_rf_rack_flag(manager: ScyllaClusterManager):
    """
    Verify that creating a table with GSI or LSI and adding GSI to an existing table works
    when the keyspace is RF-rack-valid, even if rf_rack_valid_keyspaces=False.
    """
    config = alternator_config | {"rf_rack_valid_keyspaces": False}
    # Single node in single rack, RF=1, therefore RF-rack-valid
    servers = await manager.servers_add(1, config=config, property_file={'dc': 'dc1', 'rack': 'rack1'})
    alternator = get_alternator(servers[0].ip_addr)

    table_name_gsi = unique_table_name()
    table_name_lsi = unique_table_name()
    table_name_add_gsi = unique_table_name()

    # Create table with GSI
    alternator.create_table(
        TableName=table_name_gsi,
        BillingMode='PAY_PER_REQUEST',
        Tags=[{'Key': 'system:initial_tablets', 'Value': '1'}],
        KeySchema=[
            {'AttributeName': 'p', 'KeyType': 'HASH'},
            {'AttributeName': 'c', 'KeyType': 'RANGE'}
        ],
        AttributeDefinitions=[
            {'AttributeName': 'p', 'AttributeType': 'S'},
            {'AttributeName': 'c', 'AttributeType': 'S'}
        ],
        GlobalSecondaryIndexes=[
            {
                'IndexName': 'gsi1',
                'KeySchema': [
                    {'AttributeName': 'c', 'KeyType': 'HASH'},
                    {'AttributeName': 'p', 'KeyType': 'RANGE'},
                ],
                'Projection': {'ProjectionType': 'ALL'}
            }
        ]
    )

    # Create table with LSI
    alternator.create_table(
        TableName=table_name_lsi,
        BillingMode='PAY_PER_REQUEST',
        Tags=[{'Key': 'system:initial_tablets', 'Value': '1'}],
        KeySchema=[
            {'AttributeName': 'p', 'KeyType': 'HASH'},
            {'AttributeName': 'c', 'KeyType': 'RANGE'}
        ],
        AttributeDefinitions=[
            {'AttributeName': 'p', 'AttributeType': 'S'},
            {'AttributeName': 'c', 'AttributeType': 'S'}
        ],
        LocalSecondaryIndexes=[
            {
                'IndexName': 'lsi1',
                'KeySchema': [
                    {'AttributeName': 'p', 'KeyType': 'HASH'},
                    {'AttributeName': 'c', 'KeyType': 'RANGE'},
                ],
                'Projection': {'ProjectionType': 'ALL'}
            }
        ]
    )

    # Create table without indexes, then add GSI
    alternator.create_table(
        TableName=table_name_add_gsi,
        BillingMode='PAY_PER_REQUEST',
        Tags=[{'Key': 'system:initial_tablets', 'Value': '1'}],
        KeySchema=[
            {'AttributeName': 'p', 'KeyType': 'HASH'},
            {'AttributeName': 'c', 'KeyType': 'RANGE'}
        ],
        AttributeDefinitions=[
            {'AttributeName': 'p', 'AttributeType': 'S'},
            {'AttributeName': 'c', 'AttributeType': 'S'}
        ]
    )
    alternator.meta.client.update_table(
        TableName=table_name_add_gsi,
        AttributeDefinitions=[
            {'AttributeName': 'c', 'AttributeType': 'S'},
            {'AttributeName': 'p', 'AttributeType': 'S'},
        ],
        GlobalSecondaryIndexUpdates=[
            {
                'Create': {
                    'IndexName': 'gsi1',
                    'KeySchema': [
                        {'AttributeName': 'c', 'KeyType': 'HASH'},
                        {'AttributeName': 'p', 'KeyType': 'RANGE'},
                    ],
                    'Projection': {'ProjectionType': 'ALL'}
                }
            }
        ]
    )

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_index_requires_rf_rack_valid_keyspace(manager: ScyllaClusterManager):
    """
    Verify that creating a table with GSI or LSI and adding GSI to an existing table fails if
    the keyspace is not RF-rack-valid.
    The test is only relevant without the rack list feature. Otherwise, the
    keyspace will always be RF-rack-valid and it won't be possible to get the
    error.
    """
    config = alternator_config | {"rf_rack_valid_keyspaces": False, 'error_injections_at_startup': [{'name': 'suppress_features', 'value': 'RACK_LIST_RF'}]}
    # 4 nodes in 4 racks, default RF=3, therefore not RF-rack-valid
    servers = await manager.servers_add(4, config=config, property_file=[
        {'dc': 'dc1', 'rack': 'rack1'},
        {'dc': 'dc1', 'rack': 'rack2'},
        {'dc': 'dc1', 'rack': 'rack3'},
        {'dc': 'dc1', 'rack': 'rack4'},
    ])
    alternator = get_alternator(servers[0].ip_addr)

    expected_err_create = "GlobalSecondaryIndexes and LocalSecondaryIndexes on a table " \
        "using tablets require the number of racks in the cluster to be either 1 or 3"
    expected_err_update_add_gsi = "GlobalSecondaryIndexes on a table " \
        "using tablets require the number of racks in the cluster to be either 1 or 3"

    def create_table_with_index(alternator, table_name, index_type, initial_tablets):
        create_table_args = dict(
            TableName=table_name,
            BillingMode='PAY_PER_REQUEST',
            Tags=[{'Key': 'system:initial_tablets', 'Value': initial_tablets}],
            KeySchema=[
                {'AttributeName': 'p', 'KeyType': 'HASH'},
                {'AttributeName': 'c', 'KeyType': 'RANGE'}
            ],
            AttributeDefinitions=[
                {'AttributeName': 'p', 'AttributeType': 'S'},
                {'AttributeName': 'c', 'AttributeType': 'S'}
            ],
        )
        if index_type == "GSI":
            create_table_args["GlobalSecondaryIndexes"] = [
                {
                    'IndexName': 'gsi1',
                    'KeySchema': [
                        {'AttributeName': 'c', 'KeyType': 'HASH'},
                        {'AttributeName': 'p', 'KeyType': 'RANGE'},
                    ],
                    'Projection': {'ProjectionType': 'ALL'}
                }
            ]
        elif index_type == "LSI":
            create_table_args["LocalSecondaryIndexes"] = [
                {
                    'IndexName': 'lsi1',
                    'KeySchema': [
                        {'AttributeName': 'p', 'KeyType': 'HASH'},
                        {'AttributeName': 'c', 'KeyType': 'RANGE'},
                    ],
                    'Projection': {'ProjectionType': 'ALL'}
                }
            ]
        alternator.create_table(**create_table_args)

    # Create a table with tablets and GSI or LSI - should fail because the keyspace is not RF-rack-valid
    for index_type in ["GSI", "LSI"]:
        with pytest.raises(ClientError, match=expected_err_create):
            create_table_with_index(alternator, unique_table_name(), index_type, initial_tablets='1')

    # Now create the table without tablets - should succeed
    for index_type in ["GSI", "LSI"]:
        create_table_with_index(alternator, unique_table_name(), index_type, initial_tablets='none')

    # Create a table with tablets and no indexes, then add a GSI - the update should fail
    table_name = unique_table_name()
    # The server waits 10s for schema agreement after creating a table,
    # which may not be enough after a sequence of rapid schema changes
    # on a multi-node cluster (see SCYLLADB-1135). Retry if needed.
    for attempt in range(2):
        try:
            create_table_with_index(alternator, table_name, index_type=None, initial_tablets='1')
            break
        except ClientError as e:
            if 'schema agreement' not in str(e) or attempt == 1:
                raise
    with pytest.raises(ClientError, match=expected_err_update_add_gsi):
        alternator.meta.client.update_table(
            TableName=table_name,
            AttributeDefinitions=[
                {'AttributeName': 'c', 'AttributeType': 'S'},
                {'AttributeName': 'p', 'AttributeType': 'S'},
            ],
            GlobalSecondaryIndexUpdates=[
                {
                    'Create': {
                        'IndexName': 'gsi1',
                        'KeySchema': [
                            {'AttributeName': 'c', 'KeyType': 'HASH'},
                            {'AttributeName': 'p', 'KeyType': 'RANGE'},
                        ],
                        'Projection': {'ProjectionType': 'ALL'}
                    }
                }
            ]
        )

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_rf_rack_flag_enforces_rf_rack_validity(manager: ScyllaClusterManager):
    """
    Verify that the flag `rf_rack_valid_keyspaces` enforces RF-rack-validity.
    Create a cluster with 4 racks, and try to create a table. By default the
    table will have RF=3, so the creation should fail with appropriate error.
    The test is only relevant without the rack list feature. Otherwise, the
    keyspace will always be RF-rack-valid and it won't be possible to get the
    error.
    """
    config = alternator_config | {"rf_rack_valid_keyspaces": True, 'error_injections_at_startup': [{'name': 'suppress_features', 'value': 'RACK_LIST_RF'}]}

    # Add 4 nodes in 4 racks
    servers_rack1 = await manager.servers_add(4, config=config, property_file=[
        {'dc': 'dc1', 'rack': 'rack1'},
        {'dc': 'dc1', 'rack': 'rack2'},
        {'dc': 'dc1', 'rack': 'rack3'},
        {'dc': 'dc1', 'rack': 'rack4'},
    ])

    alternator = get_alternator(servers_rack1[0].ip_addr)

    expected_err = "the configuration option 'rf_rack_valid_keyspaces' is enabled, " \
                "which enforces that tables using tablets can only be created in clusters " \
                "that have either 1 or 3 racks"

    # Try to create a table - the default is RF=3, so this should fail due to RF!=#racks
    with pytest.raises(ClientError, match=expected_err):
        alternator.create_table(
            TableName=unique_table_name(),
            BillingMode='PAY_PER_REQUEST',
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}]
        )

# Unfortunately by default a Python thread print the exception that kills
# it (e.g., pytest assert failures) but it doesn't propagate the exception
# to the join() - so the overall test doesn't fail. The following ThreadWrapper
# causes join() to rethrow the exception, so the test will fail.
class ThreadWrapper(threading.Thread):
    def run(self):
        try:
            self.ret = self._target(*self._args, **self._kwargs)
        except BaseException as e:
            self.exception = e
    def join(self, timeout=None):
        super().join(timeout)
        if hasattr(self, 'exception'):
            raise self.exception
        return self.ret

# The following tests reproduce issue #13152, where if two schema changes
# are attempted concurrently, one of them may fail with:
#   "Internal server error: service::group0_concurrent_modification
#    (Failed to apply group 0 change due to concurrent modification)."
# We had this problem in six different operations - CreateTable, DeleteTable,
# UpdateTable, TagResource, UntagResource and UpdateTimeToLive - so we have
# several tests (the last three can be tested with almost identical code,
# so they share one parameterized test).
# Each of these tests checks concurrent invocation of just one operation
# (e.g., CreateTable), to allow us to reproduce the missing code in that
# specific operation. We assume that the correct code will use the same
# lock for all operations, so we don't need to test collision of diffent
# operations (e.g., CreateTable and DeleteTable) after we already test that
# CreateTable and DeleteTable each does the locking and retry correctly.
#
# This issue can only be reproduced on a cluster of multiple nodes when
# the operations are sent to different nodes - because a single node
# serializes its own schema modifications. This is why these tests must
# be here, in test/cluster, and not in the single-node test/alternator.

async def test_concurrent_createtable(manager: ScyllaClusterManager):
    """A reproducer for issue #13152 for the CreateTable operation:
       concurrent CreateTable operations shouldn't fail "due to concurrent
       "modification".
    """
    servers = await manager.servers_add(3, config=alternator_config, auto_rack_dc='dc1')
    # In boto3, "resources", the object returned by get_alternator(), are
    # not thread-safe. However, we will create 3 threads each will write to
    # a different alternators[i], so we're fine.
    alternators = [get_alternator(server.ip_addr) for server in servers]

    # Run the CreateTable operation, once, in each thread. There is no point
    # in running multiple CreateTable operations, since only the very first
    # CreateTable operation (before the table exists) will be slow and have
    # an appreciatable chance of colliding with another concurrent operation.
    # We'll use a barrier to increase the chance that the 3 threads start
    # together and collide - on my test machine, before #15132 was fixed one
    # attempt here fails around 80% of the time, which is good enough to
    # reproduce the bug and test its fix. Nevertheless, we'll run (below)
    # the whole check a "ntries" times in a loop, to bring number of test
    # false-negatives even closer to zero.
    table_name = unique_table_name()
    barrier = threading.Barrier(len(servers), timeout=120)
    def run_op(dynamodb):
        barrier.wait()
        try:
            dynamodb.create_table(TableName=table_name,
                BillingMode='PAY_PER_REQUEST',
                KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH' }],
                AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N' }])
        # Expect either a success or a ResourceInUseException.
        # Anything else (e.g., InternalServerError) is a bug
        except ClientError as e:
            assert 'ResourceInUseException' in str(e)
    ntries = 5
    for i in range(ntries):
        threads = [ThreadWrapper(target=run_op, args=[dynamodb]) for dynamodb in alternators]
        for t in threads:
            t.start()
        try:
            for t in threads:
                t.join()
            # If we're here, all the threads were successful, and the
            # test passed. Actually it needs to pass ntries times before
            # we really declare it successful.
        finally:
            barrier.reset()
            # In theory (and in DynamoDB), delete_table() isn't possible
            # until create_table() completed its asynchronous work, so
            # we may need to try delete_table() multiple times.
            timeout = time.time() + 120
            while time.time() < timeout:
                try:
                    alternators[0].meta.client.delete_table(TableName=table_name)
                    break
                except ClientError as ce:
                    if ce.response['Error']['Code'] == 'ResourceInUseException':
                        time.sleep(1)
                        continue
                    elif ce.response['Error']['Code'] == 'ResourceNotFoundException':
                        # The table was never created, probably we had an
                        # exception from the table-creation threads, let's
                        # not add more error messages here.
                        break
                    raise

async def test_concurrent_deletetable(manager: ScyllaClusterManager):
    """A reproducer for issue #13152 for the DeleteTable operation:
       concurrent DeleteTable operations shouldn't fail "due to concurrent
       "modification".
    """
    servers = await manager.servers_add(3, config=alternator_config, auto_rack_dc='dc1')
    alternators = [get_alternator(server.ip_addr) for server in servers]
    table_name = unique_table_name()
    barrier = threading.Barrier(len(servers), timeout=120)
    def run_op(dynamodb):
        barrier.wait()
        try:
            dynamodb.meta.client.delete_table(TableName=table_name)
        # Expect either a success or a ResourceNotFoundException
        # (indicating another thread deleted the table).
        # Anything else (e.g., InternalServerError) is a bug
        except ClientError as e:
            assert 'ResourceNotFoundException' in str(e)
    ntries = 5
    try:
        for i in range(ntries):
            alternators[0].create_table(TableName=table_name,
                BillingMode='PAY_PER_REQUEST',
                KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH' }],
                AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N' }])
            alternators[0].meta.client.get_waiter('table_exists').wait(TableName=table_name)
            threads = [ThreadWrapper(target=run_op, args=[dynamodb]) for dynamodb in alternators]
            for t in threads:
                t.start()
            try:
                for t in threads:
                    t.join()
            finally:
                barrier.reset()
                try:
                    alternators[0].meta.client.delete_table(TableName=table_name)
                except ClientError as e:
                    # If we got ResourceNotFoundException, the table was
                    # already deleted by the threads, that's expected.
                    if not 'ResourceNotFoundException' in str(e):
                        raise
    finally:
        # Delete the table, if an exception above caused us not to do it.
        try:
            alternators[0].meta.client.delete_table(TableName=table_name)
        except ClientError as e:
            if not 'ResourceNotFoundException' in str(e):
                raise

async def test_concurrent_updatetable(manager: ScyllaClusterManager):
    """A reproducer for issue #13152 for the UpdateTable operation:
       concurrent UpdateTable operations shouldn't fail "due to concurrent
       "modification".
    """
    servers = await manager.servers_add(3, config=alternator_config, auto_rack_dc='dc1')
    alternators = [get_alternator(server.ip_addr) for server in servers]
    table_name = unique_table_name()
    barrier = threading.Barrier(len(servers), timeout=120)
    def run_op(dynamodb):
        barrier.wait()
        try:
            # Pick a slow use case of UpdateTable (adding a GSI) to increase
            # the likelihood of a collision.
            dynamodb.meta.client.update_table(TableName=table_name,
                AttributeDefinitions=[{ 'AttributeName': 'x', 'AttributeType': 'S' }],
                GlobalSecondaryIndexUpdates=[ {  'Create':
                    {  'IndexName': 'hello',
                        'KeySchema': [{ 'AttributeName': 'x', 'KeyType': 'HASH' }],
                        'Projection': { 'ProjectionType': 'ALL' }
                    }}])
        # Expect either a success or an error indicating another thread
        # already added this GSI.
        # Anything else (e.g., InternalServerError) is a bug
        except ClientError as e:
            assert 'GSI hello already exists' in str(e)
    ntries = 5
    try:
        for i in range(ntries):
            alternators[0].create_table(TableName=table_name,
                BillingMode='PAY_PER_REQUEST',
                KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH' }],
                AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N' }])
            alternators[0].meta.client.get_waiter('table_exists').wait(TableName=table_name)
            threads = [ThreadWrapper(target=run_op, args=[dynamodb]) for dynamodb in alternators]
            for t in threads:
                t.start()
            try:
                for t in threads:
                    t.join()
            finally:
                barrier.reset()
                alternators[0].meta.client.delete_table(TableName=table_name)
    finally:
        # Delete the table, if an exception above caused us not to do it.
        try:
            alternators[0].meta.client.delete_table(TableName=table_name)
        except ClientError as e:
            if not 'ResourceNotFoundException' in str(e):
                raise

@pytest.mark.parametrize('op', ['TagResource', 'UntagResource', 'UpdateTimeToLive'])
async def test_concurrent_modify_tags(manager: ScyllaClusterManager, op):
    """A reproducer for issue #13152 for the TagResource, UntagResource
       and UpdateTimeToLive operation (each one in a separate parametrization
       of the test). Concurrent operations shouldn't fail "due to concurrent
       "modification".
       The name of this test is named after db::modify_tags(), which all
       three of these operations use to implement the change to the table.
    """
    servers = await manager.servers_add(3, config=alternator_config, auto_rack_dc='dc1')
    alternators = [get_alternator(server.ip_addr) for server in servers]
    table_name = unique_table_name()
    barrier = threading.Barrier(len(servers), timeout=120)
    def run_op(dynamodb):
        barrier.wait()
        if op == 'TagResource':
            arn = dynamodb.meta.client.describe_table(TableName=table_name)['Table']['TableArn']
            dynamodb.meta.client.tag_resource(ResourceArn=arn, Tags=[{'Key': 'animal', 'Value': 'dog'}])
        elif op == 'UntagResource':
            arn = dynamodb.meta.client.describe_table(TableName=table_name)['Table']['TableArn']
            dynamodb.meta.client.untag_resource(ResourceArn=arn, TagKeys=['animal'])
        elif op == 'UpdateTimeToLive':
            # For the UpdateTimeToLive operation to actually attempt a write
            # (and possibly notice a collision), we need to set Enabled to
            # the opposite of what it is right now. Let's just pick a random
            # boolean - 50% of the time it will do the right thing and
            # we may see the collision.
            try:
                dynamodb.meta.client.update_time_to_live(TableName=table_name,
                    TimeToLiveSpecification={'AttributeName': 'xxx', 'Enabled': bool(random.getrandbits(1))})
            except ClientError as e:
                if not 'TTL is already' in str(e):
                    raise
        else:
            pytest.fail(f'oops, bad op {op}')
    alternators[0].create_table(TableName=table_name,
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH' }],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N' }])
    alternators[0].meta.client.get_waiter('table_exists').wait(TableName=table_name)
    ntries = 5
    try:
        for i in range(ntries):
            threads = [ThreadWrapper(target=run_op, args=[dynamodb]) for dynamodb in alternators]
            for t in threads:
                t.start()
            try:
                for t in threads:
                    t.join()
            finally:
                barrier.reset()
    finally:
        alternators[0].meta.client.delete_table(TableName=table_name)

@pytest.mark.skip_mode(mode='release', reason='dev mode is enough for this test')
@pytest.mark.skip_mode(mode='debug', reason='dev mode is enough for this test')
async def test_ddl_waiting_for_group0_does_not_hold_shutdown(manager: ScyllaClusterManager):
    """A CreateTable that waits for group0 must not hold up a graceful
       shutdown. The test removes the group0 quorum, so CreateTable waits in
       group0, and then stops the node. The stop must end long before the
       group0 timeout, and CreateTable must fail.
    """
    config = alternator_config | {'group0_raft_op_timeout_in_ms': 600_000}
    servers = await manager.servers_add(3, config=config, auto_rack_dc='dc1')
    alternator = get_alternator(servers[0].ip_addr)

    async def create_table_count():
        metrics = await manager.metrics.query(servers[0].ip_addr)
        return metrics.get('scylla_alternator_operation', {'op': 'CreateTable'}) or 0

    async def create_table_started():
        return await create_table_count() > before or None

    # Stop the other two nodes, so that group0 has no quorum.
    await asyncio.gather(*(manager.server_stop_gracefully(s.server_id) for s in servers[1:]))

    # Start a CreateTable, and wait until the node counts it.
    before = await create_table_count()
    create = asyncio.create_task(asyncio.to_thread(alternator.meta.client.create_table,
        TableName=unique_table_name(), BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N'}]))
    await wait_for(create_table_started, time.time() + 60)

    # Without a quorum, the request waits in group0 for the group0 timeout.
    await asyncio.sleep(1)
    assert not create.done()

    # The stop must not wait for the group0 timeout.
    await manager.server_stop_gracefully(servers[0].server_id, timeout=120)
    try:
        await create
        pytest.fail("CreateTable succeeded without a group0 quorum")
    except ClientError as e:
        assert e.response['Error']['Code'] == 'InternalServerError'
    except (botocore.exceptions.ConnectionError, botocore.exceptions.HTTPClientError):
        pass  # The server can close the connection before it sends the reply.

async def nodes_with_data(manager, ks, cf, host):
    """Retrieves a set of node uuids which contain *any* data for the given
       table. If the table uses tablets, we use the system.tablets (via
       the convenience function get_all_tablet_replicas()). But if the table
       uses vnodes, we use a REST API request /storage_service/tokens_endpoint
       which returns the primary node for each token (with vnodes, if a node
       has any data at all, it is also primary for some of the data).
       The information is retrieved using requests to the given "host",
       which can be any live node.
    """
    r = await get_all_tablet_replicas(manager, host, ks, cf)
    if r:
        # If table uses tablets it will have a non-empty list of tablets (r)
        # and we return it here.
        return { item[0] for entry in r for item in entry.replicas }
    else:
        # Otherwise, the table uses vnodes. Use the REST API that only
        # makes sense with vnodes. Convert the host IP addresses that this
        # API returns to uuids like we have in the system tables
        j = await manager.api.client.get_json('/storage_service/tokens_endpoint', host=host.ip_addr)
        return { await manager.api.get_host_id(entry['value']) for entry in j }

@pytest.mark.parametrize("tablets", [True, False])
async def test_zero_token_node_load_balancer(manager, tablets):
    """Test that a zero-token node (a.k.a. coordinator-only or proxy node),
       can be used as an Alternator server-side load balancer as proposed in
       issue #6527. We set up a cluster with four ordinary nodes (one DC and
       one rack), and a fifth node which doesn't have any data (a zero-token
       node), and make different Alternator requests (CreateTable, PutItem,
       GetItem) to this data-less fifth node, and they should work. Finally
       we verify that the fifth node really does not have any data (and
       wasn't just created as a normal data-holding node).
       Because the implementation of zero-token nodes is very different
       for the tablets and vnodes cases, this test has two parametrized
       versions - tablets=True and tablets=False.
    """
    if tablets:
        tags = [{'Key': 'system:initial_tablets', 'Value': '0'}]
    else:
        tags = [{'Key': 'system:initial_tablets', 'Value': 'none'}]
    # Start a cluster with 4 nodes. Alternator uses RF=3, so with 4 nodes
    # the assignment of data (tablets or vnodes) to nodes isn't trivial,
    # which will allow us to check that non-trivial request forwarding works.
    servers = await manager.servers_add(4, config=alternator_config, auto_rack_dc="dc1")
    # Add a fifth node, with zero tokens (no data), by setting join_ring=false:
    zero_token_server = await manager.server_add(config=alternator_config | {'join_ring': False},
                                                 property_file={'dc': 'dc1', 'rack': 'rack-zero-token'})

    # Get an Alternator connection to the zero-token node:
    alternator = get_alternator(zero_token_server.ip_addr)

    # Create a new table, write 10 different items to it and then read them
    # back - doing all of this through the zero-token node:
    table = alternator.create_table(TableName=unique_table_name(),
        Tags=tags,
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[
            {'AttributeName': 'p', 'KeyType': 'HASH' },
        ],
        AttributeDefinitions=[
            {'AttributeName': 'p', 'AttributeType': 'N' },
        ])
    items = [{'p': i, 'x': f'hello {i}'} for i in range(10)]
    for item in items:
        table.put_item(Item=item)
    for item in items:
        assert item == table.get_item(Key={'p': item['p']}, ConsistentRead=True)['Item']
    # Verify that the zero-token node is really "zero-token", i.e., does not
    # have any data for our table. The nodes_with_data() function returns
    # the list of node uuids which contain *any* data for the given table -
    # we want this to be just the first four nodes in "servers", not the
    # fifth node zero_token_server.
    ks = f"alternator_{table.name}"
    repl = get_replication(manager.get_cql(), ks)
    if type(repl["dc1"]) is list:
        expected = { await manager.get_host_id(s.server_id) for s in servers if s.rack in repl["dc1"] }
    else:
        expected = { await manager.get_host_id(s.server_id) for s in servers }
    got = await nodes_with_data(manager, 'alternator_'+table.name, table.name, zero_token_server)
    assert got == expected
    table.delete()

@pytest.mark.xfail(reason="#16261", strict=False)
async def test_alternator_concurrent_rmw_same_partition_different_server(manager: ScyllaClusterManager):
    """A reproducer for issue #16261: When sending RMW (read-modify-write)
       operations to the same partition (different item) on different server
       nodes (coordinators), our LWT implementation can reach an
       "uncertainty" situation where it doesn't know whether the update
       succceeded or passed, and returns a failure (InternalServerError)
       almost immediately, not after a cas_contention_timeout_in_ms timeout
       (1 second).
    """
    servers = await manager.servers_add(3, config=alternator_config, auto_rack_dc='dc1')
    alternator = get_alternator(servers[0].ip_addr)
    ips = [server.ip_addr for server in await manager.running_servers()]
    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[
            {'AttributeName': 'p', 'KeyType': 'HASH' },
            {'AttributeName': 'c', 'KeyType': 'RANGE' },
        ],
        AttributeDefinitions=[
            {'AttributeName': 'p', 'AttributeType': 'N' },
            {'AttributeName': 'c', 'AttributeType': 'N' },
        ])

    # All threads write to one partition 1, each to a different item
    # in that partition (its clustering key is the thread's number).
    # Each update gets sent to a random node (we have 3 nodes in ips).
    nthreads = 3
    def run_rmw(i):
        rand = random.Random()
        rand.seed(i)
        alternators = [get_alternator(ip) for ip in ips]
        # In about 1/10 runs, just one write from each thread is enough
        # to elicit the error. But if I want to get the error in almost
        # every run, I need to repeat the write more times, until two
        # of the writes collide and cause the bug.
        for n in range(150):
            alternator_i = rand.randrange(len(alternators))
            alternator = alternators[alternator_i]
            tbl = alternator.Table(table.name)
            start = time.time()
            try:
                tbl.update_item(Key={'p': 1, 'c': i},
                    UpdateExpression='SET v = if_not_exists(v, :init) + :incr',
                    ExpressionAttributeValues={':init': 0, ':incr': 1})
            except ClientError:
                # The "raise" will cause this thread to fail, and eventually
                # the join() and therefore the whole test will fail. We also
                # print the time it took for the failure, because it
                # demonstrates that issue #16261 involves an immediate
                # error (in less than 20ms), NOT a normal timeout.
                print(f"In incrementing 1,{i} on node {alternator_i}: error after {time.time()-start}")
                raise

    threads = [ThreadWrapper(target=run_rmw, args=(i,)) for i in range(nthreads)]
    for t in threads:
        t.start()
    try:
        for t in threads:
            t.join()
    finally:
        table.delete()


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_alternator_invalid_shard_for_lwt(manager: ScyllaClusterManager):
    """
    Reproducer for issue #27353.

    LWT requires that storage_proxy::cas() is invoked on a valid shard — the one
    returned by sharder.try_get_shard_for_reads() for a tablets-based table.

    The bug: if the current shard is invalid and we jump to the valid shard, that
    new shard may become invalid again by the time we attempt to capture the ERM.
    This leads to a failure of the CAS path.

    The fix: retry the validity check and jump again if the current shard is already
    invalid. We should exit the loop once the shard is valid *and* we hold a strong pointer
    to the ERM — which prevents further tablet movements until the ERM is released.

    This problem is specific to BatchWriteItem; other commands are already handled
    correctly.
    """
    config = alternator_config.copy()
    config['alternator_write_isolation'] = 'always_use_lwt'
    cmdline = [
        '--logger-log-level', 'alternator-executor=trace',
        '--logger-log-level', 'alternator_controller=trace',
        '--logger-log-level', 'paxos=trace'
    ]
    server = await manager.server_add(config=config, cmdline=cmdline)
    alternator = get_alternator(server.ip_addr)

    await manager.disable_tablet_balancing()

    logger.info("Creating alternator test table")
    table = alternator.create_table(TableName=unique_table_name(),
                                    Tags=[{'Key': 'system:initial_tablets', 'Value': '1'}],
                                    BillingMode='PAY_PER_REQUEST',
                                    KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
                                    AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N'}])
    table_name = table.name
    ks_name = 'alternator_' + table_name
    last_token = 7 # Any token works since we have only one tablet

    (src_host_id, src_shard) = await get_tablet_replica(manager, server, ks_name, table_name, last_token)
    dst_shard = 0 if src_shard == 1 else 1

    logger.info("Inject 'intranode_migration_streaming_wait'")
    await manager.api.enable_injection(server.ip_addr,
                                       "intranode_migration_streaming_wait",
                                       one_shot=False)

    logger.info("Start tablet migration")
    intranode_migration_task = asyncio.create_task(
        manager.api.move_tablet(server.ip_addr, ks_name, table_name,
                                src_host_id, src_shard,
                                src_host_id, dst_shard, last_token))

    logger.info("Open server logs")
    log = await manager.server_open_log(server.server_id)

    logger.info("Wait for intranode_migration_streaming_wait")
    await manager.api.wait_for_injection_enter(server.ip_addr, "intranode_migration_streaming_wait")

    logger.info("Inject 'alternator_executor_batch_write_wait'")
    await manager.api.enable_injection(server.ip_addr,
                                       "alternator_executor_batch_write_wait",
                                       one_shot=False,
                                       parameters={
                                           'table': table_name,
                                           'keyspace': ks_name,
                                           'shard': dst_shard
                                       })
    m = await log.mark()

    # Start a background thread, which tries to hit the alternator_executor_batch_write_wait
    # injection on the destination shard.
    logger.info("Start a batch_write thread")
    stop_event = threading.Event()
    def run_batch():
        alternator = get_alternator(server.ip_addr)
        table = alternator.Table(table_name)
        while not stop_event.is_set():
            with table.batch_writer() as batch:
                batch.put_item(Item={'p': 1, 'x': 'hellow world'})
    t = ThreadWrapper(target=run_batch)
    t.start()

    logger.info("Waiting for 'alternator_executor_batch_write_wait: hit'")
    await log.wait_for("alternator_executor_batch_write_wait: hit", from_mark=m)

    # We have a batch request with "streaming" cas_shard on the destination shard.
    # This means we have already made a decision to jump to the src_shard.
    # Now we're releasing the tablet migration so that it reaches write_both_read_new and
    # and invaldiates this decision.

    m = await log.mark()
    await manager.api.message_injection(server.ip_addr, "intranode_migration_streaming_wait")

    # The next barrier must be for the write_both_read_new, we need a guarantee
    # that the src_shard observed it
    logger.info("Waiting for the next barrier")
    await log.wait_for(f"\\[shard {src_shard}: gms\\] raft_topology - raft_topology_cmd::barrier_and_drain.*done",
                       from_mark=m)

    # Now we have a guarantee that a new barrier succeeded on the src_shard,
    # this means the src_shard has already transitioned to write_both_read_new,
    # and our batch write will have to jump back to the destination shard.

    logger.info("Release the 'alternator_executor_batch_write_wait'")
    await manager.api.message_injection(server.ip_addr, "alternator_executor_batch_write_wait")

    logger.info("Waiting for migratino task to finish")
    await intranode_migration_task

    stop_event.set()
    t.join()

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_deferred_stream_enablement_on_tablets(manager: ScyllaClusterManager):
    """Test that enabling Alternator Streams on a tablet table uses deferred
       enablement: the table goes through an ENABLING state (where the intent
       is stored but CDC is not yet active) before the topology coordinator
       finalizes it to ENABLED. While streams are active (ENABLING or ENABLED),
       tablet merges must be blocked but splits must still be allowed. After
       streams are disabled, merges must be allowed again.

       The test exercises an elaborate sequence of tablet count changes:
       in each of the ENABLING and ENABLED states, first a shrinkage is
       attempted (must be blocked), then an increase (must succeed). After
       disabling streams, a shrinkage is attempted (must succeed).
    """
    server = (await manager.servers_add(1, config=alternator_config))[0]
    cql = manager.get_cql()
    alternator = get_alternator(server.ip_addr)

    async def get_table_id(ks, table_name):
        rows = await cql.run_async(
            f"SELECT id FROM system_schema.tables "
            f"WHERE keyspace_name='{ks}' AND table_name='{table_name}'")
        return rows[0].id

    async def get_tablet_count(table_id):
        rows = await cql.run_async(
            f"SELECT tablet_count FROM system.tablets "
            f"WHERE table_id={table_id} LIMIT 1")
        return rows[0].tablet_count

    async def set_tablet_target(ks, table_name, count):
        """Set both min and max tablet count to force a specific target."""
        await cql.run_async(
            f'ALTER TABLE "{ks}"."{table_name}" '
            f"WITH tablets = {{'min_tablet_count': {count}, 'max_tablet_count': {count}}}")

    async def wait_for_tablet_count(table_id, expected_count):
        """Wait for tablet count to reach exact expected_count."""
        async def check():
            count = await get_tablet_count(table_id)
            if count == expected_count:
                return count
            return None
        return await wait_for(check, time.time() + 60, period=0.1)

    async def assert_tablet_count_stable(table_id, expected_count, duration=5):
        """Assert tablet count stays at expected_count for duration seconds."""
        deadline = time.time() + duration
        while time.time() < deadline:
            count = await get_tablet_count(table_id)
            assert count == expected_count, \
                f"Tablet count changed unexpectedly from {expected_count}"
            await asyncio.sleep(0.1)

    # === Phase 1: ENABLING state ===
    # Hold finalization with an error injection so the table stays in
    # ENABLING (enable_requested=true, enabled=false) state.
    async with inject_error(manager.api, server.ip_addr, "delay_cdc_stream_finalization"):
        table = alternator.create_table(
            TableName=unique_table_name(),
            Tags=[{'Key': 'system:initial_tablets', 'Value': '4'}],
            BillingMode='PAY_PER_REQUEST',
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])
        try:
            # create_table enables Streams immediately, so to test deferred
            # Streams enablement, we need to use update_table.
            table.update(StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'})
            # Verify ENABLING state: StreamSpecification is present but
            # LatestStreamArn is not (CDC log table does not exist yet).
            desc = table.meta.client.describe_table(TableName=table.name)['Table']
            assert 'StreamSpecification' in desc
            assert desc['StreamSpecification']['StreamEnabled'] == True
            assert desc['StreamSpecification']['StreamViewType'] == 'KEYS_ONLY'
            assert 'LatestStreamArn' not in desc

            # Double-enable must be rejected while ENABLING.
            with pytest.raises(ClientError, match='ValidationException.*already has an enabled stream'):
                table.update(StreamSpecification={
                    'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'})

            ks = f'alternator_{table.name}'
            table_id = await get_table_id(ks, table.name)
            count = await get_tablet_count(table_id)
            assert count == 4

            # Shrinkage attempt (ENABLING): must be BLOCKED.
            # Setting target to 2 would normally trigger a merge (4 -> 2),
            # but tablet_merge_blocked prevents it.
            await set_tablet_target(ks, table.name, 2)
            await assert_tablet_count_stable(table_id, 4, duration=5)

            # Increase (ENABLING): must succeed (4 -> 8).
            await set_tablet_target(ks, table.name, 8)
            await wait_for_tablet_count(table_id, 8)
        except:
            table.delete()
            raise
    # <-- delay_cdc_stream_finalization disabled; finalization proceeds.

    # === Phase 2: Transition to ENABLED ===
    try:
        async def check_stream_enabled():
            desc = table.meta.client.describe_table(TableName=table.name)['Table']
            if 'LatestStreamArn' in desc:
                return True
            return None
        await wait_for(check_stream_enabled, time.time() + 60, period=0.1)

        count = await get_tablet_count(table_id)
        assert count == 8

        # === Phase 3: ENABLED state ===
        # Shrinkage attempt (ENABLED): must be BLOCKED.
        await set_tablet_target(ks, table.name, 4)
        await assert_tablet_count_stable(table_id, 8, duration=5)

        # Increase (ENABLED): must succeed (8 -> 16).
        await set_tablet_target(ks, table.name, 16)
        await wait_for_tablet_count(table_id, 16)

        # === Phase 4: Disable streams, merges must be unblocked ===
        table.update(StreamSpecification={'StreamEnabled': False})

        # Shrinkage (streams disabled): must SUCCEED (16 -> 8).
        await set_tablet_target(ks, table.name, 8)
        await wait_for_tablet_count(table_id, 8)
    finally:
        table.delete()
        table.meta.client.get_waiter('table_not_exists').wait(TableName=table.name)

def make_ca(tmp_path, name='ca', cn='TestCA'):
    """Generate a self-signed CA key and certificate (tmp_path/{name}.key,
    tmp_path/{name}.crt), for use as an Alternator mTLS truststore or to
    sign client certificates via make_client_cert() below."""
    system(f'openssl ecparam -name prime256v1 -genkey -noout > "{tmp_path}/{name}.key" 2>/dev/null')
    system(f'openssl req -new -x509 -nodes -sha256 -days 365 '
              f'-subj "/CN={cn}" -key "{tmp_path}/{name}.key" -out "{tmp_path}/{name}.crt" 2>/dev/null')

def make_client_cert(tmp_path, name, cn=None, *, subj=None, ca='ca', extfile=None,
                      serial=None, not_before=None, not_after=None):
    """Generate a client key and certificate (tmp_path/{name}.key,
    tmp_path/{name}.crt) signed by the CA created by make_ca(tmp_path, ca).
    The subject defaults to "/CN={cn}"; pass subj= directly for a subject
    that doesn't fit that shape (e.g. one with no CN at all). extfile= adds
    a SAN (or other x509v3 extension) file. serial= uses a fixed serial
    number instead of the default auto-incrementing one (needed when
    signing more than one certificate with the same CA without
    -CAcreateserial). not_before/not_after (openssl's "YYYYMMDDHHMMSSZ"
    format) override the default 365-day validity period, e.g. to create an
    already-expired certificate."""
    if subj is None:
        subj = f'/CN={cn}'
    system(f'openssl ecparam -name prime256v1 -genkey -noout > "{tmp_path}/{name}.key" 2>/dev/null')
    system(f'openssl req -new -sha256 -subj "{subj}" '
              f'-key "{tmp_path}/{name}.key" -out "{tmp_path}/{name}.csr" 2>/dev/null')
    validity = f'-not_before {not_before} -not_after {not_after}' if not_before else '-days 365'
    serial_opt = f'-set_serial {serial}' if serial is not None else '-CAcreateserial'
    extfile_opt = f'-extfile "{extfile}" ' if extfile else ''
    system(f'openssl x509 -req -sha256 {validity} {serial_opt} '
              f'-in "{tmp_path}/{name}.csr" {extfile_opt}'
              f'-CA "{tmp_path}/{ca}.crt" -CAkey "{tmp_path}/{ca}.key" '
              f'-out "{tmp_path}/{name}.crt" 2>/dev/null')

async def test_alternator_mtls(manager: ScyllaClusterManager, tmp_path):
    """A regression test for mTLS (mutual TLS) authentication in Alternator.
    We create an Alternator instance configured with require_client_auth=true,
    providing a CA certificate as the truststore. We then verify that:
    1. Requests with a valid client certificate (signed by the trusted CA)
       succeed: basic CRUD operations (CreateTable, PutItem, GetItem,
       DeleteTable) all work.
    2. Requests without a client certificate are rejected during TLS handshake.
    3. Requests with a client certificate signed by an untrusted CA are also
       rejected.
    4. Requests with an expired client certificate are also rejected.
    """
    # Generate a CA and a client certificate signed by it. The CN must match
    # a valid CQL role name, since Alternator uses the CN as the username
    # for authorization. We use "cassandra", the default superuser role.
    make_ca(tmp_path)
    make_client_cert(tmp_path, 'client', 'cassandra')
    # Generate an untrusted CA and a client cert signed by it, for rejection
    # tests.
    make_ca(tmp_path, name='bad_ca', cn='BadCA')
    make_client_cert(tmp_path, 'bad_client', 'cassandra', ca='bad_ca')
    # Generate an expired client key and certificate: signed by the trusted CA
    # but with validity dates in the distant past, for the expiry-rejection test.
    make_client_cert(tmp_path, 'expired_client', 'cassandra',
        not_before='20000101000000Z', not_after='20000102000000Z')

    # Start a single Alternator node. The mTLS/HTTPS options are passed via
    # cmdline rather than YAML config because the test framework's startup
    # readiness check (ScyllaServer._alternator_ports) only discovers
    # Alternator ports from the YAML config dict. The check probes each
    # discovered port with unsigned requests that carry no client certificate,
    # which would fail the TLS handshake on an mTLS port and cause server_add
    # to time out. Keeping the HTTPS port in cmdline makes it invisible to
    # that check, so only the plain HTTP port (8000) is probed. The HTTPS port
    # is still guaranteed to be ready before server_add returns because Scylla
    # sends sd_notify STATUS=serving only after all configured listeners are
    # up.
    servers = await manager.servers_add(1,
        config=alternator_config | {
            'alternator_enforce_authorization': True,
            # CassandraAuthorizer is needed so that CQL roles can be used
            # for Alternator authorization. We don't intend to check
            # authorization in this test, but just doing CreateTable
            # tries to auto-grant permissions to the table creator
            # and refuses without CassandraAuthorizer: "GRANT operation
            # is not supported by AllowAllAuthorizer".
            'authorizer': 'CassandraAuthorizer',
        },
        cmdline=[
            '--alternator-https-port', '8043',
            '--alternator-encryption-options', 'certificate=conf/scylla.crt',
            '--alternator-encryption-options', 'keyfile=conf/scylla.key',
            '--alternator-encryption-options', 'require_client_auth=true',
            '--alternator-encryption-options', f'truststore={tmp_path}/ca.crt',
        ])
    url = f"https://{servers[0].ip_addr}:8043"

    # Helper: create a boto3 Alternator connection for mTLS.
    # Authentication is via the client certificate (CN used as username),
    # so we use botocore.UNSIGNED to avoid SigV4 signing. The server uses a
    # self-signed TLS certificate, so we set verify=False.
    def get_alternator_mtls(cert=None):
        config_kwargs = dict(
            retries={"max_attempts": 0},
            read_timeout=300,
            signature_version=botocore.UNSIGNED,
        )
        if cert:
            config_kwargs['client_cert'] = cert
        return boto3.resource('dynamodb', endpoint_url=url, verify=False,
            region_name='us-east-1',
            config=botocore.client.Config(**config_kwargs))

    # Test 1: Requests with a valid client certificate should succeed.
    alternator = get_alternator_mtls(
        cert=(f'{tmp_path}/client.crt', f'{tmp_path}/client.key'))
    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N'}])
    table.put_item(Item={'p': 42})
    item = table.get_item(Key={'p': 42}, ConsistentRead=True)['Item']
    assert item['p'] == 42
    table.delete()

    # Test 2: Requests without a client certificate should be rejected.
    # With require_client_auth=true the TLS handshake fails if the client
    # doesn't present a certificate signed by the trusted CA.
    # The server always rejects with a certificate_required TLS alert, but in
    # TLS 1.3 the client only learns of it after it considers the handshake
    # complete and has started writing the request, so it can hit a broken pipe
    # before it reads the alert. Whether botocore then reports SSLError or
    # ConnectionClosedError is a property of the client, not of the server:
    # probing one and the same server with Python 3.14/OpenSSL 3.5 gives
    # SSLError while Python 3.15/OpenSSL 4.0 gives ConnectionClosedError. As in
    # tests 3 and 4 below, what matters is that the request is *rejected*.
    alternator_no_cert = get_alternator_mtls()
    with pytest.raises((SSLError, ConnectionClosedError)) as excinfo:
        alternator_no_cert.meta.client.list_tables()
    if isinstance(excinfo.value, SSLError):
        assert 'certificate required' in str(excinfo.value)

    # Test 3: Requests with a client certificate signed by an untrusted CA
    # should also be rejected.
    # Ideally, the server should send a TLS alert, which Python would report
    # as an SSLError mentioning "unknown ca". But in practice, right now the
    # server just closes the connection in this case (see Seastar#3525)
    # and we get ConnectionClosedError. In both cases, the important thing is
    # that the request is *rejected*, so the certificate check was properly
    # performed.
    alternator_bad_cert = get_alternator_mtls(
        cert=(f'{tmp_path}/bad_client.crt', f'{tmp_path}/bad_client.key'))
    with pytest.raises((SSLError, ConnectionClosedError)):
        alternator_bad_cert.meta.client.list_tables()

    # Test 4: Requests with an expired client certificate (signed by the
    # trusted CA but outside its validity period) should also be rejected.
    # Ideally, the server should send a certificate_expired TLS alert, which
    # Python would report as an SSLError mentioning "certificate expired".
    # But in practice, right now the server just closes the connection in
    # this case - we are not sure if this is a genuine bug in Seastar HTTPD
    # or a timing issue in the TLS protocol (where the server closes the
    # connection before the alert is received). In any case, the important
    # thing is that the request is *rejected*, so the expiration check was
    # properly performed.
    alternator_expired = get_alternator_mtls(
        cert=(f'{tmp_path}/expired_client.crt', f'{tmp_path}/expired_client.key'))
    with pytest.raises((SSLError, ConnectionClosedError)):
        alternator_expired.meta.client.list_tables()

    # TODO: we should test that requests rejected by missing or bad client
    # certificate are counted in a metric. However, currently no such metric
    # exists - see https://github.com/scylladb/seastar/issues/3521.


async def test_alternator_mtls_optional(manager: ScyllaClusterManager, tmp_path):
    """Test Alternator over HTTPS with require_client_auth=optional, which allows both
       mTLS and SigV4 authentication to coexist on the same port.
       With require_client_auth=optional, Seastar uses optional (not required) client
       certificate verification: it requests a client cert during the TLS handshake but
       does not mandate one.
       This test verifies the following three scenarios:
       1. A client without a valid client certificate can still authenticate
          via SigV4.
       2. A client presenting a valid cert (signed by the configured CA)
          does not need SigV4 signatures on requests.
       3. A client with neither a cert nor a valid SigV4 signature is rejected.
    """
    # Generate a CA and a client certificate signed by it. The CN is the role
    # name we want to use - "cassandra" (the default superuser).
    make_ca(tmp_path)
    make_client_cert(tmp_path, 'client', 'cassandra')

    servers = await manager.servers_add(1,
        config=alternator_config | {
            'alternator_enforce_authorization': True,
            # PasswordAuthenticator is needed just so the "cassandra"
            # role will have a salted hash, to be used in the SigV4
            # case we want to check.
            'authenticator': 'PasswordAuthenticator',
            # CassandraAuthorizer is needed so that CQL roles can be used
            # for Alternator authorization. We don't intend to check
            # authorization in this test, but just doing CreateTable
            # tries to auto-grant permissions to the table creator
            # and refuses without CassandraAuthorizer: "GRANT operation
            # is not supported by AllowAllAuthorizer".
            'authorizer': 'CassandraAuthorizer',
        },
        driver_connect_opts={'auth_provider': PlainTextAuthProvider(username='cassandra', password='cassandra')},
        cmdline=[
            '--alternator-https-port', '8043',
            '--alternator-encryption-options', 'certificate=conf/scylla.crt',
            '--alternator-encryption-options', 'keyfile=conf/scylla.key',
            # require_client_auth=optional asks the server to request (but not require)
            # a client certificate. Clients without one use SigV4 instead.
            '--alternator-encryption-options', 'require_client_auth=optional',
            '--alternator-encryption-options', f'truststore={tmp_path}/ca.crt',
        ])
    url = f"https://{servers[0].ip_addr}:8043"

    # Get the cassandra superuser's secret key (the salted_hash from the
    # system tables), which is used as the SigV4 secret access key.
    cql = manager.get_cql()
    cassandra_key = await get_secret_key(cql, 'cassandra')

    # Test 1: SigV4 request without a client certificate should work.
    alternator_sigv4 = boto3.resource('dynamodb', endpoint_url=url, verify=False,
        region_name='us-east-1',
        aws_access_key_id='cassandra',
        aws_secret_access_key=cassandra_key,
        config=botocore.client.Config(retries={"max_attempts": 0}, read_timeout=300))
    table = alternator_sigv4.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N'}])
    table.put_item(Item={'p': 42})
    assert table.get_item(Key={'p': 42}, ConsistentRead=True)['Item']['p'] == 42
    table.delete()

    # Test 2: Certificate-based request (no SigV4) with a valid client cert
    # should also work - the server validates the cert and uses its CN as
    # the Alternator username, just as with require_client_auth=true.
    alternator_cert = boto3.resource('dynamodb', endpoint_url=url, verify=False,
        region_name='us-east-1',
        config=botocore.client.Config(
            retries={"max_attempts": 0},
            read_timeout=300,
            signature_version=botocore.UNSIGNED,
            client_cert=(f'{tmp_path}/client.crt', f'{tmp_path}/client.key')))
    table = alternator_cert.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N'}])
    table.put_item(Item={'p': 42})
    assert table.get_item(Key={'p': 42}, ConsistentRead=True)['Item']['p'] == 42
    table.delete()

    # Test 3: A request with neither a client certificate nor a valid SigV4
    # signature should be rejected. With alternator_enforce_authorization=true,
    # every request must be authenticated by one of the two mechanisms.
    alternator_no_auth = boto3.resource('dynamodb', endpoint_url=url, verify=False,
        region_name='us-east-1',
        config=botocore.client.Config(
            retries={"max_attempts": 0},
            read_timeout=300,
            signature_version=botocore.UNSIGNED))
    with pytest.raises(ClientError, match='MissingAuthenticationTokenException'):
        alternator_no_auth.meta.client.list_tables()


async def test_alternator_mtls_authorization(manager: ScyllaClusterManager, tmp_path):
    """Test that when mTLS is active, the CN of the client certificate is used
       as the CQL role name for Alternator authorization. A cert whose CN names
       a role with limited privileges should succeed for unprivileged operations
       (ListTables) but be denied for privileged ones (CreateTable).
    """
    # Generate a CA and two client certificates: one for the built-in superuser
    # "cassandra" and one for a "limited_user" role we create below.
    make_ca(tmp_path)
    for serial, cn in enumerate(['cassandra', 'limited_user'], start=1):
        make_client_cert(tmp_path, cn, cn, serial=serial)

    servers = await manager.servers_add(1,
        config=alternator_config | {
            'alternator_enforce_authorization': True,
            # 'authenticator' is not needed for Alternator, but we need it
            # to use username/password authentication for CQL below...
            'authenticator': 'PasswordAuthenticator',
            'authorizer': 'CassandraAuthorizer',
        },
        driver_connect_opts={'auth_provider': PlainTextAuthProvider(username='cassandra', password='cassandra')},
        cmdline=[
            '--alternator-https-port', '8043',
            '--alternator-encryption-options', 'certificate=conf/scylla.crt',
            '--alternator-encryption-options', 'keyfile=conf/scylla.key',
            '--alternator-encryption-options', 'require_client_auth=true',
            '--alternator-encryption-options', f'truststore={tmp_path}/ca.crt',
        ])
    url = f"https://{servers[0].ip_addr}:8043"

    def get_alternator_mtls(cn):
        return boto3.resource('dynamodb', endpoint_url=url, verify=False,
            region_name='us-east-1',
            config=botocore.client.Config(
                retries={"max_attempts": 0},
                read_timeout=300,
                signature_version=botocore.UNSIGNED,
                client_cert=(f'{tmp_path}/{cn}.crt', f'{tmp_path}/{cn}.key'),
            ))

    # Create a "limited_user" role with no permissions granted.
    cql = manager.get_cql()
    cql.execute("CREATE ROLE limited_user WITH LOGIN=TRUE")

    # The cassandra superuser can create and use a table.
    alternator_super = get_alternator_mtls('cassandra')
    table = alternator_super.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N'}])
    try:
        # limited_user can list tables (no special permission needed) ...
        alternator_limited = get_alternator_mtls('limited_user')
        alternator_limited.meta.client.list_tables()
        # ... but is denied CreateTable (requires CREATE permission).
        with pytest.raises(ClientError, match='AccessDeniedException'):
            alternator_limited.create_table(TableName=unique_table_name(),
                BillingMode='PAY_PER_REQUEST',
                KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
                AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N'}])
    finally:
        table.delete()


async def test_alternator_mtls_role_checks(manager: ScyllaClusterManager, tmp_path):
    """Test that mTLS authentication in Alternator validates the role given
    by the certificate's CN - it must be a valid CQL role with LOGIN=TRUE.
    Three failure cases are tested:
    1. The CN names a role that does not exist in the database.
    2. The CN names a role that exists but has LOGIN=FALSE.
    3. The certificate's subject DN has no CN field, so the default
       auth_certificate_role_queries pattern cannot extract a role name.
    All three should be rejected with UnrecognizedClientException when
    alternator_enforce_authorization=true.
    """
    # Generate a CA and one client certificate per test role.
    make_ca(tmp_path)
    for cn in ['nonexistent_user', 'no_login_user']:
        make_client_cert(tmp_path, cn, cn)
    # A cert whose subject has no CN field at all, so the default
    # auth_certificate_role_queries pattern (CN=([^,]+)) cannot extract a role.
    make_client_cert(tmp_path, 'no_cn', subj='/O=NoCNOrg')

    servers = await manager.servers_add(1,
        config=alternator_config | {
            'alternator_enforce_authorization': True,
            'authenticator': 'PasswordAuthenticator',
            'authorizer': 'CassandraAuthorizer',
        },
        driver_connect_opts={'auth_provider': PlainTextAuthProvider(username='cassandra', password='cassandra')},
        cmdline=[
            '--alternator-https-port', '8043',
            '--alternator-encryption-options', 'certificate=conf/scylla.crt',
            '--alternator-encryption-options', 'keyfile=conf/scylla.key',
            '--alternator-encryption-options', 'require_client_auth=true',
            '--alternator-encryption-options', f'truststore={tmp_path}/ca.crt',
        ])
    url = f"https://{servers[0].ip_addr}:8043"

    def get_alternator_mtls(cn):
        return boto3.resource('dynamodb', endpoint_url=url, verify=False,
            region_name='us-east-1',
            config=botocore.client.Config(
                retries={"max_attempts": 0},
                read_timeout=300,
                signature_version=botocore.UNSIGNED,
                client_cert=(f'{tmp_path}/{cn}.crt', f'{tmp_path}/{cn}.key'),
            ))

    # Test 1: CN names a role that does not exist in the database.
    # Alternator must reject the request, not silently treat the CN as a
    # valid username (which was the pre-fix behaviour).
    with pytest.raises(ClientError, match='UnrecognizedClientException'):
        get_alternator_mtls('nonexistent_user').meta.client.list_tables()

    # Test 2: CN names a role that exists but has LOGIN=FALSE.
    # Such a role cannot be used for authentication, so the request must
    # also be rejected even though the role entry is present in the table.
    cql = manager.get_cql()
    cql.execute("CREATE ROLE no_login_user WITH LOGIN=FALSE")
    with pytest.raises(ClientError, match='UnrecognizedClientException'):
        get_alternator_mtls('no_login_user').meta.client.list_tables()

    # Test 3: A cert whose subject DN has no CN field does not match the
    # default auth_certificate_role_queries pattern (CN=([^,]+)), so no role
    # can be extracted. The request must be rejected rather than falling back
    # to SigV4 (which was the pre-fix behaviour).
    with pytest.raises(ClientError, match='UnrecognizedClientException'):
        get_alternator_mtls('no_cn').meta.client.list_tables()

    # Repeat Tests 1-3 with connections that carry the problematic client
    # certificate but also have the potential to sign the requests with valid
    # SigV4 credentials (cassandra's key). Because we do send a bad cert (not
    # a missing cert), the entire request will fail - Alternator does *not*
    # reach the check of SigV4 signature. It has to be this way, because in
    # the simple case of a client certificate signed by an untrusted CA, the
    # HTTPS server rejects the connection and Alternator doesn't even get a
    # chance to fall back to checking SigV4 signatures.
    cassandra_key = await get_secret_key(cql, 'cassandra')
    def get_alternator_mtls_and_sigv4(cn):
        return boto3.resource('dynamodb', endpoint_url=url, verify=False,
            region_name='us-east-1',
            aws_access_key_id='cassandra',
            aws_secret_access_key=cassandra_key,
            config=botocore.client.Config(
                retries={"max_attempts": 0},
                read_timeout=300,
                client_cert=(f'{tmp_path}/{cn}.crt', f'{tmp_path}/{cn}.key'),
            ))

    with pytest.raises(ClientError, match='UnrecognizedClientException'):
        get_alternator_mtls_and_sigv4('nonexistent_user').meta.client.list_tables()
    with pytest.raises(ClientError, match='UnrecognizedClientException'):
        get_alternator_mtls_and_sigv4('no_login_user').meta.client.list_tables()
    with pytest.raises(ClientError, match='UnrecognizedClientException'):
        get_alternator_mtls_and_sigv4('no_cn').meta.client.list_tables()


async def test_alternator_mtls_san(manager: ScyllaClusterManager, tmp_path):
    """Test that mTLS authentication in Alternator can extract the role name
    from a Subject Alternative Name (SAN) instead of the subject DN, using
    auth_certificate_role_queries with source: ALTNAME.

    The SAN list is formatted as a comma-separated "TYPE=value" string
    (e.g. "EMAIL=cassandra@scylladb.example") and matched against the
    configured regex. EMAIL SANs (rfc822Name) are the standard way to carry
    user identity in client certificates in enterprise PKI.
    Three scenarios are tested:
    1. A cert with EMAIL SAN=cassandra@scylladb.example (but CN=irrelevant)
       succeeds: the role is extracted from the local part of the email SAN,
       not the CN.
    2. A cert with EMAIL SAN naming a non-existent role is rejected.
    3. A cert with CN=cassandra but no SAN is also rejected, because the
       ALTNAME query produces an empty string that does not match the regex.
    """
    # Generate a CA.
    make_ca(tmp_path)

    # A cert with CN=irrelevant but EMAIL SAN=cassandra@scylladb.example.
    # Using an email SAN to carry user identity is standard enterprise PKI practice.
    san_ext = tmp_path / 'san_cassandra.ext'
    san_ext.write_text('subjectAltName = email:cassandra@scylladb.example\n')
    make_client_cert(tmp_path, 'san_client', 'irrelevant', extfile=san_ext, serial=1)

    # A cert with an EMAIL SAN naming a role that does not exist.
    san_bad_ext = tmp_path / 'san_bad.ext'
    san_bad_ext.write_text('subjectAltName = email:nonexistent_role@scylladb.example\n')
    make_client_cert(tmp_path, 'san_bad_client', 'also_irrelevant', extfile=san_bad_ext, serial=2)

    # A cert with CN=cassandra but no SAN at all.
    make_client_cert(tmp_path, 'no_san_client', 'cassandra', serial=3)

    servers = await manager.servers_add(1,
        config=alternator_config | {
            'alternator_enforce_authorization': True,
            'authorizer': 'CassandraAuthorizer',
            # Use an ALTNAME query: extract the role from the local part of the EMAIL SAN.
            'auth_certificate_role_queries': [{'source': 'ALTNAME', 'query': 'EMAIL=([^@,]+)@'}],
        },
        cmdline=[
            '--alternator-https-port', '8043',
            '--alternator-encryption-options', 'certificate=conf/scylla.crt',
            '--alternator-encryption-options', 'keyfile=conf/scylla.key',
            '--alternator-encryption-options', 'require_client_auth=true',
            '--alternator-encryption-options', f'truststore={tmp_path}/ca.crt',
        ])
    url = f"https://{servers[0].ip_addr}:8043"

    def get_alternator_mtls(cert_name):
        return boto3.resource('dynamodb', endpoint_url=url, verify=False,
            region_name='us-east-1',
            config=botocore.client.Config(
                retries={"max_attempts": 0},
                read_timeout=300,
                signature_version=botocore.UNSIGNED,
                client_cert=(f'{tmp_path}/{cert_name}.crt', f'{tmp_path}/{cert_name}.key'),
            ))

    # Test 1: A cert whose EMAIL SAN is "cassandra@scylladb.example" authenticates as
    # the cassandra superuser role (local part extracted via the ALTNAME query),
    # even though the CN is "irrelevant" and would not match the default SUBJECT query.
    alternator = get_alternator_mtls('san_client')
    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N'}])
    table.put_item(Item={'p': 1})
    assert table.get_item(Key={'p': 1}, ConsistentRead=True)['Item']['p'] == 1
    table.delete()

    # Test 2: A cert whose EMAIL SAN names a non-existent role should be rejected.
    with pytest.raises(ClientError, match='UnrecognizedClientException'):
        get_alternator_mtls('san_bad_client').meta.client.list_tables()

    # Test 3: A cert with CN=cassandra but no SAN should also be rejected:
    # the ALTNAME query matches against the empty SAN string and does not
    # extract a role, even though the CN would satisfy the default SUBJECT query.
    with pytest.raises(ClientError, match='UnrecognizedClientException'):
        get_alternator_mtls('no_san_client').meta.client.list_tables()


async def test_alternator_mtls_and_plain_http(manager: ScyllaClusterManager, tmp_path):
    """Test that require_client_auth=true, configured for the Alternator
    HTTPS port, has no effect on a separate, plain HTTP Alternator port
    enabled at the same time.

    The unencrypted HTTP port has no TLS handshake at all, so client
    certificates are not applicable there - the only authentication
    mechanism on that port is SigV4. This test verifies that SigV4
    authentication keeps working normally on the HTTP port (a request
    with the right secret key is accepted, one with a wrong secret key is
    rejected) despite the HTTPS port's require_client_auth=true.
    """
    # Generate a CA, needed just to configure the HTTPS port with
    # require_client_auth=true. We never actually send a client certificate
    # in this test.
    make_ca(tmp_path)

    servers = await manager.servers_add(1,
        config=alternator_config | {
            'alternator_enforce_authorization': True,
            'authenticator': 'PasswordAuthenticator',
            # CassandraAuthorizer is needed so that CQL roles can be used
            # for Alternator authorization. We don't intend to check
            # authorization in this test, but just doing CreateTable
            # tries to auto-grant permissions to the table creator
            # and refuses without CassandraAuthorizer: "GRANT operation
            # is not supported by AllowAllAuthorizer".
            'authorizer': 'CassandraAuthorizer',
        },
        driver_connect_opts={'auth_provider': PlainTextAuthProvider(username='cassandra', password='cassandra')},
        cmdline=[
            # The plain HTTP Alternator port (8000) is already enabled via
            # alternator_config's 'alternator_port' above - here we just
            # add an HTTPS port alongside it.
            '--alternator-https-port', '8043',
            '--alternator-encryption-options', 'certificate=conf/scylla.crt',
            '--alternator-encryption-options', 'keyfile=conf/scylla.key',
            '--alternator-encryption-options', 'require_client_auth=true',
            '--alternator-encryption-options', f'truststore={tmp_path}/ca.crt',
        ])

    cql = manager.get_cql()
    cassandra_key = await get_secret_key(cql, 'cassandra')

    # A SigV4-authenticated request on the plain HTTP port with the correct
    # secret key succeeds, even though the HTTPS port was configured with
    # require_client_auth=true - that option only governs the TLS handshake
    # on the HTTPS port and doesn't apply to the separate, unencrypted port.
    alternator = get_alternator(servers[0].ip_addr, 'cassandra', cassandra_key)
    table = alternator.create_table(TableName=unique_table_name(),
        BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N'}])
    table.put_item(Item={'p': 42})
    assert table.get_item(Key={'p': 42}, ConsistentRead=True)['Item']['p'] == 42
    table.delete()

    # A SigV4-authenticated request on the same HTTP port with a wrong
    # secret key is rejected.
    alternator_bad = get_alternator(servers[0].ip_addr, 'cassandra', 'wrong_secret_key')
    with pytest.raises(ClientError, match='UnrecognizedClientException'):
        alternator_bad.meta.client.list_tables()


# The Alternator S3 export and import features store their metadata in tables
# under the replicated system_distributed keyspace. Like the rest of that
# keyspace, these tables are created by system_distributed_keyspace::start() on
# every cluster, whether or not Alternator is enabled. Verify that they are
# created on every node of a multi-node cluster and each node sees other nodes' data.
# The test writes one row per node into each table and runs SELECT from every
# node to verify that all rows are visible.
# Writes and reads use QUORUM so that, on the RF=3 system_distributed keyspace, every read is
# guaranteed to observe every write.
async def test_s3_system_tables_readable_on_all_nodes(manager: ScyllaClusterManager):
    # Each entry holds a table name, the name of its primary key column, a pattern
    # used to build a key value unique to each node ("%s" is replaced by the
    # node's index), and the default TTL of the table.
    table_name_primary_key_primary_value_pattern_list = [
        ('alternator_export_to_s3_exports', 'export_arn', 'export-%s', 0),
        ('alternator_export_to_s3_client_tokens', 'client_token', 'token-%s', 8 * 3600),
        ('alternator_import_from_s3_imports', 'import_arn', 'import-%s', 0),
        ('alternator_import_from_s3_client_tokens', 'client_token', 'token-%s', 8 * 3600),
    ]

    servers = await manager.servers_add(3, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)

    # Each node inserts one distinct row into each table.
    for i, host in enumerate(hosts):
        for table, key, key_value_pattern, _ in table_name_primary_key_primary_value_pattern_list:
            await cql.run_async(SimpleStatement(f"INSERT INTO system_distributed.{table} ({key}) VALUES ('{key_value_pattern % i}')",
                                                consistency_level=ConsistencyLevel.QUORUM),
                                host=host)

    # Every node must now see all the rows written by all nodes, and the default TTL of each table.
    for table, key, key_value_pattern, default_ttl in table_name_primary_key_primary_value_pattern_list:
        expected_keys = {key_value_pattern % i for i in range(len(hosts))}
        for host in hosts:
            rows = await cql.run_async(
                SimpleStatement(f"SELECT {key} FROM system_distributed.{table} WHERE {key} IN {tuple(expected_keys)}",
                                consistency_level=ConsistencyLevel.QUORUM),
                host=host)
            keys = {row[0] for row in rows}
            assert keys == expected_keys, \
                f"node {host} sees {keys} in {table}, expected {expected_keys}"
            [schema] = await cql.run_async("SELECT default_time_to_live FROM system_schema.tables"
                f" WHERE keyspace_name = 'system_distributed' AND table_name = '{table}'", host=host)
            assert schema.default_time_to_live == default_ttl, f"node {host}: {table} has {schema}"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_alternator_ttl_expiration_during_drain(manager: ScyllaClusterManager, storage_config: FeatureConfig):
    """The Alternator TTL expiration service is stopped only after drain, so
       an expiration delete can reach a table after drain has flushed it. On
       object storage the table is then flushed again when it is closed, with
       no sstables registry to record the sstable, and the node aborts
       (SCYLLADB-4366). The delete must be rejected instead.
    """
    # Alternator tables cannot be on object storage yet: with the mixed-storage
    # guardrail on, CreateTable refuses an object-storage keyspace.
    cfg = storage_config.get_cluster_cfg(alternator_config | {'restrict_mixed_storage_clusters': 'false'})
    [server] = await manager.servers_add(1, config=cfg)
    table_name = f'ttl_drain_{int(time.time() * 1000)}'
    # Alternator puts the table in an existing keyspace of the expected name,
    # which is how the test places it on the storage under test.
    cql = manager.get_cql()
    await cql.run_async(storage_config.get_keyspace_opts(
        f"CREATE KEYSPACE alternator_{table_name} WITH replication = "
        "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}"))

    alternator = get_alternator(server.ip_addr)
    table = alternator.create_table(TableName=table_name,
                                    BillingMode='PAY_PER_REQUEST',
                                    KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
                                    AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'N'}])
    await manager.api.enable_injection(server.ip_addr, 'alternator_ttl_before_expire_item', one_shot=False,
                                       parameters={'cf_name': table_name})
    table.meta.client.update_time_to_live(TableName=table_name,
                                          TimeToLiveSpecification={'AttributeName': 'expiration', 'Enabled': True})
    table.put_item(Item={'p': 1, 'expiration': int(time.time()) - 60})
    await manager.api.wait_for_injection_enter(server.ip_addr, 'alternator_ttl_before_expire_item')

    await manager.api.enable_injection(server.ip_addr, 'database_drain_after_user_flush', one_shot=False)
    stop_task = asyncio.create_task(manager.server_stop_gracefully(server.server_id))
    await manager.api.wait_for_injection_enter(server.ip_addr, 'database_drain_after_user_flush')
    await manager.api.message_injection(server.ip_addr, 'alternator_ttl_before_expire_item')
    await manager.api.message_injection(server.ip_addr, 'database_drain_after_user_flush')
    await stop_task

    # The rejected delete leaves the item in place, so the restarted node's
    # TTL scanner has to expire it again.
    await manager.server_start(server.server_id)
    table = get_alternator(server.ip_addr).Table(table_name)
    async def item_expired():
        return True if 'Item' not in table.get_item(Key={'p': 1}, ConsistentRead=True) else None
    assert await wait_for(item_expired, time.time() + 60)


async def test_alternator_client_gone_leaves_permit_queue(manager: ScyllaClusterManager):
    """A read that waits for its reader permit on the coordinator's shard leaves
    the queue when its client closes the connection."""
    # One shard, so that the replica's shard is the coordinator's shard. One
    # read at a time may use the CPU, so a held read makes the next one queue.
    # A long timeout, so that only the abort takes the read out of the queue.
    server = await manager.server_add(config={**alternator_config, 'reader_concurrency_semaphore_cpu_concurrency': 1,
            'alternator_timeout_in_ms': 300000},
        cmdline=['--smp', '1'])
    resource = get_alternator(server.ip_addr)
    table = resource.create_table(TableName=unique_table_name(), BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])
    held = None
    try:
        table.put_item(Item={'p': 'client_gone'})

        async def wait_for_queued_reads(count):
            async def reached():
                queued = (await manager.metrics.query(server.ip_addr)).get('scylla_database_queued_reads') or 0
                return True if queued == count else None
            await wait_for(reached, time.time() + 30)

        # The enter count of replica_query_wait_table_match counts only the
        # reads of this table, while replica_query_wait counts the reads of
        # all tables.
        async with inject_error(manager.api, server.ip_addr, 'replica_query_wait_table_match'), \
                inject_error(manager.api, server.ip_addr, 'replica_query_wait', {'table': table.name}) as hold:
            held = asyncio.create_task(asyncio.to_thread(table.get_item, Key={'p': 'client_gone'}))
            await manager.api.wait_for_injection_enter(server.ip_addr, 'replica_query_wait_table_match',
                deadline=time.time() + 30)

            cancelled = 'scylla_alternator_requests_cancelled_client_gone'
            cancelled_before = (await manager.metrics.query(server.ip_addr)).get(cancelled) or 0
            payload = json.dumps({'TableName': table.name, 'Key': {'p': {'S': 'client_gone'}}})
            req = get_signed_request(resource, 'GetItem', payload)
            connection = http.client.HTTPConnection(server.ip_addr, alternator_config['alternator_port'], timeout=10)
            try:
                connection.request('POST', '/', body=req.body, headers=req.headers)
                await wait_for_queued_reads(1)
            finally:
                connection.close()
            # The first read is still held, so only the abort empties the queue.
            await wait_for_queued_reads(0)
            async def counted():
                count = (await manager.metrics.query(server.ip_addr)).get(cancelled) or 0
                return True if count == cancelled_before + 1 else None
            await wait_for(counted, time.time() + 10)
            await hold.message()
            await held
    finally:
        if held is not None:
            await asyncio.gather(held, return_exceptions=True)
        table.delete()
        resource.meta.client.close()
