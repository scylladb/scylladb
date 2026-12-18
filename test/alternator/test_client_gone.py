# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests that Alternator stops the work of a request whose client closed the
# connection. DynamoDB has no such observable behavior, and the tests need
# Scylla's error injections and metrics, so they are Scylla-only.

import http.client
import json
import time
import urllib.parse

import pytest
from botocore.exceptions import ClientError

from .util import (client_headers, client_ssl_context, get_metric, get_signed_request, metrics, new_test_table,
                   scylla_config_temporary, scylla_inject_error, wait_for_injection_enter)

CANCELLED = 'scylla_alternator_requests_cancelled_client_gone'


# Sends a request on a new connection, waits until the server holds it in the
# test hook `injection`, and then closes the connection without reading the
# reply. The hook holds the request for 30 seconds unless the client closes
# the connection, so a wait shorter than that shows that the close ended the
# hold. Checks that the server counted one cancelled request.
def check_cancelled_when_client_gone(dynamodb, rest_api, metrics, op, request, injection, timeout=10):
    before = get_metric(metrics, CANCELLED)
    req = get_signed_request(dynamodb, op, json.dumps(request))
    url = urllib.parse.urlparse(req.url)
    if url.scheme == 'https':
        connection = http.client.HTTPSConnection(url.hostname, url.port, timeout=10, context=client_ssl_context(dynamodb))
    else:
        connection = http.client.HTTPConnection(url.hostname, url.port, timeout=10)
    with scylla_inject_error(rest_api, injection):
        try:
            connection.request('POST', '/', body=req.body, headers=req.headers)
            wait_for_injection_enter(rest_api, injection)
        finally:
            connection.close()
        deadline = time.monotonic() + timeout
        while get_metric(metrics, CANCELLED) == before:
            assert time.monotonic() < deadline, f'{CANCELLED} did not increase'
            time.sleep(0.01)
    assert get_metric(metrics, CANCELLED) == before + 1


def test_client_gone_before_execution(scylla_only, dynamodb, rest_api, metrics, test_table_s):
    key = 'client_gone_before_execution'
    check_cancelled_when_client_gone(dynamodb, rest_api, metrics, 'PutItem',
        {'TableName': test_table_s.name, 'Item': {'p': {'S': key}}}, 'alternator_client_gone_before_execution')
    assert 'Item' not in test_table_s.get_item(Key={'p': key}, ConsistentRead=True)


# When the client closes the connection before a write starts, the write
# does not start. The test hook holds the request after the read before an
# UNSAFE_RMW write or before a BatchWriteItem that sizes its items, and after
# the permission checks before a plain write or an LWT write.
@pytest.mark.parametrize('op,isolation,injection', [
    ('UpdateItem', 'unsafe_rmw', 'alternator_client_gone_after_read'),
    ('BatchWriteItem', 'unsafe_rmw', 'alternator_client_gone_after_read'),
    ('PutItem', 'forbid_rmw', 'alternator_client_gone_after_permissions'),
    ('PutItem', 'always_use_lwt', 'alternator_client_gone_after_permissions'),
])
def test_client_gone_before_write(scylla_only, dynamodb, rest_api, metrics, op, isolation, injection):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
            Tags=[{'Key': 'system:write_isolation', 'Value': isolation}]) as table:
        key = 'client_gone_before_write'
        table.put_item(Item={'p': key, 'n': 0})
        requests = {
            'UpdateItem': {'TableName': table.name, 'Key': {'p': {'S': key}},
                'UpdateExpression': 'ADD n :one', 'ExpressionAttributeValues': {':one': {'N': '1'}}},
            'BatchWriteItem': {'RequestItems': {table.name: [
                {'PutRequest': {'Item': {'p': {'S': key}, 'n': {'N': '1'}}}}]}},
            'PutItem': {'TableName': table.name, 'Item': {'p': {'S': key}, 'n': {'N': '1'}}},
        }
        # With this option, BatchWriteItem reads each item to size it.
        # The hook after the permission checks runs only when they run.
        with scylla_config_temporary(dynamodb, 'alternator_enforce_authorization', 'true'), \
                scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', 'true', nop=op != 'BatchWriteItem'):
            check_cancelled_when_client_gone(dynamodb, rest_api, metrics, op, requests[op], injection)
        assert table.get_item(Key={'p': key}, ConsistentRead=True)['Item'] == {'p': key, 'n': 0}


# The check before an LWT write also stops a request whose X-Scylla-Timeout
# deadline passed. The test hook after the permission checks holds the request
# until just after the deadline.
def test_timeout_before_lwt_write(scylla_only, dynamodb, rest_api):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
            Tags=[{'Key': 'system:write_isolation', 'Value': 'always_use_lwt'}]) as table:
        key = 'timeout_before_lwt_write'
        table.put_item(Item={'p': key, 'n': 0})
        with scylla_config_temporary(dynamodb, 'alternator_enforce_authorization', 'true'), \
                scylla_inject_error(rest_api, 'alternator_client_gone_after_permissions'):
            with client_headers(table.meta.client, {'X-Scylla-Timeout': '1s'}):
                with pytest.raises(ClientError, match='InternalServerError.*timed out before the write'):
                    table.put_item(Item={'p': key, 'n': 1})
        assert table.get_item(Key={'p': key}, ConsistentRead=True)['Item'] == {'p': key, 'n': 0}


# When the client closes the connection during a read, the reply to it is not
# built.
@pytest.mark.parametrize('op', ['GetItem', 'BatchGetItem', 'Query', 'Scan'])
def test_client_gone_before_reply(scylla_only, dynamodb, rest_api, metrics, test_table_s, op):
    key = {'p': {'S': 'client_gone_before_reply'}}
    test_table_s.put_item(Item={'p': 'client_gone_before_reply'})
    requests = {
        'GetItem': {'TableName': test_table_s.name, 'Key': key},
        'BatchGetItem': {'RequestItems': {test_table_s.name: {'Keys': [key]}}},
        'Query': {'TableName': test_table_s.name, 'KeyConditionExpression': 'p = :p',
                  'ExpressionAttributeValues': {':p': key['p']}},
        'Scan': {'TableName': test_table_s.name, 'Limit': 1},
    }
    check_cancelled_when_client_gone(dynamodb, rest_api, metrics, op, requests[op], 'alternator_client_gone_before_reply')


# After a read, the check before the reply also stops a request whose
# X-Scylla-Timeout deadline passed, but BatchGetItem still returns the reads
# that completed. The test hook holds the request until just after the deadline.
@pytest.mark.parametrize('op', ['GetItem', 'BatchGetItem', 'Query', 'Scan'])
def test_timeout_before_reply(scylla_only, rest_api, test_table_s, op):
    key = {'p': 'timeout_before_reply'}
    test_table_s.put_item(Item=key)
    client = test_table_s.meta.client
    operations = {
        'GetItem': lambda: client.get_item(TableName=test_table_s.name, Key=key),
        'BatchGetItem': lambda: client.batch_get_item(RequestItems={test_table_s.name: {'Keys': [key]}}),
        'Query': lambda: client.query(TableName=test_table_s.name, KeyConditionExpression='p = :p',
                                      ExpressionAttributeValues={':p': key['p']}),
        'Scan': lambda: client.scan(TableName=test_table_s.name, Limit=1),
    }
    with scylla_inject_error(rest_api, 'alternator_client_gone_before_reply'):
        with client_headers(client, {'X-Scylla-Timeout': '1s'}):
            if op == 'BatchGetItem':
                assert operations[op]()['Responses'] == {test_table_s.name: [key]}
            else:
                with pytest.raises(ClientError, match='InternalServerError.*timed out before the reply'):
                    operations[op]()
