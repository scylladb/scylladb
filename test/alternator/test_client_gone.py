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

from .util import (client_ssl_context, get_metric, get_signed_request, metrics, scylla_inject_error,
                   wait_for_injection_enter)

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
