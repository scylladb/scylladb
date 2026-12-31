# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for CRC response header (x-amz-crc32) support.
# DynamoDB always returns this header. The SDKs check it when it is present,
# and skip the check when it is missing (except aws-sdk-go-v2's DynamoDB
# client before v1.74.1, which logs a checksum warning then).
# By default Alternator does not calculate it, to save CPU and, for large
# responses, memory. If a customer requires this CRC for compatibility, this
# option can be enabled, and the goal of this test file is to check that it
# is correctly calculated, just like in DynamoDB.

import pytest
import binascii
import json
import requests
from contextlib import contextmanager
from .util import get_signed_request, is_aws, scylla_config_temporary, random_string

# Make a manual request, similar to manual_request() from util.py, with
# the given Accept-Encoding header. Returns the response object and the raw
# body bytes as a tuple (response, body). The body is not decompressed and
# not parsed.
def unparsed_manual_request(dynamodb, op, payload, accept_encoding='identity'):
    req = get_signed_request(dynamodb, op, json.dumps(payload),
                             extra_headers={'Accept-Encoding': accept_encoding})
    with requests.post(req.url, headers=req.headers, data=req.body,
                       verify=False, cert=req.cert, stream=True) as response:
        return response, response.raw.read(decode_content=False)

# Context manager to temporarily enable the x-amz-crc32 header in responses
# in Alternator (since it's off by default). For DynamoDB, this is a no-op
# because DynamoDB always sends this header.
@contextmanager
def crc32_header_enabled(dynamodb):
    with scylla_config_temporary(dynamodb, 'alternator_http_response_crc32_header', 'true', nop=is_aws(dynamodb)):
        yield

# Check that the x-amz-crc32 header value matches the CRC32 of the response
# body.
def check_crc32(headers, body):
    assert 'x-amz-crc32' in headers
    header_crc = int(headers['x-amz-crc32'])
    response_crc = binascii.crc32(body)
    assert response_crc == header_crc

# Test that the x-amz-crc32 header is present in a successful response and
# has the correct value: the CRC of the body as it is sent, so the CRC of
# the compressed body when the response is compressed. The item is large
# enough (100 KB) to be compressed when the client accepts compression, and
# for BatchGetItem, Alternator streams such a large response. A streamed
# response takes a different code path, which needs to collect the whole
# response (and compress it, if compression is active) to calculate the CRC
# before sending the first byte of the response.
@pytest.mark.parametrize('op', ['GetItem', 'BatchGetItem'])
@pytest.mark.parametrize('encoding', ['identity', 'gzip', 'deflate'])
def test_crc32_header(dynamodb, test_table_s, op, encoding):
    p = random_string()
    test_table_s.put_item(Item={'p': p, 'x': 'x' * 100001})
    key = {'p': {'S': p}}
    if op == 'GetItem':
        payload = {'TableName': test_table_s.name, 'Key': key, 'ConsistentRead': True}
    else:
        payload = {'RequestItems': {test_table_s.name: {'Keys': [key], 'ConsistentRead': True}}}
    with crc32_header_enabled(dynamodb):
        response, body = unparsed_manual_request(dynamodb, op, payload, encoding)
    assert response.status_code == 200
    # Check that the response was compressed as requested, otherwise this
    # test doesn't exercise the compression code path.
    assert response.headers.get('Content-Encoding', 'identity').lower() == encoding
    if not is_aws(dynamodb):
        # Check that Alternator streamed the BatchGetItem response, and only
        # it, otherwise this test doesn't exercise the streaming code path.
        assert (response.headers.get('Transfer-Encoding') == 'chunked') == (op == 'BatchGetItem')
    check_crc32(response.headers, body)

# On Alternator, by default the x-amz-crc32 header should not be returned,
# because alternator_http_response_crc32_header is disabled by default. The
# option is live-updatable, so this test also checks that enabling it adds
# the header, and disabling it again removes the header.
# This test is scylla_only (skipped on DynamoDB), because in DynamoDB there
# is no way to disable the header.
def test_crc32_header_disabled_by_default(dynamodb, test_table_s, scylla_only):
    p = random_string()
    test_table_s.put_item(Item={'p': p})
    payload = {'TableName': test_table_s.name, 'Key': {'p': {'S': p}}}
    def has_header():
        response, _ = unparsed_manual_request(dynamodb, 'GetItem', payload)
        assert response.status_code == 200
        return 'x-amz-crc32' in response.headers
    # Check that the header is missing by default.
    assert not has_header()
    # Check that enabling the option adds the header.
    with crc32_header_enabled(dynamodb):
        assert has_header()
    # Check that disabling the option again removes the header.
    assert not has_header()

# Test that the CRC is also correct on error responses.
def test_crc32_header_on_error(dynamodb):
    with crc32_header_enabled(dynamodb):
        # Request a non-existent table to trigger a ResourceNotFoundException
        response, body = unparsed_manual_request(dynamodb, 'GetItem',
            {'TableName': 'nonexistent_table_xyz', 'Key': {'p': {'S': 'x'}}})
    assert response.status_code == 400
    check_crc32(response.headers, body)
