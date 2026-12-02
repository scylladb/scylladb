# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for the DynamoDB ExportTableToPointInTime, DescribeExport, and
# ListExports APIs (part of SCYLLADB-1939).

import base64
import collections
from concurrent.futures import ThreadPoolExecutor
import logging
from urllib import response

import pytest
import boto3
import time
import uuid
import json
import hashlib
import datetime
import gzip
import decimal
import os
import re
import requests
import http.client
import http.server
import threading
import urllib.parse

from botocore.exceptions import ClientError
from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement
from contextlib import contextmanager, ExitStack

from test.alternator.util import get_table_arn, is_aws, manual_request, ManualRequestError, new_test_table, create_test_table, random_string, scylla_config_read, scylla_config_write, scylla_config_temporary, scylla_inject_error, metrics, get_metric, get_metrics, check_increases_metric
from test.alternator.util import scylla_injection_enter_count, scylla_wait_for_injection_enters, scylla_injection_message
from test.alternator.test_expression_caching import scylla_shard_count
from test.pylib.s3mock_server import S3MockServer
from test.pylib.skip_types import skip_env

# Helper to check if table is deleted.
def is_table_deleted(dynamodb, table_name: str) -> bool:
    try:
        dynamodb.describe_table(TableName=table_name)
        return False  # table still exists (or is in DELETING/ACTIVE/etc.)
    except ClientError as e:
        if e.response['Error']['Code'] == 'ResourceNotFoundException':
            return True
        raise

# Wait until the table is deleted. This can take some time, because DynamoDB deletes a
# table asynchronously.
def wait_for_table_deleted(dynamodb, table_name: str, timeout=60):
    deadline = time.time() + timeout
    while not is_table_deleted(dynamodb, table_name):
        assert time.time() < deadline, f"Table {table_name} is not deleted after {timeout} seconds"
        time.sleep(2 if is_aws(dynamodb) else 0.1)


# Runs the CQL `query` with `params` at consistency level ONE. The system_distributed tables have
# RF=3, and the tests run on one node.
def execute_at_cl_one(cql, query, params):
    return cql.execute(SimpleStatement(query, consistency_level=ConsistencyLevel.ONE), params)


# Bucket names allow neither uppercase letters nor underscores, so
# unique_table_name() cannot be used.
def unique_bucket_name():
    return f"alternator-export-test-{uuid.uuid4().hex[:12]}"

# An S3 client in the "dynamodb" fixture's region. DynamoDB allows a bucket
# in another region, but keeping it in the table's region saves cost and
# latency. Local testing uses the S3 server of the test framework
# (test/pylib/s3mock_server.py). The address and the credentials are in the
# environment. If there is no S3 server, or Scylla does not know it, the test
# is skipped. test/alternator/run starts a server only with "--s3".
def make_s3_client(dynamodb):
    if is_aws(dynamodb):
        return boto3.client('s3', region_name=dynamodb.meta.client.meta.region_name)
    if S3MockServer.ENV_ADDRESS not in os.environ:
        skip_env('No S3 server was started for this run (test/alternator/run needs the "--s3" option to start one)')
    # Scylla does the export, so it must have the server in
    # object_storage_endpoints.
    if not json.loads(scylla_config_read(dynamodb, 'object_storage_endpoints') or '{}'):
        skip_env('Scylla was not configured with any object_storage_endpoints')
    return boto3.client('s3',
        endpoint_url=f"http://{os.environ[S3MockServer.ENV_ADDRESS]}:{os.environ[S3MockServer.ENV_PORT]}",
        aws_access_key_id=os.environ[S3MockServer.ENV_ACCESS_KEY],
        aws_secret_access_key=os.environ[S3MockServer.ENV_SECRET_KEY],
        region_name=S3MockServer.DEFAULT_REGION,
        config=boto3.session.Config(signature_version='s3v4'))

# An S3 client for the bucket of a test. The test is skipped if there is no S3 server, or if
# Scylla does not know it. See make_s3_client().
@pytest.fixture
def s3(dynamodb):
    return make_s3_client(dynamodb)

# Create an S3 bucket and delete it, with its contents, on exit.
@contextmanager
def new_s3_bucket(s3_client, bucket_name=None):
    if bucket_name is None:
        bucket_name = unique_bucket_name()
    region = s3_client.meta.region_name
    kwargs: dict = {'Bucket': bucket_name}
    # us-east-1 does not accept a LocationConstraint - in other words if you want `us-east-1` bucket, you need to omit `LocationConstraint` entirely,
    # in all other cases supply `LocationConstraint` - this is AWS quirk.
    if region and region != 'us-east-1':
        kwargs['CreateBucketConfiguration'] = {'LocationConstraint': region}
    s3_client.create_bucket(**kwargs)
    try:
        yield bucket_name
    finally:
        # We try hard to clean up: a bucket left behind on AWS costs money.
        # DynamoDB cannot cancel an export. An export the test did not wait
        # for keeps writing, so delete_bucket would fail with BucketNotEmpty
        # and leak the bucket. Denying Put makes the export's next write
        # fail, so DynamoDB ends the export as FAILED and stops writing.
        # Delete/List stay allowed for our cleanup.
        # We do not clean up on S3Mock: the cleanup below sometimes takes more than 1 minute.
        # The S3Mock shutdown removes the data.
        if is_aws(s3_client):
            policy = {
                'Version': '2012-10-17',
                'Statement': [{
                    'Sid': 'BlockWrites',
                    'Effect': 'Deny',
                    'Principal': '*',
                    'Action': ['s3:PutObject', 's3:PutObjectAcl'],
                    'Resource': f'arn:aws:s3:::{bucket_name}/*',
                }],
            }
            try:
                s3_client.put_bucket_policy(Bucket=bucket_name, Policy=json.dumps(policy))
            except ClientError as ce:
                logging.error("Failed to block bucket writes on S3 for bucket %s: %s", bucket_name, ce)
                # Not yet fatal - fall through to the retry loop below.

            # Delete all objects, then the bucket.
            deadline = time.time() + 60 # 60-second timeout for bucket deletion
            while time.time() < deadline:
                paginator = s3_client.get_paginator('list_objects_v2')
                for page in paginator.paginate(Bucket=bucket_name):
                    if 'Contents' in page:
                        s3_client.delete_objects(
                            Bucket=bucket_name,
                            Delete={'Objects': [{'Key': obj['Key']} for obj in page['Contents']]}
                        )
                try:
                    s3_client.delete_bucket(Bucket=bucket_name)
                    break
                except ClientError as ce:
                    if ce.response['Error']['Code'] != 'BucketNotEmpty':
                        raise
                    time.sleep(2)
            else:
                assert False, f"Failed to delete S3 bucket {bucket_name} within the timeout of 1 minute"


# A new table with a string partition key `p` and no sort key.
def new_table_s(dynamodb):
    return new_test_table(dynamodb,
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])


# This creates an empty table with string partition key and no sort key. We do
# not use the shared test_table_s fixture because exports may take longer for a
# table with data written by other tests.
@pytest.fixture(scope='module')
def test_table_s_for_export_only(dynamodb):
    table = create_test_table(dynamodb,
        KeySchema=[ { 'AttributeName': 'p', 'KeyType': 'HASH' }, ],
        AttributeDefinitions=[ { 'AttributeName': 'p', 'AttributeType': 'S' } ])
    try:
        enable_pitr(table)
    except Exception:
        table.delete()
        raise
    yield table
    table.delete()


# Helper: enable PITR on a table (required for ExportTableToPointInTime on
# DynamoDB). Returns the client used.
def enable_pitr(table, timeout=120):
    client = table.meta.client

    # We need to enable PITR on AWS, but not on scylla (in fact the call itself in scylla is not handled and will fail).
    if not is_aws(table):
        return client

    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            client.update_continuous_backups(
                TableName=table.name,
                PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True}
            )
            break
        except ClientError as e:
            # After table creation there's a delay until PITR can be enabled (and then another delay
            # until PITR is actually active) - the first delay is notified to the user by ContinuousBackupsUnavailableException
            # exception. So we catch it here and try again.
            if e.response['Error']['Code'] == 'ContinuousBackupsUnavailableException':
                # This is run against AWS (see `if` above), which is slow, so no point in testing often
                time.sleep(2)
            else:
                raise
    else:
        raise TimeoutError(f"UpdateContinuousBackups did not succeed on {table.name} within {timeout}s")
    # Wait until PITR is actually active — there is a propagation delay on AWS.
    while time.time() < deadline:
        resp = client.describe_continuous_backups(TableName=table.name)
        pitr = resp['ContinuousBackupsDescription'].get('PointInTimeRecoveryDescription', {})
        if pitr.get('PointInTimeRecoveryStatus') == 'ENABLED':
            return client
        # This is run against AWS (see `if` above), which is slow, so no point in testing often
        time.sleep(2)
    raise TimeoutError(f"PITR did not become ENABLED on {table.name} within {timeout}s")


# Helper: wait for an export to reach a terminal status (COMPLETED or FAILED).
# My actual tests show export takes approximately 10-12 minutes on AWS hence hefty timeout.
def wait_for_export(client, export_arn):
    timeout = 60 * 60 if is_aws(client) else 60
    sleep_time = 5 if is_aws(client) else 0.1
    deadline = time.time() + timeout
    while time.time() < deadline:
        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
        status = desc['ExportStatus']
        if status in ('COMPLETED', 'FAILED'):
            return desc
        time.sleep(sleep_time)
    raise TimeoutError(f"Export {export_arn} did not complete within {timeout}s")


# Helper: wait for exports whose result the test does not examine. A test which leaves an export
# running keeps a slot of its shard, and the export continues to write to the bucket. This makes
# a later test fail: test_export_paused_export_holds_its_slot sets the limit to one export per
# shard, and requires that its first export starts.
def wait_for_exports(client, *export_arns):
    for export_arn in export_arns:
        wait_for_export(client, export_arn)


# ---------------------------------------------------------------------------
# ExportTableToPointInTime tests
# ---------------------------------------------------------------------------

# Test that ExportTableToPointInTime starts an export and returns an
# ExportDescription with expected fields.
def test_export_basic(test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)

    with new_s3_bucket(s3) as bucket:
        response = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket,
        )
        desc = response['ExportDescription']
        assert 'ExportArn' in desc
        assert desc['ExportStatus'] in ('IN_PROGRESS', 'COMPLETED')
        assert desc['TableArn'] == table_arn
        assert desc['S3Bucket'] == bucket

        # boto3 adds a ClientToken if the request has none, so the response always has a token.
        assert desc['ClientToken']

        assert desc['ExportFormat'] == 'DYNAMODB_JSON'  # default format is DYNAMODB_JSON
        assert 'ExportType' not in desc # default is FULL_EXPORT, but AWS does not return it in the response for some reason.
        # Wait for completion and verify
        final = wait_for_export(client, desc['ExportArn'])
        assert final['ExportStatus'] == 'COMPLETED'
        assert 'ExportType' not in final # default is FULL_EXPORT, but AWS does not return it in the response for some reason.


# Test that ExportTableToPointInTime starts an export and then table is deleted,
# after which ListExports will not return the export (with TableArn and TableId), but DescribeExport will work.
# Amazon seems to delete the table asynchronously - after the delete request, the table exists for some time and export still goes on
# (IN_PROGRESS status). Once the table gets actually deleted the export status (asynchronously) goes to FAILED / COMPLETED.
# Note, that it's theoritically possible in this test to complete an export before the table actually gets deleted.
def test_export_start_and_delete_table(dynamodb, s3):
    with new_s3_bucket(s3) as bucket:
        with new_table_s(dynamodb) as table:
            client = enable_pitr(table)
            table_arn = get_table_arn(table)

            response = client.export_table_to_point_in_time(
                TableArn=table_arn,
                S3Bucket=bucket,
            )
            desc = response['ExportDescription']
            assert 'ExportArn' in desc
            export_arn = desc['ExportArn']
            assert desc['ExportStatus'] in ('IN_PROGRESS', 'COMPLETED')
            assert desc['TableArn'] == table_arn
            assert desc['S3Bucket'] == bucket
            assert desc['ExportFormat'] == 'DYNAMODB_JSON'  # default format is DYNAMODB_JSON
            assert 'ExportType' not in desc # default is FULL_EXPORT, but AWS does not return it in the response for some reason.

        wait_for_table_deleted(client, table.name)

        # For some reason Amazon doesn't list the export in ListExports.
        for ex in iterate_over_exports(client, table_arn):
            if ex['ExportArn'] == export_arn:
                assert False, f"Export {export_arn} found in list_exports"

        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
        assert desc['ExportArn'] == export_arn
        assert desc['TableArn'] == table_arn
        assert desc['S3Bucket'] == bucket
        # We might be fast enough here to still get IN_PROGRESS (rare, but happens)
        assert desc['ExportStatus'] in ('IN_PROGRESS', 'COMPLETED', 'FAILED')
        assert 'StartTime' in desc
        assert 'ExportFormat' in desc

        wait_for_exports(client, export_arn)


# Test that ExportTableToPointInTime starts an export and returns an
# ExportDescription with expected fields. Wait for completion and verify that final description
# is also valid.
def test_export_basic_with_export_type(test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)

    with new_s3_bucket(s3) as bucket:
        response = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket,
            ExportType='FULL_EXPORT'
        )
        desc = response['ExportDescription']
        assert 'ExportArn' in desc
        assert desc['ExportStatus'] in ('IN_PROGRESS', 'COMPLETED')
        assert desc['TableArn'] == table_arn
        assert desc['S3Bucket'] == bucket
        assert desc['ExportFormat'] == 'DYNAMODB_JSON'  # default format is DYNAMODB_JSON
        assert desc['ExportType'] == 'FULL_EXPORT'
        # Wait for completion and verify
        final = wait_for_export(client, desc['ExportArn'])
        assert final['ExportStatus'] == 'COMPLETED'
        assert final['ExportType'] == 'FULL_EXPORT'

# Download every object of the bucket, byte by byte, into a local directory, keeping the
# S3 keys as paths. The files stay after the test, e.g. to import them into DynamoDB.
EXPORT_KEEP_DIR = os.environ.get('ALTERNATOR_EXPORT_KEEP_DIR',
    os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'testlog', 'export-files'))

def keep_all_exported_files(s3, bucket, name):
    dest = os.path.join(EXPORT_KEEP_DIR, re.sub(r'[^\w.-]', '_', name))
    paginator = s3.get_paginator('list_objects_v2')
    count = 0
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get('Contents', []):
            path = os.path.join(dest, obj['Key'].lstrip('/'))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, 'wb') as f:
                f.write(s3.get_object(Bucket=bucket, Key=obj['Key'])['Body'].read())
            count += 1
    logging.info("Kept %d exported files of bucket %s in %s", count, bucket, dest)
    print(f"Kept {count} exported files of bucket {bucket} in {os.path.abspath(dest)}")
    return count

def fetch_all_exported_items(s3, bucket):
    result = {}
    response = s3.list_objects_v2(Bucket=bucket)
    objects = response.get('Contents', [])
    while response.get('IsTruncated'):
        response = s3.list_objects_v2(Bucket=bucket,
                                      ContinuationToken=response['NextContinuationToken'])
        objects.extend(response.get('Contents', []))
    for obj in objects:
        key = obj['Key']
        # Strip the prefix to get the relative path
        rel_path = key.lstrip('/')
        parts = rel_path.split('/')
        node = result
        for part in parts[:-1]:
            if part not in node:
                node[part] = {}
            node = node[part]
        # Leaf: fetch content as bytes
        content = s3.get_object(Bucket=bucket, Key=key)['Body'].read()
        node[parts[-1]] = content
    return result

# Test that an export of a table with data completes.
# Test will fetch S3 files and verify that they contain expected items and that manifest files are correct.
# Test for ION will skip S3 file content verification for now until we get python ion library set up for testing -
#   directory content will still be verified and as will be manifest files.
# Test is parameterized to run with both supported export formats and with/without S3 prefix.
# A prefix that ends with '/' must not add an empty directory before "AWSDynamoDB".
# A prefix with "!*'()" checks that the S3 requests for keys with these characters are valid.
# The longest prefix has 948 characters, the most that DynamoDB accepts. It has short segments,
# because some S3 servers store a segment as a file name, which is limited to 255 bytes.
# The empty table is tested only once, as DYNAMODB_JSON without a prefix.
@pytest.mark.parametrize('num_items,export_format_value,s3_prefix_value',
    [(10, 'DYNAMODB_JSON', p) for p in [None, 'dira/dirb/dirc', 'dira/dirb/', "dir!*'()/sub"]] +
    [(10, 'ION', p) for p in [None, 'dira/dirb/dirc', 'dira/dirb/']] +
    [(0, 'DYNAMODB_JSON', None)] +
    [pytest.param(10, 'DYNAMODB_JSON', ('x' * 188 + '/') * 5 + 'xxx', id='10-DYNAMODB_JSON-longest_prefix')])
def test_export_with_data_full(dynamodb, s3_prefix_value, export_format_value, num_items, s3, request):
    if export_format_value == 'ION' and not is_aws(dynamodb):
        request.node.add_marker(pytest.mark.xfail(reason="ION export format not yet implemented on Scylla"))
    with new_table_s(dynamodb) as table:
        # Insert some items
        inserted_items_as_text = []

        for i in range(num_items):
            table.put_item(Item={'p': f'item{i}',
                                 'd01': f'value{i}',
                                 'd02': (i + 10),
                                 'd03': b"qwerty" + str(i).encode('utf-8'),
                                 'd04': { 'a' + str(i), 'b' + str(i), 'c' + str(i) },
                                 'd05': { decimal.Decimal(1.5 + i), decimal.Decimal(2.5 + i), decimal.Decimal(3.875 + i) },
                                 'd06': { b'qwe' + str(i).encode('utf-8'), b'rty' + str(i).encode('utf-8'), b'abc' + str(i).encode('utf-8') },
                                 'd07': { str(i):i - 10, str(i + 10): i - 20 },
                                 'd08': { 'nested' + str(i): { 'v1' + str(i): 'v2' + str(i), 'v3' + str(i): 'v4' + str(i) } },
                                 'd09': [ i + 5, 'qwerty' ],
                                 'd10': None,
                                 'd11': bool(i & 1 == 0),
                                 })

            # Note: sets are not ordered, so for text-based comparison we will sort them here.
            # The same fields loaded from export files will be sorted as well.
            item = {"Item":{
                'p': { 'S':f'item{i}' },
                'd01': { 'S':f'value{i}' },
                'd02': { 'N':f'{i + 10}' },
                'd03': { 'B': base64.b64encode(b'qwerty' + str(i).encode('utf-8')).decode('utf-8') },
                'd04': { 'SS': list(sorted(( 'a' + str(i), 'b' + str(i), 'c' + str(i) )) ) },
                'd05': { 'NS': list(sorted(( str(decimal.Decimal(1.5 + i)), str(decimal.Decimal(2.5 + i)), str(decimal.Decimal(3.875 + i)) )) ) },
                'd06': { 'BS': list(sorted((
                    base64.b64encode(b'qwe' + str(i).encode('utf-8')).decode('utf-8'),
                    base64.b64encode(b'rty' + str(i).encode('utf-8')).decode('utf-8'),
                    base64.b64encode(b'abc' + str(i).encode('utf-8')).decode('utf-8')
                )) ) },
                'd07': { 'M': { str(i): { 'N': str(i - 10) }, str(i + 10): { 'N': str(i - 20) } } },
                'd08': { 'M': { 'nested' + str(i): { 'M': { 'v1' + str(i): { 'S': 'v2' + str(i) }, 'v3' + str(i): { 'S': 'v4' + str(i) } } } } },
                'd09': { 'L': [ { 'N': str(i + 5) }, { 'S': 'qwerty' } ] },
                'd10': { 'NULL': True },
                'd11': { 'BOOL': bool(i & 1 == 0) },
            }}

            #  we insert items as text, because text lines can be sorted.
            inserted_items_as_text.append(json.dumps(item, indent=None, sort_keys=True))

        client = enable_pitr(table)
        table_arn = get_table_arn(table)

        with new_s3_bucket(s3) as bucket:
            # Initialize an export
            args = {}
            if s3_prefix_value is not None:
                args['S3Prefix'] = s3_prefix_value
            response = client.export_table_to_point_in_time(
                TableArn=table_arn,
                S3Bucket=bucket,
                ExportFormat=export_format_value,
                **args
            )


            # Wait for a completion of the export (successful).
            final = wait_for_export(client, response['ExportDescription']['ExportArn'])

            # Keep the files before any check, so that they are kept also if a check fails.
            assert keep_all_exported_files(s3, bucket, request.node.name) > 0

            assert final['ExportStatus'] == 'COMPLETED'
            assert final['ItemCount'] == num_items

            # Download all exported files as a in-memory dictionary representing a directory structure.
            root_dir = downloaded_root_dir = fetch_all_exported_items(s3, bucket)

            def simplify_downloaded_dir(dr):
                for k, v in dr.items():
                    if isinstance(v, dict):
                        simplify_downloaded_dir(v)
                    else:
                        dr[k] = ''

            if s3_prefix_value:
                # Every entry must start with `s3_prefix_value`. Skip empty parts (from a
                # trailing '/').
                for p in filter(None, s3_prefix_value.split('/')):
                    if p not in root_dir:
                        # Something is wrong, so we will print whole tree for easier debugging.
                        # since values in the tree contain a lot of data, which is not really useful,
                        # we update all values to an empty string.
                        simplify_downloaded_dir(downloaded_root_dir)
                        assert p in root_dir, downloaded_root_dir
                    root_dir = root_dir[p]
            def get_content_by_path(pth):
                if pth.startswith('/'):
                    pth = pth[1:]
                parts = pth.split('/')
                node = downloaded_root_dir
                for part in parts:
                    assert part in node, f"Path {pth} not found in exported files"
                    node = node[part]
                assert type(node) is bytes, f"Path {pth} is expected to be a file but is a {type(node)}"
                return node

            # We're expecting this directory structure:
            # AWSDynamoDB/<some-unique-str>/
            #                    data/
            #                         <unique-string>.json.gz # note - files might be empty
            #                         <unique-string>.json.gz
            #                         <unique-string>.json.gz
            #                         <unique-string>.json.gz
            #                         ...
            #                    manifest-files.json
            #                    manifest-files.md5
            #                    manifest-summary.json
            #                    manifest-summary.md5
            #                    _started
            # Note: this test was run against real AWS export and this structure was observed.

            # Validate downloaded directory structure.

            # Must start with `AWSDynamoDB`
            assert set(root_dir.keys()) == { 'AWSDynamoDB' }
            root_dir = root_dir['AWSDynamoDB']

            # The next directory is the export id: the part of the ExportArn after `/export/`.
            assert len(root_dir) == 1
            export_id = final['ExportArn'].rsplit('/export/', 1)[1]
            assert set(root_dir.keys()) == {export_id}, root_dir.keys()
            root_dir = root_dir[export_id]

            # Top level content directory (the one with `data` and `_started`)
            assert set(root_dir.keys()) == { 'data', 'manifest-files.json', 'manifest-files.md5', 'manifest-summary.json', 'manifest-summary.md5', '_started' }

            data_dir = root_dir['data']
            items = []

            # Helper to sort a field in a nested dictionary by a dot-separated path. This is used to sort sets (SS, NS, BS) before comparing exported items with inserted items.
            # AWS will return sets in a random order.
            def sort_field(obj, field_path):
                field_list = field_path.split('.')
                for f in field_list[:-1]:
                    obj = obj.get(f, None)
                    if type(obj) is not dict:
                        # We will return here - something is wrong as we can't find our object
                        # but the text comparison assert will fail as well and printed object there should be easier to decipher.
                        return
                val = obj[field_list[-1]]
                if type(val) is list:
                    val = list(sorted(val))
                    obj[field_list[-1]] = val

            # There might be any number of files and some of them might be empty, we need to read them all to verify that they contain the expected items.
            # We also need to count items in each file to verify manifest file later on.
            item_count_map = collections.defaultdict(int)
            for data_file, data_file_content in data_dir.items():
                # For now we validate content file only for json format.
                if export_format_value == 'DYNAMODB_JSON':
                    # Decipher and read file with items. Insert read items into `items` list and count them in `item_count_map`.
                    assert data_file.endswith('.json.gz')

                    content = gzip.decompress(data_file_content).decode('utf-8')
                    for line in content.splitlines():
                        line = line.strip()
                        js = json.loads(line)
                        # Note: sets are not ordered, so we will sort them here before text comparison.
                        sort_field(js, 'Item.d04.SS')
                        sort_field(js, 'Item.d05.NS')
                        sort_field(js, 'Item.d06.BS')

                        items.append(json.dumps(js, indent=None, sort_keys=True))
                        item_count_map[data_file] += 1
                else:
                    assert data_file.endswith('.ion.gz')


            # We've read all files with data content, so `items` should contain all items exported and `item_count_map` should contain count of items in each file
            # (that will be checked later).
            # For now we validate content file only for json format.
            if export_format_value == 'DYNAMODB_JSON':
                # we assert with message here, as pytest will shorten output of `items` and `inserted_items_as_text` if the assert fails and even `-vv` sometimes doesn't help.
                assert set(items) == set(inserted_items_as_text), f"items1: {list(sorted(items))}\nitems2: {list(sorted(inserted_items_as_text))}"

            def calculate_md5(content):
                h = hashlib.md5()
                if type(content) is str:
                    content = content.encode('utf-8')
                h.update(content)
                return base64.b64encode(h.digest())

            # Verify two main manifest files in `data` directory (each has their own md5 file).
            for path1, path2 in (
                ('manifest-files.json', 'manifest-files.md5'),
                ('manifest-summary.json', 'manifest-summary.md5'),
            ):
                expected_md5 = root_dir[path2].strip()
                calculated_md5 = calculate_md5(root_dir[path1])
                assert calculated_md5 == expected_md5, f"{calculated_md5} != {expected_md5} for file {path1}"

            # Verify main manifest files content.
            manifest_files_json = root_dir['manifest-files.json'].decode('utf-8')
            total_real_item_count = 0
            for line in manifest_files_json.splitlines():
                js = json.loads(line.strip())
                assert 'itemCount' in js
                assert 'dataFileS3Key' in js
                assert 'etag' in js
                assert 'md5Checksum' in js

                # Path to the data file seems to be relative from bucket root and should start with `<optionally s3_prefix_value/>AWSDynamoDB/`.
                # The path itself is verified by the call to `get_content_by_path` later on.
                p = js['dataFileS3Key']
                if s3_prefix_value is None:
                    assert p.startswith('AWSDynamoDB/')
                else:
                    t = s3_prefix_value + ('' if s3_prefix_value.endswith('/') else '/')
                    assert p.startswith(t + 'AWSDynamoDB/')

                # We counted items in each file while reading them, now we verify that the count matches the manifest file.
                # This is done only for json export format.
                if export_format_value == 'DYNAMODB_JSON':
                    real_item_count = item_count_map[p.split('/')[-1]]
                    assert js['itemCount'] == real_item_count
                    total_real_item_count += real_item_count
                # The etag in the manifest has to be the one S3 reports for the data file. The
                # file is uploaded in multiple parts, so its etag is not the md5 of the content
                # and Scylla cannot compute it on its own - see `s3_storage_sink` in
                # alternator/export.cc.
                s3_etag = s3.head_object(Bucket=bucket, Key=p)['ETag'].strip('"')
                assert js['etag'] == s3_etag, f"{js['etag']} != {s3_etag} for file {p}"

                # There is md5 file for each data file, we verify that the md5 in manifest matches the calculated md5 of the downloaded file.
                md5_checksum = js['md5Checksum'].encode('utf-8')
                assert md5_checksum
                calculated_md5 = calculate_md5(get_content_by_path(p))
                assert calculated_md5 == md5_checksum, f"{calculated_md5} != {md5_checksum} for file {p}"

            # Verify total item count in manifest files matches the number of items inserted into the table.
            # We count items only with json export format.
            if export_format_value == 'DYNAMODB_JSON':
                assert total_real_item_count == num_items

            # Read and verify manifest-summary.json file.
            manifest_summary_json = root_dir['manifest-summary.json'].decode('utf-8')
            manifest_summary = json.loads(manifest_summary_json)
            assert 'version' in manifest_summary
            assert 'exportArn' in manifest_summary
            assert manifest_summary['exportArn'] == final['ExportArn']
            assert 'startTime' in manifest_summary
            assert 'endTime' in manifest_summary

            start_time = datetime.datetime.fromisoformat(manifest_summary['startTime'])
            end_time = datetime.datetime.fromisoformat(manifest_summary['endTime'])
            assert start_time < end_time
            # This is only few items on test instance, so 1h seems reasonable.
            assert end_time - start_time < datetime.timedelta(hours=1)

            assert 'tableArn' in manifest_summary
            assert manifest_summary['tableArn'] == table_arn

            assert 'tableId' in manifest_summary
            assert 'exportTime' in manifest_summary

            export_time = datetime.datetime.fromisoformat(manifest_summary['exportTime'])

            # The export time should be close to the start time (certainly within a day, but let's be more strict and require it to be within an hour).
            # It's unclear if export_time must be before (or equal) to start_time, so we don't check it.
            assert start_time - export_time < datetime.timedelta(hours=1)

            assert 's3Bucket' in manifest_summary
            assert manifest_summary['s3Bucket'] == bucket

            # DynamoDB writes null if the request has no S3Prefix.
            assert manifest_summary['s3Prefix'] == s3_prefix_value
            assert 's3SseAlgorithm' in manifest_summary
            assert 's3SseKmsKeyId' in manifest_summary
            assert 'manifestFilesS3Key' in manifest_summary
            assert get_content_by_path(manifest_summary['manifestFilesS3Key']) == root_dir['manifest-files.json']
            # DescribeExport names the summary manifest of the export.
            assert get_content_by_path(final['ExportManifest']) == root_dir['manifest-summary.json']

            assert 'billedSizeBytes' in manifest_summary
            assert manifest_summary['billedSizeBytes'] >= 0

            assert 'itemCount' in manifest_summary
            assert manifest_summary['itemCount'] == num_items

            assert 'outputFormat' in manifest_summary
            assert manifest_summary['outputFormat'] == export_format_value

# Test that an export of a table with a sort key writes each item once, with both key attributes.
# Several items share a partition, so the scan of a partition with several rows is covered too.
def test_export_table_with_sort_key(dynamodb, s3):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}, {'AttributeName': 'c', 'KeyType': 'RANGE'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'},
                                  {'AttributeName': 'c', 'AttributeType': 'N'}]) as table:
        items = [{'p': f'p{i % 2}', 'c': i, 'v': f'v{i}'} for i in range(6)]
        with table.batch_writer() as batch:
            for item in items:
                batch.put_item(Item=item)
        client = enable_pitr(table)
        with new_s3_bucket(s3) as bucket:
            export_arn = client.export_table_to_point_in_time(
                TableArn=get_table_arn(table), S3Bucket=bucket)['ExportDescription']['ExportArn']
            final = wait_for_export(client, export_arn)
            assert final['ExportStatus'] == 'COMPLETED', final
            summary = json.loads(s3.get_object(Bucket=bucket, Key=final['ExportManifest'])['Body'].read())
            manifest_files = s3.get_object(Bucket=bucket, Key=summary['manifestFilesS3Key'])['Body'].read()
            exported = []
            for line in manifest_files.decode().splitlines():
                data_file = s3.get_object(Bucket=bucket, Key=json.loads(line)['dataFileS3Key'])['Body'].read()
                exported += [json.loads(item)['Item'] for item in gzip.decompress(data_file).decode().splitlines()]
        expected = [{'p': {'S': item['p']}, 'c': {'N': str(item['c'])}, 'v': {'S': item['v']}} for item in items]
        key = lambda item: (item['p']['S'], int(item['c']['N']))
        assert sorted(exported, key=key) == sorted(expected, key=key)


# Test that an export writes a data file of several pieces correctly. The export uploads its data
# file in pieces, and copies each piece into the data file. A piece has at most 10'000 parts (about
# 50 GiB), so a data file of two pieces is larger than 50 GiB. That is too large for a test. Thus
# the test uses an injection that limits a piece to one part (a little more than 5 MiB).
def test_export_data_file_of_several_pieces(dynamodb, scylla_only, rest_api, s3):
    item_count = 16
    with new_table_s(dynamodb) as table, new_s3_bucket(s3) as bucket:
        # Each item holds 350 KiB of random bytes, below the item size limit of 400 KB. The data file
        # holds them in base64, and gzip compresses that back to about the size of the random bytes.
        # So the data file is about 5.5 MiB long. The first piece is one part, and the second piece
        # holds the rest.
        with table.batch_writer() as batch:
            for i in range(item_count):
                batch.put_item(Item={'p': f'item{i}', 'v': os.urandom(350 * 1024)})
        client = table.meta.client
        # Limit each piece to one part.
        with scylla_inject_error(rest_api, 'alternator_export_to_s3_max_parts_per_piece', parameters={'value': '1'}):
            export_arn = client.export_table_to_point_in_time(
                TableArn=get_table_arn(table), S3Bucket=bucket)['ExportDescription']['ExportArn']
            desc = wait_for_export(client, export_arn)
        assert desc['ExportStatus'] == 'COMPLETED', desc
        assert desc['ItemCount'] == item_count
        # The export deleted the pieces after it copied them, and no upload stays open.
        keys = [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket)['Contents']]
        data_keys = [key for key in keys if '/data/' in key]
        assert len(data_keys) == 1, keys
        assert not s3.list_multipart_uploads(Bucket=bucket).get('Uploads', [])
        # The manifest describes the data file, and the data file holds all the items.
        export_dir = data_keys[0].split('data/')[0]
        manifest = json.loads(s3.get_object(Bucket=bucket, Key=export_dir + 'manifest-files.json')['Body'].read())
        data = s3.get_object(Bucket=bucket, Key=data_keys[0])
        content = data['Body'].read()
        assert manifest['dataFileS3Key'] == data_keys[0]
        assert manifest['etag'] == data['ETag'].strip('"')
        # The ETag of an object which a multipart upload made ends with "-<number of parts>". Each
        # piece is one part of the data file.
        assert int(data['ETag'].strip('"').rsplit('-', 1)[1]) > 1, data['ETag']
        assert manifest['md5Checksum'] == base64.b64encode(hashlib.md5(content).digest()).decode()
        assert manifest['itemCount'] == item_count
        assert len(gzip.decompress(content).decode().splitlines()) == item_count


# Test that sending the same ClientToken twice returns the same export.
def test_export_client_token_idempotent(test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)
    token = str(uuid.uuid4())

    with new_s3_bucket(s3) as bucket:
        resp1 = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket,
            ClientToken=token,
        )
        resp2 = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket,
            ClientToken=token,
        )
        assert resp1['ExportDescription']['ExportArn'] == resp2['ExportDescription']['ExportArn']
        assert resp1['ExportDescription']['ClientToken'] == resp2['ExportDescription']['ClientToken'] == token

        wait_for_exports(client, resp1['ExportDescription']['ExportArn'])


# Test that a retry gets TableNotFoundException after the source table was deleted. As DynamoDB
# does, Alternator checks the table before the ClientToken, so the retry does not find its export.
def test_export_client_token_after_table_deleted(dynamodb, s3):
    token = str(uuid.uuid4())

    with new_s3_bucket(s3) as bucket:
        with new_table_s(dynamodb) as table:
            client = enable_pitr(table)
            request = {'TableArn': get_table_arn(table), 'S3Bucket': bucket, 'ClientToken': token}
            desc1 = client.export_table_to_point_in_time(**request)['ExportDescription']

        wait_for_table_deleted(client, table.name)

        with pytest.raises(ClientError, match='TableNotFoundException.*not found'):
            client.export_table_to_point_in_time(**request)

        wait_for_exports(client, desc1['ExportArn'])


# Test that a request without a ClientToken is refused with a ValidationException, as in DynamoDB.
# We send the request manually, because boto adds a ClientToken if there is none. The API reference
# lists ClientToken as optional, but DynamoDB answers such a request with 400 ValidationException
# "Value null at 'clientToken' failed to satisfy constraint: Member must not be null".
def test_export_without_client_token(dynamodb, test_table_s_for_export_only):
    payload = json.dumps({'TableArn': get_table_arn(test_table_s_for_export_only), 'S3Bucket': unique_bucket_name()})
    with pytest.raises(ManualRequestError, match='(?i)ValidationException.*clientToken'):
        manual_request(dynamodb, 'ExportTableToPointInTime', payload)


# Test that a TableArn longer than 1024 characters is refused, also if the table lookup ignores the
# long part of it (here, the account).
def test_export_table_arn_too_long(test_table_s):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s) + 'a' * 1100
    with pytest.raises(ClientError, match='ValidationException.*[Tt]ableArn'):
        client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name())

# A TableArn or a ClientToken which is not valid UTF-8 gets a ValidationException. The export
# stores both in text columns, which refuse such a value. The table lookup ignores the account part
# of the ARN, so the TableArn below names an existing table.
@pytest.mark.parametrize('parameter', ['TableArn', 'ClientToken'])
def test_export_parameter_not_utf8(dynamodb, test_table_s, scylla_only, parameter):
    table_arn = get_table_arn(test_table_s).encode()
    client_token = random_string(10).encode()
    if parameter == 'TableArn':
        table_arn = table_arn.replace(b':scylla:table/', b':\xff:table/')
    else:
        client_token += b'\xff'
    payload = (b'{"TableArn": "' + table_arn + b'", "S3Bucket": "' + unique_bucket_name().encode()
               + b'", "ClientToken": "' + client_token + b'"}')
    with pytest.raises(ManualRequestError) as e:
        manual_request(dynamodb, 'ExportTableToPointInTime', payload)
    assert e.value.code == 400
    assert e.value.type == 'ValidationException'
    assert parameter in e.value.message


# Send two requests with the same client token and the same payload, but a different order of fields.
def test_export_client_token_idempotent_different_order_of_members(dynamodb, test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)
    token = str(uuid.uuid4())

    with new_s3_bucket(s3) as bucket:
        # We do not use json.dumps, so that the order of the fields is known.
        payload = f"""{{
            "TableArn": "{table_arn}",
            "S3Bucket": "{bucket}",
            "ClientToken": "{token}"
        }}"""
        resp1 = manual_request(dynamodb, 'ExportTableToPointInTime', payload)

        # Same request, different order
        payload = f"""{{
            "ClientToken": "{token}",
            "S3Bucket": "{bucket}",
            "TableArn": "{table_arn}"
        }}"""
        resp2 = manual_request(dynamodb, 'ExportTableToPointInTime', payload)
        assert resp1['ExportDescription']['ExportArn'] == resp2['ExportDescription']['ExportArn']
        assert resp1['ExportDescription']['ClientToken'] == resp2['ExportDescription']['ClientToken'] == token

        wait_for_exports(client, resp1['ExportDescription']['ExportArn'])


# Test that a retry which writes the default ExportFormat or ExportType gets the same export.
# DynamoDB makes a parameter with its default value equal to the absent parameter.
def test_export_client_token_idempotent_explicit_defaults(test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)
    token = str(uuid.uuid4())

    with new_s3_bucket(s3) as bucket:
        arn = client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=bucket,
                ClientToken=token)['ExportDescription']['ExportArn']
        for defaults in [{'ExportFormat': 'DYNAMODB_JSON'},
                         {'ExportType': 'FULL_EXPORT'},
                         {'ExportFormat': 'DYNAMODB_JSON', 'ExportType': 'FULL_EXPORT'}]:
            desc = client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=bucket,
                    ClientToken=token, **defaults)['ExportDescription']
            assert desc['ExportArn'] == arn
            assert desc['ClientToken'] == token

        wait_for_exports(client, arn)


# Following tests check idempotency of export with respect to ClientToken - they verify that
# if we change some parameter of the export but keep the same ClientToken,
# the second call will fail with ExportConflictException.
# Note: we postpone test for `S3SseKmsKeyId` (due to complexity of setting up KMS)

# Test that trying to export a different table reusing the same client token fails with ExportConflictException.
def test_export_client_token_changed_export_format(dynamodb, test_table_s, test_table_s_2, request, s3):
    client1 = enable_pitr(test_table_s)
    table_arn1 = get_table_arn(test_table_s)
    client2 = enable_pitr(test_table_s_2)
    table_arn2 = get_table_arn(test_table_s_2)
    token = str(uuid.uuid4())

    with new_s3_bucket(s3) as bucket:
        desc = client1.export_table_to_point_in_time(
            TableArn=table_arn1,
            S3Bucket=bucket,
            ExportFormat='DYNAMODB_JSON',
            ClientToken=token,
        )['ExportDescription']
        # Wait here, and not at the end: on Scylla the request below makes the test xfail.
        wait_for_exports(client1, desc['ExportArn'])
        if not is_aws(dynamodb):
            # Scylla does not support ION, and checks the parameters before the ClientToken. Thus
            # the request below gets ValidationException. Mark the test here, so that a failure
            # of the request above is not taken for this one.
            request.node.add_marker(pytest.mark.xfail(reason="ION export format not yet implemented on Scylla"))
        with pytest.raises(ClientError, match='ExportConflictException.*Duplicate request detected'):
            client2.export_table_to_point_in_time(
                TableArn=table_arn2,
                S3Bucket=bucket,
                ExportFormat='ION',
                ClientToken=token,
                )


# Test that trying to export the table twice using the same client token but changing some parameter value fails with ExportConflictException.
# S3Bucket is treated differently, because parametrize is run once per import and values for S3Bucket in parametrize call would stay the same
# when reruning the test. That would produce BucketAlreadyOwnedByYou error on S3Mock (we are reusing bucket essentially),
# failing the test (note: we do not remove buckets from S3Mock as that was taking too much time).
@pytest.mark.parametrize("param_values", [
    ('ExportFormat', 'DYNAMODB_JSON', 'ION'),
    ('S3Bucket', None, None ),
    ('S3BucketOwner', None, '000000000000'),
    ('S3Prefix', None, 'prefix' ),
    ('S3SseAlgorithm', 'AES256', 'KMS'),
])
def test_export_client_token_some_value_changed(dynamodb, test_table_s, param_values, request, s3):
    param_name, first_param_value, second_param_value = param_values

    # Scylla checks the parameters before the ClientToken. If Scylla does not support a value, the
    # request with it gets ValidationException, not ExportConflictException. The test is marked
    # just before that request, so that a failure of an earlier request is not taken for it.
    # Scylla does not support the first value of S3SseAlgorithm, and the second values of
    # ExportFormat and S3BucketOwner.
    def mark_unsupported_on_scylla():
        if not is_aws(dynamodb):
            request.node.add_marker(pytest.mark.xfail(
                    reason=f"{param_name} value used here is not supported on Scylla"))
    if param_name == 'S3SseAlgorithm':
        mark_unsupported_on_scylla()

    client1 = enable_pitr(test_table_s)
    table_arn1 = get_table_arn(test_table_s)
    token = str(uuid.uuid4())
    bucket_name = unique_bucket_name()

    with new_s3_bucket(s3, bucket_name=(bucket_name if param_name == 'S3Bucket' else None)) as bucket:
        kwargs = {
            'S3Bucket': bucket,
        }
        if param_name != 'S3Bucket':
            kwargs[param_name] = first_param_value
        desc = client1.export_table_to_point_in_time(
            TableArn=table_arn1,
            ClientToken=token,
            **{ k: v for k, v in kwargs.items() if v is not None }
        )['ExportDescription']
        # Wait here, and not at the end: on Scylla the request below makes the test xfail.
        wait_for_exports(client1, desc['ExportArn'])
        if param_name in ('ExportFormat', 'S3BucketOwner'):
            mark_unsupported_on_scylla()
        with pytest.raises(ClientError, match='ExportConflictException.*Duplicate request detected'):
            kwargs = {
                'S3Bucket': bucket,
            }
            kwargs[param_name] = bucket_name + 'a' if param_name == 'S3Bucket' else second_param_value
            client1.export_table_to_point_in_time(
                TableArn=table_arn1,
                ClientToken=token,
                **{ k: v for k, v in kwargs.items() if v is not None }
            )


# Test that setting fields to unsupported, weird values fail with consistent error.
# (<exception name>, <field name>, <error text>, <value>)
# exception name - Name of the exception, that should be raised
# field name - Name of the field that should be set to an invalid value
# error text - Text of the error message that should be raised
# value - value that should be set to the field. If None, the field will be not set at all.
# Both <exception name> and <error text> are must appear in the error message, first <exception name>, then (after possibly some text) <error text>.
# We can't add ExportArn field testing here - boto3 raises strange exception (looks like a bug in boto3).
@pytest.mark.parametrize('exception_field_error_and_value', [
    ('ValidationException', 'ExportType', '[eE]xportType', 'QWERTY'),
    ('ValidationException', 'ExportType', '[eE]xportType', ''),
    ('ValidationException', 'ClientToken', '[cC]lientToken', ''),
    ('ValidationException', 'ClientToken', '[cC]lientToken', 'a$b'),
    ('ValidationException', 'ClientToken', '[cC]lientToken', 'a' * 1025),
    ('ValidationException', 'ExportFormat', '[eE]xportFormat', ''),
    ('ValidationException', 'ExportFormat', '[eE]xportFormat', 'QWERTY'),
    ('InvalidExportTimeException', 'ExportTime', 'Export ?Time', -1),
    ('ValidationException', 'S3Prefix', '[sS]3Prefix', ''),
    ('ValidationException', 'S3Prefix', '[sS]3 ?Prefix', 'ab'),
    ('ValidationException', 'S3Prefix', '[sS]3 ?Prefix', 'p' * 949),
    ('ValidationException', 'S3Bucket', '[sS]3Bucket', ''),
    ('ValidationException', 'S3Bucket', '[sS]3Bucket', 'ab'),
    ('ValidationException', 'S3Bucket', '[sS]3Bucket', None),
    ('ValidationException', 'TableArn', '[tT]ableArn', None),
    ('ValidationException', 'TableArn', '[tT]ableArn', ''),
    ('ValidationException', 'TableArn', '[tT]ableArn', '\t'),
    ('ValidationException', 'TableArn', '[tT]ableArn', 'QWERTY'),
    ('ValidationException', 'TableArn', '[tT]ableArn', 'a' * 1025),
    ('ValidationException', 'S3BucketOwner', '[sS]3BucketOwner', ''),
    ('ValidationException', 'S3SseAlgorithm', '[sS]3SseAlgorithm', ''),
    ('ValidationException', 'S3SseAlgorithm', '[sS]3SseAlgorithm', 'QWERTY'),
])
def test_export_setting_fields_to_weird_values_or_skipping_fail(dynamodb, test_table_s, exception_field_error_and_value):
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    exception, field, error, value = exception_field_error_and_value
    with pytest.raises(ClientError, match=f'{exception}.*({error})'):
        kw = {
            'TableArn': table_arn,
            'S3Bucket': unique_bucket_name()
        }
        kw[field] = value
        client.export_table_to_point_in_time(**{ k:v for k, v in kw.items() if v is not None })


# Test that an export stores only the parameters of the operation, without ClientToken. An unknown
# member of the request is not stored: else a client could make the rows of the export tables as
# large as the request, and ListExports and the garbage collector read these rows.
def test_export_stores_only_the_parameters(dynamodb, cql, test_table_s, scylla_only, s3):
    table_arn = get_table_arn(test_table_s)
    token = str(uuid.uuid4())
    with new_s3_bucket(s3) as bucket:
        payload = json.dumps({'TableArn': table_arn, 'S3Bucket': bucket, 'ClientToken': token,
                              'UnknownMember': 'x' * 100000})
        export_arn = manual_request(dynamodb, 'ExportTableToPointInTime', payload)['ExportDescription']['ExportArn']
        assert wait_for_export(test_table_s.meta.client, export_arn)['ExportStatus'] == 'COMPLETED'
        for table, key, value in [('alternator_export_to_s3_client_tokens', 'client_token', token),
                                  ('alternator_export_to_s3_exports', 'export_arn', export_arn)]:
            row = execute_at_cl_one(cql,
                f"SELECT request FROM system_distributed.{table} WHERE {key} = %s", [value]).one()
            assert json.loads(row.request) == {'TableArn': table_arn, 'S3Bucket': bucket}, table


# S3Bucket and S3Prefix end up in the path of the requests which the export sends to S3. s3::client
# URI-encodes the path, but Alternator also refuses a character which has a meaning in an HTTP
# request line - a space, a CR or a LF - so that it never reaches a request. DynamoDB rejects such a
# bucket name as well, as it accepts only letters, digits, '.', '-' and '_' in it, and requires a
# letter or a digit as the first and the last character.
@pytest.mark.parametrize('bucket', [
    'alternator export test',
    'alternator-export-test\r\nGET /other HTTP/1.1\r\nHost: h\r\n\r\n',
    'alternator-export-test\n',
    'alternator/export/test',
    '-alternator-export-test',
    'alternator-export-test-',
])
def test_export_bad_s3_bucket(dynamodb, test_table_s, bucket):
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    # (?s) - DOTALL flag, because error message will have newline in it. Without the flag .* part of the regex
    # won't consume newline
    with pytest.raises(ClientError, match='(?s)ValidationException.*[sS]3Bucket'):
        client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=bucket)


# The same for S3Prefix. DynamoDB takes any S3 key as a prefix, while Alternator accepts only
# letters, digits and "/!-_.*'()", and no "." or ".." segment between slashes (see
# docs/alternator/compatibility.md), so this test is for Alternator only.
@pytest.mark.parametrize('prefix', [
    'alternator export test',
    'alternator-export-test\r\nGET /other HTTP/1.1\r\nHost: h\r\n\r\n',
    'alternator-export-test\n',
    'alternator?export=test',
    '.',
    '..',
    '../alternator-export-test',
    'alternator/./export',
    'alternator/..',
])
def test_export_bad_s3_prefix(test_table_s, scylla_only, prefix):
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    # (?s) - DOTALL flag, because error message will have newline in it. Without the flag .* part of the regex
    # won't consume newline
    with pytest.raises(ClientError, match='(?s)ValidationException.*[sS]3Prefix'):
        client.export_table_to_point_in_time(TableArn=table_arn,
                S3Bucket=unique_bucket_name(), S3Prefix=prefix)


# The same as test_export_setting_fields_to_weird_values_or_skipping_fail but only for S3SseKmsKeyId field
# as it requires S3SseAlgorithm to be set
@pytest.mark.parametrize('exception_field_error_and_value', [
    ('ValidationException', 'S3SseKmsKeyId', 's3SseKmsKeyId', ''),
])
def test_export_setting_fields_to_weird_values_or_skipping_fail_for_S3SseKmsKeyId(dynamodb, test_table_s, exception_field_error_and_value, request):
    if not is_aws(dynamodb):
        request.node.add_marker(pytest.mark.xfail(reason="S3SseAlgorithm and S3SseKmsKeyId options are not supported on scylla"))
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    exception, field, error, value = exception_field_error_and_value
    with pytest.raises(ClientError, match=f'{exception}.*{error}'):
        kw = {
            'TableArn': table_arn,
            'S3Bucket': 'my-bucket',
            'S3SseAlgorithm': 'KMS',
        }
        kw[field] = value
        client.export_table_to_point_in_time(**{ k:v for k, v in kw.items() if v is not None })


# Test that trying to export the table with incremental export specifications times (ExportFromTime and ExportToTime) too close to each other -
# (less than 15 minutes) - should fail with InvalidExportTimeException
def test_export_incremental_export_time_too_close(test_table_s, s3, request):
    if not is_aws(test_table_s.meta.client):
        request.node.add_marker(pytest.mark.xfail(reason="INCREMENTAL_EXPORT is not supported on scylla"))
    client1 = enable_pitr(test_table_s)
    table_arn1 = get_table_arn(test_table_s)
    token = str(uuid.uuid4())
    export_time = int(datetime.datetime.now().timestamp())
    with new_s3_bucket(s3) as bucket:
        with pytest.raises(ClientError, match='InvalidExportTimeException.*Difference between export period'):
            client1.export_table_to_point_in_time(
                TableArn=table_arn1,
                S3Bucket=bucket,
                ClientToken=token,
                ExportType='INCREMENTAL_EXPORT',
                IncrementalExportSpecification={
                    'ExportFromTime': export_time - 2,
                    'ExportToTime': export_time,
                    'ExportViewType': 'NEW_IMAGE',
                }
            )


# Test that trying to export the table twice using the same client token but different IncrementalExportSpecification fails with ExportConflictException.
def test_export_client_token_changed_incremental_export_spec_fields(test_table_s, test_table_s_2, s3, request):
    if not is_aws(test_table_s.meta.client):
        request.node.add_marker(pytest.mark.xfail(reason="INCREMENTAL_EXPORT is not supported on scylla"))
    client1 = enable_pitr(test_table_s)
    table_arn1 = get_table_arn(test_table_s)
    client2 = enable_pitr(test_table_s_2)
    table_arn2 = get_table_arn(test_table_s_2)
    token = str(uuid.uuid4())
    export_time = int(datetime.datetime.now().timestamp())
    min_export_time_diff = 1

    if is_aws(client1):
        min_export_time_diff = 15 * 60
        # Amazon requires from and to times to be at least 15 minutes apart and we can't set to time in the future, so we need to wait.
        time.sleep(min_export_time_diff + 1)

    with new_s3_bucket(s3) as bucket:
        client1.export_table_to_point_in_time(
            TableArn=table_arn1,
            S3Bucket=bucket,
            ClientToken=token,
            ExportType='INCREMENTAL_EXPORT',
            IncrementalExportSpecification={
                'ExportFromTime': export_time,
                'ExportToTime': export_time + min_export_time_diff + 1,
                'ExportViewType': 'NEW_IMAGE',
            }
        )
        # ExportFromTime is different
        with pytest.raises(ClientError, match='ExportConflictException.*Duplicate request detected'):
            client2.export_table_to_point_in_time(
                TableArn=table_arn1,
                S3Bucket=bucket,
                ClientToken=token,
                ExportType='INCREMENTAL_EXPORT',
                IncrementalExportSpecification={
                    'ExportFromTime': export_time + 1,
                    'ExportToTime': export_time + min_export_time_diff + 1,
                    'ExportViewType': 'NEW_IMAGE',
                }
            )

        # ExportToTime is different
        with pytest.raises(ClientError, match='ExportConflictException.*Duplicate request detected'):
            client2.export_table_to_point_in_time(
                TableArn=table_arn1,
                S3Bucket=bucket,
                ClientToken=token,
                ExportType='INCREMENTAL_EXPORT',
                IncrementalExportSpecification={
                    'ExportFromTime': export_time,
                    'ExportToTime': export_time + min_export_time_diff,
                    'ExportViewType': 'NEW_IMAGE',
                }
            )

        # ExportViewType is different
        with pytest.raises(ClientError, match='ExportConflictException.*Duplicate request detected'):
            client2.export_table_to_point_in_time(
                TableArn=table_arn1,
                S3Bucket=bucket,
                ClientToken=token,
                ExportType='INCREMENTAL_EXPORT',
                IncrementalExportSpecification={
                    'ExportFromTime': export_time,
                    'ExportToTime': export_time + min_export_time_diff + 1,
                    'ExportViewType': 'NEW_AND_OLD_IMAGES',
                }
            )


# Test that starts two exports on the same table (boto generates a different ClientToken for each)
def test_export_two_exports_without_client_token(test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)

    with new_s3_bucket(s3) as bucket:
        resp1 = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket
        )
        resp2 = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket
        )
        assert resp1['ExportDescription']['ExportArn'] != resp2['ExportDescription']['ExportArn']

        wait_for_exports(client, resp1['ExportDescription']['ExportArn'],
                         resp2['ExportDescription']['ExportArn'])


# Test the limit of concurrent exports on a shard. A request above the limit gets
# LimitExceededException. With the limit set to zero, all requests are above the limit. A rejected
# request writes nothing, so its ClientToken can start an export later. A retry does not start an
# export, so the server answers it also when the shard is full.
def test_export_concurrency_limit(dynamodb, scylla_only, test_table_s, s3):
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    token = str(uuid.uuid4())
    bucket = unique_bucket_name()

    with scylla_config_temporary(dynamodb, 'alternator_max_concurrent_exports_per_shard', '0'):
        with pytest.raises(ClientError, match='LimitExceededException.*Too many exports'):
            client.export_table_to_point_in_time(
                TableArn=table_arn,
                S3Bucket=bucket,
                ClientToken=token,
            )

    # We only expect that this export is accepted. The bucket does not exist, so it fails fast.
    resp = client.export_table_to_point_in_time(
        TableArn=table_arn,
        S3Bucket=bucket,
        ClientToken=token,
    )
    export_arn = resp['ExportDescription']['ExportArn']
    assert resp['ExportDescription']['ExportStatus'] == 'IN_PROGRESS'
    # Wait for the export to finish, so that it does not hold a slot in a later test.
    assert wait_for_export(client, export_arn)['ExportStatus'] == 'FAILED'

    # The server answers a retry before the limit check, so a retry finds its export on a full shard.
    with scylla_config_temporary(dynamodb, 'alternator_max_concurrent_exports_per_shard', '0'):
        desc = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket,
            ClientToken=token,
        )['ExportDescription']
        assert desc['ExportArn'] == export_arn
        assert desc['ExportStatus'] == 'FAILED'


# Stops each export during its scan (in the item handler of run_export()), so that a test can
# keep a known number of exports running. The context manager yields two functions: one waits
# until `count` exports are stopped, the other releases them. The injection is entered once for
# each item, so each table must have one item. On exit, the injection is disabled, which
# releases all exports.
EXPORT_PAUSE_INJECTION = 'alternator_export_to_s3_pause_in_item_handler'

@contextmanager
def paused_exports(rest_api):
    def wait_until_paused(count, timeout=60):
        scylla_wait_for_injection_enters(rest_api, EXPORT_PAUSE_INJECTION, count, timeout)
    # The exports share the messages, so one message releases all of them. A later export
    # does not stop.
    def release_paused():
        scylla_injection_message(rest_api, EXPORT_PAUSE_INJECTION)
    with scylla_inject_error(rest_api, EXPORT_PAUSE_INJECTION, one_shot=False):
        yield wait_until_paused, release_paused


# Test that a running export holds a slot of its shard and releases it when it ends. With a limit
# of one export per shard, start exports until one is rejected. Then release the stopped exports.
# After they complete, each shard which ran one of them must accept a new export. If a slot leaks,
# the export on its shard is rejected.
def test_export_paused_export_holds_its_slot(dynamodb, scylla_only, rest_api, s3, metrics, new_dynamodb_session):
    with new_table_s(dynamodb) as table:
        # One item, so that an export stops only once (see paused_exports()).
        table.put_item(Item={'p': 'item'})
        client = table.meta.client
        table_arn = get_table_arn(table)
        with new_s3_bucket(s3) as bucket, \
             scylla_config_temporary(dynamodb, 'alternator_max_concurrent_exports_per_shard', '1'):
            with paused_exports(rest_api) as (wait_until_paused, release_paused):
                running = []
                occupied_shards = set()
                # The shard of the connection serves the request. The requests below use one
                # connection, so usually the second request is rejected. The loop does not
                # require this.
                max_requests = 64
                for _ in range(max_requests):
                    shard, export_arn = start_export_on_a_shard(client, metrics, table_arn, bucket)
                    if not export_arn:
                        # With a limit of one, only a running export fills a shard.
                        assert shard in occupied_shards, f'shard {shard} is full, but no export of this test runs there: {occupied_shards}'
                        break
                    running.append(export_arn)
                    assert shard not in occupied_shards, f'shard {shard} accepted a second export with a limit of one'
                    occupied_shards.add(shard)
                else:
                    pytest.fail(f'No export was rejected in {max_requests} requests, so no shard reached its limit of one')
                wait_until_paused(len(running))
                release_paused()
                for export_arn in running:
                    assert wait_for_export(client, export_arn)['ExportStatus'] == 'COMPLETED'
            # The injection is disabled, so the exports below do not stop. Each shard which ran
            # an export above must accept a new one. If a shard leaked its slot, it rejects the
            # export. The fiber releases the slot shortly after it writes COMPLETED, so retry
            # until the deadline. A request goes to the shard of its connection, so to reach
            # another shard, use a new connection. Keep the old ones open, so that the new one
            # is less likely to reach the same shard.
            pending_shards = set(occupied_shards)
            sessions = []
            request_client = client
            deadline = time.time() + 60
            while pending_shards:
                assert time.time() < deadline, f'Shards {pending_shards} did not accept a new export within 60s'
                shard, export_arn = start_export_on_a_shard(request_client, metrics, table_arn, bucket)
                if export_arn:
                    assert wait_for_export(client, export_arn)['ExportStatus'] == 'COMPLETED'
                    pending_shards.discard(shard)
                else:
                    time.sleep(0.05)
                if pending_shards and shard not in pending_shards:
                    sessions.append(new_dynamodb_session())
                    request_client = sessions[-1].meta.client


# Test that the metrics of the export life cycle count an export, its items and its end. A paused
# export shows in the gauge of the running exports. Operators use these metrics to find running,
# failed and stuck exports.
def test_export_metrics(dynamodb, scylla_only, rest_api, metrics, s3):
    with new_table_s(dynamodb) as table, new_s3_bucket(s3) as bucket:
        # One item, so that the export stops once (see paused_exports()).
        table.put_item(Item={'p': 'item'})
        client = table.meta.client
        table_arn = get_table_arn(table)
        with check_increases_metric(metrics, ['scylla_alternator_s3_exports_started',
                                              'scylla_alternator_s3_exports_completed',
                                              'scylla_alternator_s3_exported_items']):
            with paused_exports(rest_api) as (wait_until_paused, release_paused):
                export_arn = client.export_table_to_point_in_time(
                    TableArn=table_arn, S3Bucket=bucket)['ExportDescription']['ExportArn']
                wait_until_paused(1)
                assert get_metric(metrics, 'scylla_alternator_s3_exports_running') >= 1
                release_paused()
            assert wait_for_export(client, export_arn)['ExportStatus'] == 'COMPLETED'
        # The bucket does not exist, so the export fails.
        with check_increases_metric(metrics, ['scylla_alternator_s3_exports_failed']):
            export_arn = client.export_table_to_point_in_time(
                TableArn=table_arn, S3Bucket=unique_bucket_name())['ExportDescription']['ExportArn']
            assert wait_for_export(client, export_arn)['ExportStatus'] == 'FAILED'


# Test that an export fails if its table is deleted during the scan. The export must not stay
# IN_PROGRESS, because it holds a slot of its shard while it runs, and it must not report a part of
# the table as COMPLETED. The table has more items than the first page of the scan, so the scan
# reads the table again after the delete.
def test_export_table_deleted_during_scan(dynamodb, scylla_only, rest_api, s3):
    with new_s3_bucket(s3) as bucket:
        with paused_exports(rest_api) as (wait_until_paused, _):
            with new_table_s(dynamodb) as table:
                with table.batch_writer() as batch:
                    for i in range(300):
                        batch.put_item(Item={'p': f'item{i}'})
                client = table.meta.client
                export_arn = client.export_table_to_point_in_time(
                    TableArn=get_table_arn(table), S3Bucket=bucket)['ExportDescription']['ExportArn']
                wait_until_paused(1)
            wait_for_table_deleted(client, table.name)
        # The end of paused_exports() disables the injection, and the export continues.
        desc = wait_for_export(client, export_arn)
        assert desc['ExportStatus'] == 'FAILED', desc
        assert 'ExportManifest' not in desc


# Test that trying to export from two tables using the same client token fails.
def test_export_client_token_doesnt_work_on_two_tables(test_table_s, test_table_s_2, s3):
    client1 = enable_pitr(test_table_s)
    table_arn1 = get_table_arn(test_table_s)
    client2 = enable_pitr(test_table_s_2)
    table_arn2 = get_table_arn(test_table_s_2)
    token = str(uuid.uuid4())

    with new_s3_bucket(s3) as bucket:
        desc = client1.export_table_to_point_in_time(
            TableArn=table_arn1,
            S3Bucket=bucket,
            ClientToken=token,
        )['ExportDescription']
        with pytest.raises(ClientError, match='ExportConflictException.*Duplicate request detected'):
            client2.export_table_to_point_in_time(
                TableArn=table_arn2,
                S3Bucket=bucket,
                ClientToken=token,
            )

        wait_for_exports(client1, desc['ExportArn'])


CLIENT_TOKEN_INSERT_PAUSE_INJECTION = 'alternator_export_to_s3_pause_before_client_token_insert'

# Test that requests with the same ClientToken which arrive at the same time start one export. This
# is the case of an SDK retry that overlaps the first request, and the reason why the writes of the
# token row and of the export row are conditional.
def test_export_client_token_concurrent_requests(dynamodb, test_table_s, s3, request):
    client = enable_pitr(test_table_s)
    with new_s3_bucket(s3) as bucket, ExitStack() as stack:
        export_request = {'TableArn': get_table_arn(test_table_s), 'S3Bucket': bucket, 'ClientToken': str(uuid.uuid4())}
        on_scylla = not is_aws(dynamodb)
        if on_scylla:
            rest_api = request.getfixturevalue('rest_api')
            metrics = request.getfixturevalue('metrics')
            started = get_metric(metrics, 'scylla_alternator_s3_exports_started')
            # Both requests stop after their ClientToken lookup, so that both of them insert the
            # token row. Without the stop, the second request can find the token row of the first.
            stack.enter_context(scylla_inject_error(rest_api, CLIENT_TOKEN_INSERT_PAUSE_INJECTION, one_shot=False))
        # Two requests: more of them can exceed the contention timeout of LWT in a slow build mode.
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(lambda: client.export_table_to_point_in_time(**export_request)['ExportDescription'])
                       for _ in range(2)]
            if on_scylla:
                scylla_wait_for_injection_enters(rest_api, CLIENT_TOKEN_INSERT_PAUSE_INJECTION, 2)
                scylla_injection_message(rest_api, CLIENT_TOKEN_INSERT_PAUSE_INJECTION)
            descs = [f.result() for f in futures]
        assert len({desc['ExportArn'] for desc in descs}) == 1, descs
        if on_scylla:
            assert get_metric(metrics, 'scylla_alternator_s3_exports_started') - started == 1
        assert wait_for_export(client, descs[0]['ExportArn'])['ExportStatus'] == 'COMPLETED'
        # One export wrote to the bucket: all keys are in one directory AWSDynamoDB/<export id>/.
        keys = [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket)['Contents']]
        assert len({key.split('/')[1] for key in keys}) == 1, keys

# Test that exporting a nonexistent table returns TableNotFoundException.
def test_export_nonexistent_table(dynamodb, test_table_s):
    client = dynamodb.meta.client
    fake_arn = get_table_arn(test_table_s) + '_nonexistent'

    with pytest.raises(ClientError, match='TableNotFoundException.*not found'):
        client.export_table_to_point_in_time(
            TableArn=fake_arn,
            S3Bucket=unique_bucket_name(),
        )

# Test that the CDC log of a table with Streams cannot be exported. It is an internal table, which
# ListTables does not list either.
def test_export_cdc_log_table(dynamodb, cql, scylla_only):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
            StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'}) as table:
        # If the CDC log does not exist, the request gets TableNotFoundException also without the
        # check under test, so wait for it.
        log_name = table.name + '_scylla_cdc_log'
        deadline = time.time() + 60
        while not list(cql.execute("SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s AND table_name = %s",
                                   ['alternator_' + table.name, log_name])):
            assert time.time() < deadline, f'the CDC log {log_name} was not created'
            time.sleep(0.1)
        with pytest.raises(ClientError, match='TableNotFoundException'):
            table.meta.client.export_table_to_point_in_time(TableArn=get_table_arn(table) + '_scylla_cdc_log',
                S3Bucket=unique_bucket_name(), ClientToken=str(uuid.uuid4()))


# Test that exporting to a nonexistent S3 bucket fails.
# This one is little different, as - it seems - DynamoDB actually accepts nonexistent bucket and starts the export,
# returns the FAILED and an error message later on.
def test_export_nonexistent_bucket(test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)
    fake_bucket = unique_bucket_name()

    response = client.export_table_to_point_in_time(
        TableArn=table_arn,
        S3Bucket=fake_bucket,
    )

    export_arn = response['ExportDescription']['ExportArn']

    desc = wait_for_export(client, export_arn)
    assert desc['ExportArn'] == export_arn
    assert desc['TableArn'] == table_arn
    assert desc['S3Bucket'] == fake_bucket
    assert desc['ExportStatus'] == 'FAILED'
    assert desc['FailureCode'] == 'S3NoSuchBucket'
    assert 'bucket does not exist' in desc['FailureMessage']

    assert_listed_with_status(client, table_arn, export_arn, 'FAILED')


# Points object_storage_endpoints at `url`. The option reads as {name: JSON of the other fields},
# and is written as a list of objects.
@contextmanager
def s3_endpoint_replaced(dynamodb, url):
    configured = json.loads(scylla_config_read(dynamodb, 'object_storage_endpoints'))
    original = [dict(json.loads(fields), name=name) for name, fields in configured.items()]
    scylla_config_write(dynamodb, 'object_storage_endpoints', json.dumps([dict(original[0], name=url)]))
    try:
        yield
    finally:
        scylla_config_write(dynamodb, 'object_storage_endpoints', json.dumps(original))

# A proxy in front of the S3 server at `target`, for credentials without s3:GetObject. It refuses a
# GET and an UploadPartCopy (a request with the x-amz-copy-source header), as S3 does then, and
# forwards every other request unchanged, Host header included, so that the signature stays valid.
@contextmanager
def s3_proxy_without_get_object(target):
    target = urllib.parse.urlparse(target)
    denied = b'<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>'
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def answer(self):
            body = self.rfile.read(int(self.headers.get('Content-Length') or 0))
            if self.command == 'GET' or 'x-amz-copy-source' in self.headers:
                status, headers, data = 403, [], denied
            else:
                conn = http.client.HTTPConnection(target.hostname, target.port)
                conn.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                for name, value in self.headers.items():
                    conn.putheader(name, value)
                conn.endheaders(body)
                response = conn.getresponse()
                status, headers, data = response.status, response.getheaders(), response.read()
                conn.close()
            self.send_response(status)
            for name, value in headers:
                if name.lower() not in ('content-length', 'transfer-encoding', 'connection'):
                    self.send_header(name, value)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        do_PUT = do_POST = do_GET = do_DELETE = answer
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f'http://127.0.0.1:{server.server_address[1]}'
    finally:
        server.shutdown()

# Test that an export with credentials without s3:GetObject fails with S3AccessDenied before the
# scan. DynamoDB needs only s3:PutObject and s3:AbortMultipartUpload, but the data file is made with
# UploadPartCopy, which needs s3:GetObject. The export checks it after it writes `_started`.
def test_export_without_get_object_permission(dynamodb, scylla_only, test_table_s, s3):
    test_table_s.put_item(Item={'p': random_string()})
    client = test_table_s.meta.client
    with new_s3_bucket(s3) as bucket:
        target = next(iter(json.loads(scylla_config_read(dynamodb, 'object_storage_endpoints'))))
        with s3_proxy_without_get_object(target) as url, s3_endpoint_replaced(dynamodb, url):
            export_arn = client.export_table_to_point_in_time(
                TableArn=get_table_arn(test_table_s), S3Bucket=bucket)['ExportDescription']['ExportArn']
            desc = wait_for_export(client, export_arn)
        assert desc['ExportStatus'] == 'FAILED'
        assert desc['FailureCode'] == 'S3AccessDenied', desc
        # The export stopped before the scan, so it wrote no data file.
        keys = [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket).get('Contents', [])]
        assert keys == [f'AWSDynamoDB/{export_arn.split("/")[-1]}/_started'], keys


# Test that a request that fails validation does not reserve its ClientToken. After it, ListExports
# shows no new export, and the corrected request with the same token starts an export.
@pytest.mark.parametrize('invalid, error', [
    ('S3Bucket', 'ValidationException'),
    ('ExportFormat', 'ValidationException'),
    ('ExportTime', 'InvalidExportTimeException'),
])
def test_export_failed_does_not_reserve_client_token(test_table_s, invalid, error, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)
    token = str(uuid.uuid4())
    invalid_value = {
        'S3Bucket': '',
        'ExportFormat': 'QWERTY',
        'ExportTime': datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=10),
    }[invalid]

    with new_s3_bucket(s3) as bucket:
        request = {'TableArn': table_arn, 'S3Bucket': bucket, 'ClientToken': token}
        listed_before = {ex['ExportArn'] for ex in iterate_over_exports(client, table_arn)}

        with pytest.raises(ClientError, match=error):
            client.export_table_to_point_in_time(**{**request, invalid: invalid_value})

        # The rejected request did not write an export...
        assert {ex['ExportArn'] for ex in iterate_over_exports(client, table_arn)} == listed_before
        # ...and did not reserve its ClientToken, so the corrected request starts an export.
        desc = client.export_table_to_point_in_time(**request)['ExportDescription']
        assert desc['ClientToken'] == token
        assert desc['ExportArn'] not in listed_before

        wait_for_exports(client, desc['ExportArn'])


# Asserts that five columns which each export row has expire in about 90 days. A write of the row
# without the TTL makes a row which never expires.
def assert_export_row_expires(cql, export_arn):
    ttls = execute_at_cl_one(cql,
        "SELECT TTL(export_status), TTL(client_token), TTL(request), TTL(node_id), TTL(accepted_at)"
        " FROM system_distributed.alternator_export_to_s3_exports WHERE export_arn = %s", [export_arn]).one()
    assert all(ttl is not None and 89 * 86400 < ttl <= 90 * 86400 for ttl in ttls), ttls


# Test that a retry gets IN_PROGRESS with the reserved ARN, if the ClientToken row exists but the
# export row does not (a different node inserted the ClientToken row but not yet the export row).
# The retry inserts the IN_PROGRESS export row of the owner, so that DescribeExport of the ARN agrees.
# To make this state, we delete the export row of a finished export.
def test_export_client_token_without_export_row(cql, test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)
    token = str(uuid.uuid4())

    with new_s3_bucket(s3) as bucket:
        request = {'TableArn': table_arn, 'S3Bucket': bucket, 'ClientToken': token}
        started = client.export_table_to_point_in_time(**request)['ExportDescription']
        export_arn = started['ExportArn']
        wait_for_export(client, export_arn)
        # The finished row must keep its TTL.
        assert_export_row_expires(cql, export_arn)
        execute_at_cl_one(cql,
            "DELETE FROM system_distributed.alternator_export_to_s3_exports WHERE export_arn = %s", [export_arn])

        node_id = execute_at_cl_one(cql,
            "SELECT node_id FROM system_distributed.alternator_export_to_s3_client_tokens WHERE client_token = %s",
            [token]).one().node_id
        try:
            desc = client.export_table_to_point_in_time(**request)['ExportDescription']
            assert desc['ExportArn'] == export_arn
            assert desc['ExportStatus'] == 'IN_PROGRESS'
            assert desc['ClientToken'] == token
            # The times are those of the original export, not of this retry.
            assert desc['StartTime'] == started['StartTime']
            assert desc['ExportTime'] == started['ExportTime']
            assert 'TableId' not in desc
            # A client polls the export which the retry returned.
            assert client.describe_export(ExportArn=export_arn)['ExportDescription'] == desc
            # The row belongs to the node of the ClientToken row, so that the owner takes it, or the
            # garbage collector fails it if the owner is dead.
            row = execute_at_cl_one(cql,
                "SELECT node_id, export_id_token FROM system_distributed.alternator_export_to_s3_exports WHERE export_arn = %s",
                [export_arn]).one()
            assert row.node_id == node_id
            assert export_arn.endswith('/export/' + row.export_id_token)
            assert_export_row_expires(cql, export_arn)
        finally:
            # No fiber runs this export, and its node is alive, so nothing would finish the row.
            execute_at_cl_one(cql,
                "DELETE FROM system_distributed.alternator_export_to_s3_exports WHERE export_arn = %s", [export_arn])

# ---------------------------------------------------------------------------
# DescribeExport tests
# ---------------------------------------------------------------------------

# Test that DescribeExport returns the full ExportDescription for a
# known export.
def test_describe_export(test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)

    with new_s3_bucket(s3) as bucket:
        response = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket,
        )
        export_arn = response['ExportDescription']['ExportArn']

        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
        assert desc['ExportArn'] == export_arn
        assert desc['TableArn'] == table_arn
        assert desc['S3Bucket'] == bucket
        assert desc['ExportStatus'] in ('IN_PROGRESS', 'COMPLETED')
        assert 'StartTime' in desc
        assert 'ExportFormat' in desc

        wait_for_export(client, export_arn)

        # this should return description with ExportStatus=COMPLETED and additional fields like EndTime, ExportManifest, ItemCount, BilledSizeBytes etc.
        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
        assert desc['ExportStatus'] == 'COMPLETED'
        assert desc['ExportArn'] == export_arn
        assert desc['TableArn'] == table_arn
        assert 'EndTime' in desc
        assert 'ExportManifest' in desc
        assert 'ItemCount' in desc
        assert 'BilledSizeBytes' in desc


# An export id in the DynamoDB format: the StartTime in milliseconds since the epoch (14 digits),
# a dash, and 8 hex digits. `accepted_at` is the StartTime in seconds since the epoch.
def export_id_accepted_at(accepted_at):
    return f'{int(accepted_at * 1000):014d}-{uuid.uuid4().hex[:8]}'


# An export id that no export has.
def unknown_export_id():
    return export_id_accepted_at(time.time())


# Test that DescribeExport rejects with ValidationException an ARN which carries no export id: an
# absent or empty one, the ARN of a table, whether the table exists or not, and a table ARN which
# stops at `/export/`.
def test_describe_export_no_export_id(test_table_s):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    with pytest.raises(ClientError, match='ValidationException.*Export ?(ARN|Arn)'):
        client.describe_export()
    with pytest.raises(ClientError, match='ValidationException.*Export ?(ARN|Arn)'):
        client.describe_export(ExportArn='')
    with pytest.raises(ClientError, match='ValidationException.*Invalid Export ARN'):
        client.describe_export(ExportArn=table_arn.rsplit('/', 1)[0] + '/nonexistent_table_xyz')
    with pytest.raises(ClientError, match='ValidationException.*Invalid Export ARN'):
        client.describe_export(ExportArn=table_arn)
    with pytest.raises(ClientError, match='ValidationException.*Invalid Export ARN'):
        client.describe_export(ExportArn=table_arn + '/export/')


# Test that DescribeExport reports a well-formed ARN of an export that was never started as
# ExportNotFoundException, whether the table it names exists or not.
def test_describe_export_unknown(test_table_s):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    for export_arn in [f'{table_arn}/export/{unknown_export_id()}', f'{table_arn}_nonexistent/export/{unknown_export_id()}']:
        with pytest.raises(ClientError, match=f'ExportNotFoundException.*{re.escape(export_arn)}') as error:
            client.describe_export(ExportArn=export_arn)
        assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 400


# An ARN with the part at `index` - arn, partition, service, region, account, resource - replaced by
# `value`, or dropped if `value` is None.
def arn_with_part(arn, index, value):
    parts = arn.split(':', 5)
    parts[index:index + 1] = [] if value is None else [value]
    return ':'.join(parts)


# The ARN of an export of `table` that does not exist; `table` itself may exist. On Alternator, the
# ARN has the format of the export ARNs that ExportTableToPointInTime returns, not of the table ARN.
def unknown_export_arn(table):
    table_arn = get_table_arn(table)
    if table_arn.startswith('arn:scylla:'):
        keyspace = table_arn.split(':')[3]
        table_arn = f'arn:aws:dynamodb:us-east-1:000000000000:table/{keyspace}@{table.name}'
    return f'{table_arn}/export/{unknown_export_id()}'


# Test that DescribeExport reports as ValidationException an export ARN without the `arn:` prefix,
# one with too few parts, one with a different resource type, and one with an incorrect export id
# (the correct format is 14 digits, a dash and 8 hex digits).
def test_describe_export_incorrect_arns(test_table_s):
    client = test_table_s.meta.client
    export_arn = unknown_export_arn(test_table_s)
    with pytest.raises(ClientError, match='ValidationException.*Invalid Export ARN'):
        client.describe_export(ExportArn=arn_with_part(export_arn, 0, 'qwerty'))  # arn -> qwerty
    with pytest.raises(ClientError, match='ValidationException.*Invalid Export ARN'):
        client.describe_export(ExportArn=arn_with_part(export_arn, 4, None))  # account dropped
    with pytest.raises(ClientError, match='ValidationException.*Invalid Export ARN'):
        client.describe_export(ExportArn=export_arn.replace(':table/', ':qwerty/', 1))
    table_arn, export_id = export_arn.rsplit('/export/', 1)
    digits, hex_digits = export_id.split('-')
    for incorrect_id in ['abc',
                         f'{digits[:-1]}-{hex_digits}',  # 13 digits
                         f'{digits}0-{hex_digits}',      # 15 digits
                         f'{digits}-{hex_digits[:-1]}',  # 7 hex digits
                         f'{digits}-{hex_digits}0',      # 9 hex digits
                         f'{digits}_{hex_digits}',       # `_` instead of the dash
                         'a/b', '/', f'{export_id}/']:
        with pytest.raises(ClientError, match='ValidationException.*Export ?(ARN|Arn)'):
            client.describe_export(ExportArn=f'{table_arn}/export/{incorrect_id}')


# Test that DescribeExport reports as ValidationException an export ARN naming another partition,
# service or region, and as AccessDeniedException one naming another account.
@pytest.mark.xfail(reason='Alternator does not check the partition, service, region or account of an ARN')
def test_describe_export_incorrect_arn_parts(test_table_s):
    client = test_table_s.meta.client
    export_arn = unknown_export_arn(test_table_s)
    with pytest.raises(ClientError, match='ValidationException.*Export ARN'):
        client.describe_export(ExportArn=arn_with_part(export_arn, 1, 'qwerty'))  # partition -> qwerty
    with pytest.raises(ClientError, match='ValidationException.*Export ARN'):
        client.describe_export(ExportArn=arn_with_part(export_arn, 2, 'qwerty'))  # service -> qwerty
    with pytest.raises(ClientError, match='ValidationException.*Export ARN'):
        client.describe_export(ExportArn=arn_with_part(export_arn, 3, 'qwerty'))  # region -> qwerty
    with pytest.raises(ClientError, match='AccessDeniedException'):
        client.describe_export(ExportArn=arn_with_part(export_arn, 4, '123456789012'))  # account -> 123456789012


# Test that DescribeExport reports as ValidationException an export ARN that names a table which
# no table can be. A table name is not valid if it has fewer than 3 characters, more than 255
# characters, or a character other than a-z, A-Z, 0-9, `_`, `-` and `.`. The test also uses an ARN
# with `@` before the table name. For Alternator, the keyspace name in that ARN is empty. For
# DynamoDB, `@` is a character that a table name cannot have. A valid table name gives
# ExportNotFoundException. The test does not use the lengths from 193 to 255, because Alternator
# does not accept them as table names (issue #4480).
def test_describe_export_invalid_table_name(test_table_s):
    client = test_table_s.meta.client
    export_arn = unknown_export_arn(test_table_s)
    for name in ['ab', 'a' * 256, 'a b']:
        with pytest.raises(ClientError, match='ValidationException.*Invalid Export ARN'):
            client.describe_export(ExportArn=export_arn.replace(test_table_s.name, name))
    with pytest.raises(ClientError, match='ValidationException.*Invalid Export ARN'):
        client.describe_export(ExportArn=re.sub('table/[^/]*/', 'table/@abc/', export_arn))
    for name in ['abc', 'a' * 192]:
        with pytest.raises(ClientError, match='ExportNotFoundException'):
            client.describe_export(ExportArn=export_arn.replace(test_table_s.name, name))


# ---------------------------------------------------------------------------
# ListExports tests
# ---------------------------------------------------------------------------

# Test that ListExports returns an ExportSummaries list. In our case it must be empty
# as we use it on a freshly created table.
def test_list_exports_empty(dynamodb):
    with new_table_s(dynamodb) as table:
        client = table.meta.client
        table_arn = get_table_arn(table)
        response = client.list_exports(TableArn=table_arn)
        assert 'ExportSummaries' in response
        # The list should be empty for a freshly-created table
        assert len(response['ExportSummaries']) == 0


# Test that ListExports with the TableArn of a table that does not exist returns an empty body,
# without an ExportSummaries list. On Alternator, a table outside Alternator counts as one that does
# not exist.
def test_list_exports_nonexistent_table(dynamodb, test_table_s):
    client = dynamodb.meta.client
    response = client.list_exports(TableArn=get_table_arn(test_table_s) + '_nonexistent')
    assert 'ExportSummaries' not in response
    if not is_aws(dynamodb):
        assert 'ExportSummaries' not in client.list_exports(TableArn='arn:aws:dynamodb:us-east-1:000000000000:table/system@peers')


def iterate_over_exports(client, table_arn = None, max_results = None):
    kwargs = {}
    if table_arn is not None:
        kwargs['TableArn'] = table_arn
    if max_results is not None:
        kwargs['MaxResults'] = max_results

    while True:
        response = client.list_exports(**kwargs)
        results = response.get('ExportSummaries', ())
        if max_results is not None:
            assert len(results) <= max_results
        yield from results

        next_token = response.get('NextToken', None)
        if not next_token:
            break

        kwargs['NextToken'] = response['NextToken']


# Asserts that ListExports filtered by `table_arn` lists `export_arn` with `status`.
def assert_listed_with_status(client, table_arn, export_arn, status):
    for ex in iterate_over_exports(client, table_arn):
        if ex['ExportArn'] == export_arn:
            assert ex['ExportStatus'] == status
            return
    assert False, f"Export {export_arn} not found in list_exports"


# Test that ListExports reports ValidationException for: a MaxResults outside 1 to 25; a NextToken
# that is not an export ARN (a hex string, a table ARN, a table ARN that ends with `/export/`), or
# one of an export of another table than TableArn names; a TableArn that is not a table ARN (empty,
# too long, without the `arn:` prefix, with too few parts, with another resource type, or an export
# ARN).
def test_list_exports_invalid_parameter(test_table_s):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    export_arn = unknown_export_arn(test_table_s)
    exported_table_arn = export_arn.rsplit('/export/', 1)[0]
    with pytest.raises(ClientError, match='ValidationException.*[Mm]axResults'):
        client.list_exports(MaxResults=0)
    with pytest.raises(ClientError, match='ValidationException.*[Mm]axResults'):
        client.list_exports(MaxResults=26)
    with pytest.raises(ClientError, match='ValidationException.*[Nn]extToken') as error:
        client.list_exports(NextToken='0123456789abcdef' * 16)
    assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 400
    with pytest.raises(ClientError, match='ValidationException.*[Nn]extToken'):
        client.list_exports(NextToken=table_arn)
    with pytest.raises(ClientError, match='ValidationException.*[Nn]extToken'):
        client.list_exports(NextToken=table_arn + '/export/')
    with pytest.raises(ClientError, match='ValidationException.*[Nn]extToken'):
        client.list_exports(TableArn=exported_table_arn, NextToken=export_arn.replace(test_table_s.name, test_table_s.name + '_other'))
    with pytest.raises(ClientError, match='ValidationException.*[Tt]ableArn'):
        client.list_exports(TableArn='')
    with pytest.raises(ClientError, match='ValidationException.*[Tt]ableArn'):
        client.list_exports(TableArn='a' * 1025)
    with pytest.raises(ClientError, match='ValidationException.*[Tt]ableArn'):
        client.list_exports(TableArn=arn_with_part(exported_table_arn, 0, 'qwerty'))  # arn -> qwerty
    with pytest.raises(ClientError, match='ValidationException.*[Tt]ableArn'):
        client.list_exports(TableArn=arn_with_part(exported_table_arn, 4, None))  # account dropped
    with pytest.raises(ClientError, match='ValidationException.*[Tt]ableArn'):
        client.list_exports(TableArn=exported_table_arn.replace(':table/', ':qwerty/', 1))
    with pytest.raises(ClientError, match='ValidationException.*[Tt]ableArn'):
        client.list_exports(TableArn=export_arn)


# Test that ListExports reports SerializationException for a MaxResults that is not a number and for
# a NextToken that is not a string. botocore cannot send a TableArn that is not a string.
def test_list_exports_wrong_type(test_table_s):
    client = test_table_s.meta.client
    with pytest.raises(ClientError, match='SerializationException.*[Ii]nteger'):
        client.list_exports(MaxResults='5')
    with pytest.raises(ClientError, match='SerializationException.*[Ss]tring'):
        client.list_exports(NextToken=5)


# Test that ListExports truncates a fractional MaxResults and ignores a null parameter, as DynamoDB
# does: 25.9 is accepted as 25, 0.9 is rejected as 0.
def test_list_exports_fraction_and_null(test_table_s):
    client = test_table_s.meta.client
    client.list_exports(MaxResults=25.9)
    with pytest.raises(ClientError, match='ValidationException.*[Mm]axResults'):
        client.list_exports(MaxResults=0.9)
    client.list_exports(MaxResults=None, TableArn=None, NextToken=None)


# Test that ListExports reports as ValidationException a TableArn naming another partition, service
# or region, and as AccessDeniedException one naming another account.
@pytest.mark.xfail(reason='Alternator does not check the partition, service, region or account of an ARN')
def test_list_exports_incorrect_table_arn_parts(test_table_s):
    client = test_table_s.meta.client
    table_arn = unknown_export_arn(test_table_s).rsplit('/export/', 1)[0]
    with pytest.raises(ClientError, match='ValidationException.*Table ARN'):
        client.list_exports(TableArn=arn_with_part(table_arn, 1, 'qwerty'))  # partition -> qwerty
    with pytest.raises(ClientError, match='ValidationException.*Table ARN'):
        client.list_exports(TableArn=arn_with_part(table_arn, 2, 'qwerty'))  # service -> qwerty
    with pytest.raises(ClientError, match='ValidationException.*Table ARN'):
        client.list_exports(TableArn=arn_with_part(table_arn, 3, 'qwerty'))  # region -> qwerty
    with pytest.raises(ClientError, match='AccessDeniedException'):
        client.list_exports(TableArn=arn_with_part(table_arn, 4, '123456789012'))  # account -> 123456789012


# Test that ListExports reports as ValidationException a TableArn that names a table which no table
# can be. A table name is not valid if it has fewer than 3 characters, more than 255 characters, or
# a character other than a-z, A-Z, 0-9, `_`, `-` and `.`. The test also uses a TableArn with `@`
# before the table name. For Alternator, the keyspace name in that ARN is empty. For DynamoDB, `@`
# is a character that a table name cannot have. A valid name of a table that does not exist gives
# an empty body. The test does not use the lengths from 193 to 255, because Alternator does not
# accept them as table names (issue #4480).
def test_list_exports_invalid_table_name(test_table_s):
    client = test_table_s.meta.client
    table_arn = unknown_export_arn(test_table_s).rsplit('/export/', 1)[0]
    for name in ['ab', 'a' * 256, 'a b']:
        with pytest.raises(ClientError, match='ValidationException.*Invalid Table ARN'):
            client.list_exports(TableArn=table_arn.replace(test_table_s.name, name))
    with pytest.raises(ClientError, match='ValidationException.*Invalid Table ARN'):
        client.list_exports(TableArn=table_arn[:table_arn.index(':table/') + len(':table/')] + '@abc')
    for name in ['abc', 'a' * 192]:
        assert 'ExportSummaries' not in client.list_exports(TableArn=table_arn.replace(test_table_s.name, name))


# Test that after starting an export, ListExports includes it, both filtered by its table and
# not filtered at all.
def test_list_exports_contains_export(test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)

    with new_s3_bucket(s3) as bucket:
        response = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket,
        )
        export_arn = response['ExportDescription']['ExportArn']

        for filter_table_arn in [table_arn, None]:
            for e in iterate_over_exports(client, filter_table_arn):
                if e['ExportArn'] == export_arn:
                    break
            else:
                pytest.fail(f"Export {export_arn} not found in ListExports with TableArn={filter_table_arn}")

        wait_for_exports(client, export_arn)


# Test that ListExports pagination via MaxResults and NextToken works.
def test_list_exports_pagination(dynamodb, s3):
    max_tables = 5
    exports_per_table = 2 if is_aws(dynamodb) else 5

    created_tables = []
    with ExitStack() as created_tables_context_manager:
        for _ in range(max_tables):
            created_tables.append(
                created_tables_context_manager.enter_context(new_table_s(dynamodb))
            )

        export_arns = []
        # Start multiple exports to the same bucket with different prefixes
        # Note: we intentionally use the fake bucket, as it starts the export,
        # but fails it almost immediately, drastically reducing test runtime.
        # The exports will still be present in ListExports results (with status FAILED),
        # which is enough for testing pagination.
        for table in created_tables:
            client = enable_pitr(table)
            table_arn = get_table_arn(table)
            for _ in range(exports_per_table):
                request = {
                    'TableArn': table_arn,
                    'S3Bucket': unique_bucket_name(),
                    'S3Prefix': f'prefix-{uuid.uuid4()}',
                    'ClientToken': str(uuid.uuid4()),
                }
                # The exports run at the same time, so a request can exceed the limit of
                # exports per shard. A refused request writes nothing, so retry it.
                deadline = time.time() + 60
                while True:
                    try:
                        resp = client.export_table_to_point_in_time(**request)
                        break
                    except ClientError as e:
                        if 'LimitExceededException' not in str(e) or time.time() > deadline:
                            raise
                        time.sleep(0.1)
                export_arns.append(resp['ExportDescription']['ExportArn'])

        # List with max_results set to 4, so we get some pagination.
        all_arns_by_table = collections.defaultdict(list)
        all_arns = set()
        for summary in iterate_over_exports(client, max_results=4):
            assert 'ExportArn' in summary
            sm = summary["ExportArn"]
            all_arns.add(sm)

            # It seems ARNS are reversed (newest first), but only for the same table
            x = sm.find('/export/')
            assert x >= 0, sm
            arn_up_to_table = sm[:x]
            t = all_arns_by_table[arn_up_to_table]
            assert not t or sm < t[-1], (sm, t)
            t.append(sm)

        # we're not filtering, so we will get more stuff in the list, but at least all our exports should be there
        assert len(export_arns) <= len(all_arns)
        assert set(export_arns).issubset(set(all_arns))
        # A running export holds a slot of its shard, which a later test can need.
        if not is_aws(dynamodb):
            wait_for_exports(client, *export_arns)


# Puts two exports of `table` in the export history that ListExports reads, and returns their
# ARNs. DynamoDB gets real exports, into a bucket that does not exist, so they fail quickly but
# stay listed. Alternator gets their rows over CQL, so that they are in a known state.
@contextmanager
def two_listed_exports(request, table):
    client = table.meta.client
    table_arn = get_table_arn(table)
    if is_aws(client):
        yield [client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name(),
                   ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn'] for _ in range(2)]
        return
    cql = request.getfixturevalue('cql')
    arns = [unstarted_export_arn(table_arn) for _ in range(2)]
    with ExitStack() as seeded:
        for export_arn in arns:
            seeded.enter_context(export_metadata(cql, export_arn, accepted_export_row(table_arn)))
        yield arns


# DynamoDB ties a NextToken to the TableArn filter of the listing that handed it out, and answers a
# request with another filter with ValidationException. Alternator serves such a request. The tests
# below record this difference and make sure that Alternator survives such requests: the xfail
# covers only a request that succeeds, so any other error, such as a crashed node, fails them.
next_token_tied_to_filter = pytest.mark.xfail(raises=pytest.fail.Exception,
    reason='Alternator does not tie NextToken to the TableArn filter of its listing')


# Test that a NextToken of a listing filtered by TableArn is rejected without the filter.
@next_token_tied_to_filter
def test_list_exports_filtered_next_token_without_filter(request, test_table_s_for_export_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    with two_listed_exports(request, test_table_s_for_export_only):
        next_token = client.list_exports(TableArn=table_arn, MaxResults=1)['NextToken']
        with pytest.raises(ClientError, match='ValidationException.*[Nn]ext[Tt]oken'):
            client.list_exports(MaxResults=1, NextToken=next_token)


# Test that a NextToken of an unfiltered listing is rejected with a TableArn filter, even one naming
# the table of the export the token ends on.
@next_token_tied_to_filter
def test_list_exports_unfiltered_next_token_with_filter(request, test_table_s_for_export_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    with two_listed_exports(request, test_table_s_for_export_only) as arns:
        # Page the unfiltered listing until a page ends on one of this table's exports.
        kwargs = {'MaxResults': 1}
        while True:
            response = client.list_exports(**kwargs)
            kwargs['NextToken'] = response['NextToken']
            if response['ExportSummaries'][0]['ExportArn'] in arns:
                break
        with pytest.raises(ClientError, match='ValidationException.*[Nn]ext[Tt]oken'):
            client.list_exports(TableArn=table_arn, MaxResults=1, NextToken=kwargs['NextToken'])


# Test that ExportSummary from ListExports contains the expected
# fields: ExportArn, ExportStatus, ExportType.
def test_list_exports_summary_fields(test_table_s, s3):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)

    with new_s3_bucket(s3) as bucket:
        resp = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket,
        )
        export_arn = resp['ExportDescription']['ExportArn']
        wait_for_export(client, export_arn)

        for summary in iterate_over_exports(client, table_arn):
            if summary['ExportArn'] == export_arn:
                assert 'ExportArn' in summary
                assert 'ExportStatus' in summary
                assert summary['ExportStatus'] == 'COMPLETED'
                assert 'ExportType' in summary
                assert summary['ExportType'] == 'FULL_EXPORT'
                break
        else:
            pytest.fail(f"Export {export_arn} not found in ListExports for table {table_arn}")


# Test that ExportTableToPointInTime accepts valid parameters.
# The bucket name below is not a bucket of the test. On AWS, it can belong to a different user, so
# this test is `scylla_only`. Scylla does not check the bucket when it accepts the request.
def test_export_table_basic(test_table_s_for_export_only, scylla_only, s3):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    client_token = random_string(20)

    response = client.export_table_to_point_in_time(
        TableArn=table_arn,
        S3Bucket='my-test-bucket',
        S3Prefix='exports/test',
        ExportFormat='DYNAMODB_JSON',
        ClientToken=client_token,
    )

    assert 'ExportDescription' in response
    export_desc = response['ExportDescription']
    assert export_desc['ExportStatus'] == 'IN_PROGRESS'
    assert export_desc['S3Bucket'] == 'my-test-bucket'
    assert export_desc['S3Prefix'] == 'exports/test'
    assert export_desc['ExportFormat'] == 'DYNAMODB_JSON'
    assert export_desc['ClientToken'] == client_token
    assert export_desc['TableArn'] == table_arn
    # The bucket does not exist, so the export fails. Wait for it, so that it does not hold a
    # slot of its shard while later tests run.
    wait_for_exports(client, export_desc['ExportArn'])


# Test that without an S3 endpoint in object_storage_endpoints, Scylla refuses every export
# request before it writes anything. This test runs only if Scylla has no endpoint, which is the
# default mode of test/alternator/run (without the "--s3" option). test.py always configures one
# endpoint.
def test_export_table_refused_without_s3_endpoint(dynamodb, test_table_s_for_export_only, scylla_only):
    if json.loads(scylla_config_read(dynamodb, 'object_storage_endpoints') or '{}'):
        skip_env('Scylla has an object storage endpoint')
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    token = random_string(20)
    for _ in range(2):
        # The refused request writes nothing, so the token stays free. Scylla refuses the second
        # request with the same token in the same way.
        with pytest.raises(ClientError, match='ValidationException.*exactly one S3 endpoint'):
            client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket='my-test-bucket', ClientToken=token)


# Test that ExportTableToPointInTime echoes ExportType only when the request carried one. The
# bucket does not exist, so on DynamoDB the export fails by itself without writing anything.
def test_export_table_export_type_echoed_only_when_requested(test_table_s_for_export_only, s3):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)

    desc = client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name())['ExportDescription']
    assert 'ExportType' not in desc
    first_export_arn = desc['ExportArn']

    desc = client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name(),
                                                ExportType='FULL_EXPORT')['ExportDescription']
    assert desc['ExportType'] == 'FULL_EXPORT'
    # A running export holds a slot of its shard, which a later test can need.
    if not is_aws(client):
        wait_for_exports(client, first_export_arn, desc['ExportArn'])


# Test that non-DYNAMODB_JSON format (ION) is rejected.
def test_export_table_unsupported_format_ion(test_table_s_for_export_only, scylla_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)

    with pytest.raises(ClientError, match='ValidationException.*[eE]xportFormat'):
        client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket='my-bucket',
            ExportFormat='ION',
        )


# Test that call to UpdateContinuousBackups is rejected.
def test_update_continuous_backups_rejected(test_table_s_for_export_only, scylla_only):
    client = test_table_s_for_export_only.meta.client

    with pytest.raises(ClientError, match='UnknownOperationException.*UpdateContinuousBackups'):
        client.update_continuous_backups(
            TableName=test_table_s_for_export_only.name,
            PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True}
        )


# Test that incremental export is rejected.
def test_export_table_unsupported_incremental(test_table_s_for_export_only, scylla_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)

    with pytest.raises(ClientError, match='ValidationException.*[eE]xportType'):
        client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket='my-bucket',
            ExportType='INCREMENTAL_EXPORT',
        )


# Test that IncrementalExportSpecification is rejected.
def test_export_table_unsupported_incremental_spec(test_table_s_for_export_only, scylla_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)

    with pytest.raises(ClientError, match='ValidationException.*[iI]ncrementalExportSpecification'):
        client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket='my-bucket',
            IncrementalExportSpecification={
                'ExportFromTime': int(time.time()) - 3600,
                'ExportToTime': int(time.time()),
                'ExportViewType': 'NEW_IMAGE',
            },
        )


@pytest.mark.parametrize('unsupported_parameter, value', [
    ('S3BucketOwner', '123456789012'),
    ('S3SseAlgorithm', 'AES256'),
    ('S3SseKmsKeyId', 'test-key-id'),
])
def test_export_table_unsupported_s3_options(test_table_s_for_export_only, scylla_only, unsupported_parameter, value):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)

    with pytest.raises(ClientError, match=f'ValidationException.*{unsupported_parameter}'):
        client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket='my-bucket',
            **{unsupported_parameter: value},
        )


# Test that FilterSpecification is rejected. DynamoDB applies it to the exported items, Alternator
# exports all the items. The botocore version of the tests does not know this new parameter, so the
# request is written out.
def test_export_table_filter_specification(dynamodb, test_table_s_for_export_only, scylla_only):
    payload = json.dumps({'TableArn': get_table_arn(test_table_s_for_export_only),
                          'S3Bucket': 'my-bucket',
                          'FilterSpecification': {'FilterExpression': 'attribute_exists(p)'}})
    with pytest.raises(ManualRequestError, match='ValidationException.*FilterSpecification'):
        manual_request(dynamodb, 'ExportTableToPointInTime', payload)


# Test that ExportTime close to now is accepted, and reported rounded to the nearest millisecond, as
# DynamoDB does. Scylla truncates its current time to the millisecond, so the rounded ExportTime of
# "now" can be 1 ms after it. botocore before 1.43.93 sends an ExportTime in whole seconds, so the
# request is written out here. The bucket does not exist, so on DynamoDB the export fails by itself
# without writing anything.
@pytest.mark.parametrize('now', [False, True], ids=['before_now', 'now'])
def test_export_table_export_time_now(dynamodb, test_table_s_for_export_only, s3, now):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    # DynamoDB exports only from its point-in-time recovery window, which can start after the
    # fixture sees recovery enabled. Alternator reports no such window.
    pitr = client.describe_continuous_backups(TableName=test_table_s_for_export_only.name)['ContinuousBackupsDescription']
    earliest = pitr['PointInTimeRecoveryDescription'].get('EarliestRestorableDateTime')
    second = max(int(time.time()) - 1, int(earliest.timestamp()) + 1 if earliest else 0)
    time.sleep(max(0, second + 1 - time.time()))
    export_time = time.time() if now else second + 0.1236
    payload = json.dumps({'TableArn': table_arn, 'S3Bucket': unique_bucket_name(), 'ExportTime': export_time,
                          'ClientToken': str(uuid.uuid4())})
    response = manual_request(dynamodb, 'ExportTableToPointInTime', payload)
    # The reported time is a whole millisecond, at most half a millisecond from export_time. At a
    # tie, the server and round() can choose different neighbours, so do not compare with round().
    reported = response['ExportDescription']['ExportTime']
    assert reported * 1000 == pytest.approx(round(reported * 1000), abs=1e-3)
    assert abs(reported - export_time) <= 0.0005 + 1e-6
    # A running export holds a slot of its shard, which a later test can need.
    if not is_aws(client):
        wait_for_export(client, response['ExportDescription']['ExportArn'])


# Test that an ExportTime out of the last 5 minutes is refused: a time more than 5 minutes before
# now, a time in the future, and a time after 9999-12-31T23:59:59Z, which is refused before its
# conversion to milliseconds. The time in the future is only 10 seconds ahead, inside the 5 minutes
# around now which Scylla once accepted. DynamoDB also refuses a time in the future, and it accepts
# an earlier time of its point-in-time recovery window. boto3 cannot send the last time, so the
# requests are written out. They have a ClientToken, because the 5-minute check comes after the
# check of it.
@pytest.mark.parametrize('export_time, also_on_aws', [
    (lambda now: now - 5 * 60 - 1, False),
    (lambda now: now + 10, True),
    (lambda now: 1e300, False),
], ids=['before_5_minutes', 'future', 'after_year_9999'])
def test_export_table_invalid_export_time(dynamodb, test_table_s_for_export_only, export_time, also_on_aws):
    if not also_on_aws and is_aws(dynamodb):
        skip_env('Scylla-only feature not supported by AWS')
    payload = json.dumps({'TableArn': get_table_arn(test_table_s_for_export_only), 'S3Bucket': 'my-bucket',
                          'ExportTime': export_time(int(time.time())), 'ClientToken': str(uuid.uuid4())})
    with pytest.raises(ManualRequestError, match='InvalidExportTimeException.*Export ?Time'):
        manual_request(dynamodb, 'ExportTableToPointInTime', payload)


# ---------------------------------------------------------------------------
# DescribeExport and ListExports tests driven from the export metadata table
# ---------------------------------------------------------------------------
# The tests below write rows to system_distributed.alternator_export_to_s3_exports over CQL, and
# check how DescribeExport and ListExports report them. A real export cannot make these rows on
# request: a status that DynamoDB does not have (FAILING), rows with known values in all columns,
# and corrupt rows. They run only on Scylla, because they use Alternator internal tables.

# An export ARN in the shape ExportTableToPointInTime hands out, for an export nobody started.
def unstarted_export_arn(table_arn):
    return f'{table_arn}/export/{unknown_export_id()}'


# The columns every export row carries from the moment the export is accepted, whatever state the
# export goes on to reach. The sub-second parts are halves and quarters of a second so that they
# survive the trip through a double exactly.
def accepted_export_row(table_arn, **extra_request_fields):
    return {
        'client_token': random_string(20),
        'request': json.dumps({'TableArn': table_arn, 'S3Bucket': 'my-bucket'} | extra_request_fields),
        'export_status': 'IN_PROGRESS',
        'table_id': uuid.uuid4(),
        'export_time': datetime.datetime(2026, 9, 20, 12, 0, 0, 500000, tzinfo=datetime.timezone.utc),  # 2026-09-20 12:00:00.500 UTC
        'accepted_at': datetime.datetime(2026, 9, 20, 12, 0, 1, 250000, tzinfo=datetime.timezone.utc),  # 2026-09-20 12:00:01.250 UTC
    }


# These tests run on a single node, so use CL=ONE
@contextmanager
def export_metadata(cql, export_arn, columns):
    names = ', '.join(['export_arn', *columns])
    placeholders = ', '.join(['%s'] * (1 + len(columns)))
    execute_at_cl_one(cql,
        f"INSERT INTO system_distributed.alternator_export_to_s3_exports ({names}) VALUES ({placeholders})", [export_arn, *columns.values()])
    try:
        yield export_arn
    finally:
        execute_at_cl_one(cql,
            "DELETE FROM system_distributed.alternator_export_to_s3_exports WHERE export_arn = %s", [export_arn])


# Writes the ClientToken row of an export, as the request of that export writes it, and removes the
# row on exit. The row makes a later request with this ClientToken a retry of that export.
@contextmanager
def client_token_metadata(cql, client_token, export_arn, request):
    execute_at_cl_one(cql,
        "INSERT INTO system_distributed.alternator_export_to_s3_client_tokens (client_token, export_arn, request) "
        "VALUES (%s, %s, %s)", [client_token, export_arn, request])
    try:
        yield client_token
    finally:
        execute_at_cl_one(cql,
            "DELETE FROM system_distributed.alternator_export_to_s3_client_tokens WHERE client_token = %s", [client_token])


# A private table for the ListExports tests below. Other tests start real exports of
# test_table_s_for_export_only, so ListExports of that table can show more rows.
@pytest.fixture
def table_for_listing(dynamodb):
    with new_table_s(dynamodb) as table:
        yield table


# When the finished exports below finished.
COMPLETED_AT = datetime.datetime(2026, 9, 20, 12, 5, 0, 750000, tzinfo=datetime.timezone.utc)  # 2026-09-20 12:05:00.750 UTC

# The fields of an ExportDescription which not every export has: the request fields a request may
# omit, and what a finished export produced.
OPTIONAL_EXPORT_DESCRIPTION_FIELDS = ['S3Prefix', 'ExportType', 'ExportManifest', 'ItemCount', 'BilledSizeBytes',
                                      'EndTime', 'FailureCode', 'FailureMessage']


# Test that DescribeExport shows an export correctly in each state that an export can be in:
# accepted and not finished, completed, and failed.
#
# Each parameter set is one export. The test writes the row of that export to the export metadata
# table. Then it calls DescribeExport and compares the ExportDescription with the expected values.
# The parameters are:
# - request_fields: the fields to add to the stored ExportTableToPointInTime request, for example
#   S3Prefix. DescribeExport copies these fields from the stored request.
# - columns: the columns to add to the row or to replace in it, for example export_status. These
#   columns hold the state of the export and the results of a finished export.
# - status: the ExportStatus that DescribeExport must show.
# - optional_fields: the optional fields that the ExportDescription must have, with their values.
#   The ExportDescription must not have other optional fields.
#
# For each export, the test also checks the fields that all ExportDescriptions have. DynamoDB has
# only three statuses: IN_PROGRESS, COMPLETED and FAILED. DescribeExport must show all other stored
# statuses, for example FAILING, as IN_PROGRESS.
@pytest.mark.parametrize('request_fields, columns, status, optional_fields', [
    pytest.param({}, {}, 'IN_PROGRESS', {}, id='in_progress'),
    pytest.param({}, {'export_status': 'FAILING'}, 'IN_PROGRESS', {}, id='failing'),
    pytest.param({'S3Prefix': 'exports/test', 'ExportType': 'FULL_EXPORT'}, {
        'export_status': 'COMPLETED',
        'export_manifest': 'AWSDynamoDB/01695353076000-06e2188f/manifest-files.json',
        'item_count': 17,
        'billed_size_bytes': 4096,
        'completed_at': COMPLETED_AT,
    }, 'COMPLETED', {
        'S3Prefix': 'exports/test',
        'ExportType': 'FULL_EXPORT',
        'ExportManifest': 'AWSDynamoDB/01695353076000-06e2188f/manifest-files.json',
        'ItemCount': 17,
        'BilledSizeBytes': 4096,
        'EndTime': COMPLETED_AT,
    }, id='completed'),
    pytest.param({}, {
        'export_status': 'FAILED',
        'failure_code': 'InternalServerError',
        'failure_message': 'the export could not be written',
        'completed_at': COMPLETED_AT,
    }, 'FAILED', {
        'FailureCode': 'InternalServerError',
        'FailureMessage': 'the export could not be written',
        'EndTime': COMPLETED_AT,
    }, id='failed'),
])
def test_describe_export_states(test_table_s_for_export_only, cql, request_fields, columns, status, optional_fields):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    export_arn = unstarted_export_arn(table_arn)
    row = accepted_export_row(table_arn, **request_fields) | columns
    with export_metadata(cql, export_arn, row):
        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
    assert desc['ExportArn'] == export_arn
    assert desc['ExportStatus'] == status
    assert desc['TableArn'] == table_arn
    assert desc['TableId'] == str(row['table_id'])
    assert desc['ClientToken'] == row['client_token']
    assert desc['S3Bucket'] == 'my-bucket'
    # No request names a format, so the default it was accepted with is reported.
    assert desc['ExportFormat'] == 'DYNAMODB_JSON'
    assert desc['ExportTime'] == row['export_time']
    assert desc['StartTime'] == row['accepted_at']
    assert {field: desc[field] for field in OPTIONAL_EXPORT_DESCRIPTION_FIELDS if field in desc} == optional_fields


# Test that DescribeExport answers a corrupt export row - one missing a column every export has, or
# one whose request cannot be read back - with InternalServerError. The node must stay up, and
# test.py runs it with --abort-on-internal-error, so an error reported with on_internal_error()
# would fail this test by taking the node down.
@pytest.mark.parametrize('corrupt', [
    pytest.param(lambda row: row.pop('request'), id='missing_column'),
    pytest.param(lambda row: row.update(request='not json'), id='request_not_json'),
    pytest.param(lambda row: row.update(request=json.dumps({'S3Bucket': 'my-bucket'})), id='request_without_table_arn'),
])
def test_describe_export_corrupt_row(test_table_s_for_export_only, cql, corrupt):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    export_arn = unstarted_export_arn(table_arn)
    row = accepted_export_row(table_arn)
    corrupt(row)
    with export_metadata(cql, export_arn, row):
        with pytest.raises(ClientError, match='InternalServerError'):
            client.describe_export(ExportArn=export_arn)


# Test that DescribeExport still describes an export after the table it was taken from has been
# deleted.
def test_describe_export_table_deleted(dynamodb, cql):
    with new_table_s(dynamodb) as table:
        client = table.meta.client
        table_arn = get_table_arn(table)
        export_arn = unstarted_export_arn(table_arn)
    row = accepted_export_row(table_arn)
    with export_metadata(cql, export_arn, row):
        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
    assert desc['ExportArn'] == export_arn
    assert desc['TableArn'] == table_arn
    assert desc['TableId'] == str(row['table_id'])


# Test that ListExports with a TableArn lists only the exports of that table, in ExportArn
# descending order. Each ExportSummary has the ExportArn, the ExportStatus (IN_PROGRESS for a stored
# status that DynamoDB does not have), and the ExportType of the request (FULL_EXPORT if the request
# has no ExportType). Without TableArn, ListExports also lists the export of the other table, and
# paging one export at a time keeps the ExportArn descending order across the two tables.
# The request with INCREMENTAL_EXPORT, which Alternator does not accept, shows that ListExports
# copies ExportType from the request instead of reporting the default.
def test_list_exports_summaries(table_for_listing, test_table_s, cql):
    client = table_for_listing.meta.client
    table_arn = get_table_arn(table_for_listing)
    other_table_arn = get_table_arn(test_table_s)
    # export ARN -> (the stored row, the fields of the expected ExportSummary)
    rows = {
        unstarted_export_arn(table_arn): (accepted_export_row(table_arn, ExportType='INCREMENTAL_EXPORT') | {'export_status': 'COMPLETED'},
                                                  {'ExportStatus': 'COMPLETED', 'ExportType': 'INCREMENTAL_EXPORT'}),
        unstarted_export_arn(table_arn): (accepted_export_row(table_arn) | {'export_status': 'FAILED'},
                                                  {'ExportStatus': 'FAILED', 'ExportType': 'FULL_EXPORT'}),
        unstarted_export_arn(table_arn): (accepted_export_row(table_arn),
                                                  {'ExportStatus': 'IN_PROGRESS', 'ExportType': 'FULL_EXPORT'}),
        unstarted_export_arn(table_arn): (accepted_export_row(table_arn) | {'export_status': 'NOT_STARTED'},
                                                  {'ExportStatus': 'IN_PROGRESS', 'ExportType': 'FULL_EXPORT'}),
    }
    other_arn = unstarted_export_arn(other_table_arn)
    # ensure all export_metadata - originated objects are deleted afterwards, with what their finally: provides
    with ExitStack() as seeded:
        for export_arn, (row, _) in rows.items():
            seeded.enter_context(export_metadata(cql, export_arn, row))
        seeded.enter_context(export_metadata(cql, other_arn, accepted_export_row(other_table_arn)))
        summaries = client.list_exports(TableArn=table_arn)['ExportSummaries']
        unfiltered = [summary['ExportArn'] for summary in iterate_over_exports(client, max_results=1)]
    # The filtered listing has exactly this table's exports, in ExportArn descending order, each with its expected fields.
    assert summaries == [{'ExportArn': export_arn} | rows[export_arn][1] for export_arn in sorted(rows, reverse=True)]
    # The unfiltered listing has all five exports, the other table's too, possibly among other exports.
    assert set(rows) | {other_arn} <= set(unfiltered)
    assert unfiltered == sorted(set(unfiltered), reverse=True)


# Test that ListExports pages through a table's exports MaxResults at a time, handing out a
# NextToken with every page but the last, and no NextToken when the exports fit the page exactly.
def test_list_exports_paging(table_for_listing, cql):
    client = table_for_listing.meta.client
    table_arn = get_table_arn(table_for_listing)
    arns = sorted((unstarted_export_arn(table_arn) for _ in range(5)), reverse=True)
    # ensure all export_metadata - originated objects are deleted afterwards, with what their finally: provides
    with ExitStack() as seeded:
        for export_arn in arns:
            seeded.enter_context(export_metadata(cql, export_arn, accepted_export_row(table_arn)))
        pages = []
        kwargs = {'TableArn': table_arn, 'MaxResults': 2}
        # Request pages until a response has no NextToken, but at most len(arns) pages: more pages
        # than exports means that the paging does not end.
        for _ in range(len(arns)):
            response = client.list_exports(**kwargs)
            pages.append([summary['ExportArn'] for summary in response['ExportSummaries']])
            if 'NextToken' not in response:
                break
            kwargs['NextToken'] = response['NextToken']
        else:  # len(arns) pages, and the last one still had a NextToken
            pytest.fail(f'ListExports keeps handing out a NextToken: {pages}')
        exact_fit = client.list_exports(TableArn=table_arn, MaxResults=len(arns))
    assert pages == [arns[0:2], arns[2:4], arns[4:]]
    assert [summary['ExportArn'] for summary in exact_fit['ExportSummaries']] == arns
    assert 'NextToken' not in exact_fit


# Test that ListExports filtered by a table which has been deleted reports no ExportSummaries at
# all, as DynamoDB does (test_export_start_and_delete_table), while the export the table left
# behind is still listed without the filter.
def test_list_exports_table_deleted(dynamodb, cql):
    # ensure all export_metadata - originated objects are deleted afterwards, with what their finally: provides
    with ExitStack() as seeded:
        with new_table_s(dynamodb) as table:
            client = table.meta.client
            table_arn = get_table_arn(table)
            export_arn = unstarted_export_arn(table_arn)
            seeded.enter_context(export_metadata(cql, export_arn, accepted_export_row(table_arn)))
            # Sanity check: the export is listed while its table exists.
            assert [summary['ExportArn'] for summary in client.list_exports(TableArn=table_arn)['ExportSummaries']] == [export_arn]
        assert 'ExportSummaries' not in client.list_exports(TableArn=table_arn)
        assert export_arn in [summary['ExportArn'] for summary in iterate_over_exports(client)]


# Test that ListExports leaves out a corrupt export row - one missing a column every export has, or
# one whose ARN or request cannot be read back - and still lists the table's other exports.
@pytest.mark.parametrize('make_arn, columns', [
    pytest.param(lambda arn: arn, {'request': None}, id='missing_column'),
    pytest.param(lambda arn: arn, {'request': 'not json'}, id='request_not_json'),
    pytest.param(lambda arn: arn.rsplit('/', 1)[0] + '/', {}, id='arn_without_export_id'),
])
def test_list_exports_corrupt_row(table_for_listing, cql, make_arn, columns):
    client = table_for_listing.meta.client
    table_arn = get_table_arn(table_for_listing)
    export_arn = unstarted_export_arn(table_arn)
    corrupt_arn = make_arn(unstarted_export_arn(table_arn))
    with export_metadata(cql, export_arn, accepted_export_row(table_arn)), \
         export_metadata(cql, corrupt_arn, accepted_export_row(table_arn) | columns):
        summaries = client.list_exports(TableArn=table_arn)['ExportSummaries']
    assert [summary['ExportArn'] for summary in summaries] == [export_arn]


# ---------------------------------------------------------------------------
# ExportTableToPointInTime tests driven from the export metadata table
# ---------------------------------------------------------------------------

# Test that the 5-minute window of ExportTime applies only to a new export. A retry repeats the
# ExportTime of the original request, which gets older with time, so the server checks the window
# after the ClientToken lookup. A test cannot wait 10 minutes for such a retry. Thus it writes the
# rows of an export with an ExportTime of 10 minutes ago with CQL.
def test_export_table_old_export_time_of_retry(cql, scylla_only, test_table_s_for_export_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    # boto3 sends an ExportTime in whole seconds, so the stored request must also have whole
    # seconds. A retry with a different request gets ExportConflictException.
    export_time = int(time.time()) - 600
    request = {'TableArn': table_arn, 'S3Bucket': 'my-bucket', 'ExportTime': export_time}
    row = accepted_export_row(table_arn, ExportTime=export_time) | {
        'export_time': datetime.datetime.fromtimestamp(export_time, datetime.timezone.utc)}
    export_arn = unstarted_export_arn(table_arn)
    with export_metadata(cql, export_arn, row), \
         client_token_metadata(cql, row['client_token'], export_arn, row['request']):
        # The retry gets its export, because the server does not check its ExportTime again.
        desc = client.export_table_to_point_in_time(ClientToken=row['client_token'], **request)['ExportDescription']
        assert desc['ExportArn'] == export_arn
        assert desc['ExportTime'] == row['export_time']
        # A new ClientToken with the same ExportTime gets InvalidExportTimeException.
        with pytest.raises(ClientError, match='InvalidExportTimeException.*Export ?Time'):
            client.export_table_to_point_in_time(ClientToken=str(uuid.uuid4()), **request)


# ---------------------------------------------------------------------------
# Error injection tests
# ---------------------------------------------------------------------------

# Test that a failure in the background export fiber makes the export FAILED,
# that DescribeExport reports the failure, and that the export cleans up: it
# does not leave the multipart upload of the data file open (the data already
# uploaded to S3 can stay). The scan fails after the upload was started.
def test_export_error_injection_fails_export(dynamodb, scylla_only, rest_api, s3):
    injection = 'alternator_export_to_s3_in_item_handler'
    # The sink of the data file starts the multipart upload with the first full
    # part of 5 MiB of compressed data. The items hold random bytes, which do not
    # compress, so the items before the pause are more than one part.
    item_count = 25
    item_size = 350 * 1024
    pause_after_items = 20
    with new_table_s(dynamodb) as table:
        with table.batch_writer() as batch:
            for i in range(item_count):
                batch.put_item(Item={'p': f'item{i}', 'v': os.urandom(item_size)})
        client = table.meta.client
        table_arn = get_table_arn(table)

        with new_s3_bucket(s3) as bucket:
            with scylla_inject_error(rest_api, EXPORT_PAUSE_INJECTION, one_shot=False,
                                     parameters={'pause_after_items': pause_after_items}):
                response = client.export_table_to_point_in_time(
                    TableArn=table_arn,
                    S3Bucket=bucket,
                )
                export_arn = response['ExportDescription']['ExportArn']
                # The injection enters for each item, and it stops the fiber at the item
                # after the first `pause_after_items` items.
                scylla_wait_for_injection_enters(rest_api, EXPORT_PAUSE_INJECTION, pause_after_items + 1)
                uploads = s3.list_multipart_uploads(Bucket=bucket).get('Uploads', [])
                assert len(uploads) == 1, uploads
                # The item handler checks the failure injection before the pause, so the
                # stopped item continues, and the next item fails the scan.
                with scylla_inject_error(rest_api, injection, one_shot=False):
                    scylla_injection_message(rest_api, EXPORT_PAUSE_INJECTION)
                    desc = wait_for_export(client, export_arn)
            assert desc['ExportStatus'] == 'FAILED'
            assert desc['FailureCode'] == 'Exception'
            assert f'injected failure {injection}' in desc['FailureMessage']
            # A finished export has an end time.
            assert 'EndTime' in desc

            response = s3.list_objects_v2(Bucket=bucket)
            keys = [obj['Key'] for obj in response.get('Contents', [])]
            assert not [k for k in keys if 'manifest' in k], keys
            # After a failed scan, the export completes the upload of the data file.
            assert [k for k in keys if '/data/' in k], keys
            # A failed export must not leave a multipart upload (the listing above does not
            # show it, but it is stored and paid for).
            uploads = s3.list_multipart_uploads(Bucket=bucket).get('Uploads', [])
            assert not uploads, uploads

            assert_listed_with_status(client, table_arn, export_arn, 'FAILED')


# Test that a request which fails after it reserved its ClientToken, before the export fiber
# starts, answers with a FAILED export. The request writes FAILED to the export row, or inserts the
# FAILED row if there is none. A retry with the same ClientToken reports the same FAILED export. If
# the token named another export, or the export row stayed IN_PROGRESS, the retry would show it.
# The cases:
# - after_client_token_insertion: the request fails before it inserts the export row.
# - after_client_token_conflict: the token insert returns "not applied" with our own row, as a
#   contended CAS can, and the request fails on that path.
# - export_row_insert_overloaded: the coordinator of the export row insert is overloaded. The
#   answer is the FAILED export, not RequestLimitExceeded, because an SDK retries that error with
#   the same ClientToken, and the retry must get the same answer.
# - after_export_row_insertion: the request fails after it inserted the export row.
# - final_write_update_not_applied: as above, and the conditional update of the FAILED write misses
#   the row. This happens if the insert of the row timed out after only a minority of the replicas
#   accepted it: the Paxos round of the update may not see the row, and the Paxos round of the
#   insert which follows completes it. Without a second update, the row stays IN_PROGRESS.
@pytest.mark.parametrize('injections, failing', [
    (['after_client_token_insertion'], 'after_client_token_insertion'),
    (['client_token_insert_not_applied', 'after_client_token_conflict'], 'after_client_token_conflict'),
    (['export_row_insert_overloaded'], 'export_row_insert_overloaded'),
    (['after_export_row_insertion'], 'after_export_row_insertion'),
    (['after_export_row_insertion', 'final_write_update_not_applied'], 'after_export_row_insertion'),
], ids=['after_client_token_insertion', 'after_client_token_conflict', 'export_row_insert_overloaded',
        'after_export_row_insertion', 'final_write_update_not_applied'])
def test_export_error_injection_request_fails(cql, scylla_only, rest_api, test_table_s, s3, injections, failing):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    request = {'TableArn': table_arn, 'ClientToken': str(uuid.uuid4())}

    with new_s3_bucket(s3) as bucket:
        request['S3Bucket'] = bucket
        with ExitStack() as enabled:
            for injection in injections:
                # final_write_update_not_applied is not one-shot: the count of a one-shot injection
                # is gone when it is entered. The write checks it only before its first update, so
                # the second update still applies.
                enabled.enter_context(scylla_inject_error(rest_api, f'alternator_export_to_s3_{injection}',
                                                          one_shot=injection != 'final_write_update_not_applied'))
            desc = client.export_table_to_point_in_time(**request)['ExportDescription']
            if 'final_write_update_not_applied' in injections:
                # The update missed the row, so the write reached the second update.
                assert scylla_injection_enter_count(rest_api, 'alternator_export_to_s3_final_write_update_not_applied') >= 1
        # The export did not start, so the response is not IN_PROGRESS.
        assert (desc['ExportStatus'], desc['FailureCode'], desc['ClientToken']) == ('FAILED', 'Exception', request['ClientToken'])
        assert f'injected failure alternator_export_to_s3_{failing}' in desc['FailureMessage']
        assert 'EndTime' in desc

        again = client.export_table_to_point_in_time(**request)['ExportDescription']
        assert (again['ExportArn'], again['ExportStatus']) == (desc['ExportArn'], 'FAILED')
        assert client.describe_export(ExportArn=desc['ExportArn'])['ExportDescription']['ExportStatus'] == 'FAILED'
        assert_listed_with_status(client, table_arn, desc['ExportArn'], 'FAILED')
        # Each write of a FAILED row sets the TTL.
        assert_export_row_expires(cql, desc['ExportArn'])
        # The ClientToken is reserved, so different parameters cause a conflict.
        with pytest.raises(ClientError, match='ExportConflictException.*Duplicate request detected'):
            client.export_table_to_point_in_time(**request, S3Prefix='prefix')

        # Nothing was exported: only the export fiber writes to the bucket, and it did not start.
        # The listing of the objects does not show multipart uploads, so check them separately.
        assert not s3.list_objects_v2(Bucket=bucket).get('Contents')
        assert not s3.list_multipart_uploads(Bucket=bucket).get('Uploads')


# Test that an exception which escapes run_export() (e.g. bad_alloc) does not leave the export
# IN_PROGRESS. The garbage collector does not take the rows of a running node, so export_fiber(),
# which runs it, writes FAILED. Its message is fixed: a message from a bad_alloc could fail too.
def test_export_error_injection_unexpected_exception(scylla_only, rest_api, test_table_s, s3):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)

    with new_s3_bucket(s3) as bucket:
        with scylla_inject_error(rest_api, 'alternator_export_to_s3_unexpected_exception', one_shot=True):
            export_arn = client.export_table_to_point_in_time(
                TableArn=table_arn,
                S3Bucket=bucket,
            )['ExportDescription']['ExportArn']
            desc = wait_for_export(client, export_arn)
        assert desc['ExportStatus'] == 'FAILED', desc
        assert desc['FailureCode'] == 'Exception', desc
        assert desc['FailureMessage'] == 'Unknown error', desc
        assert_listed_with_status(client, table_arn, export_arn, 'FAILED')


# Test that the client gets the error, not a FAILED export, if the write of the FAILED export row
# fails too. A retry with the same ClientToken would not find that FAILED export: a background fiber
# repeats the write, and until then the retry gets IN_PROGRESS. After the write, retries with the
# same ClientToken report the FAILED export.
def test_export_error_injection_failed_row_not_stored(scylla_only, rest_api, test_table_s, s3):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    request = {'TableArn': table_arn, 'ClientToken': str(uuid.uuid4())}

    with new_s3_bucket(s3) as bucket:
        request['S3Bucket'] = bucket
        with scylla_inject_error(rest_api, 'alternator_export_to_s3_after_client_token_insertion', one_shot=True), \
             scylla_inject_error(rest_api, 'alternator_export_to_s3_final_write', one_shot=True):
            with pytest.raises(ClientError, match='InternalServerError'):
                client.export_table_to_point_in_time(**request)
        # The background fiber writes the FAILED row at once, but a retry can come first. Until
        # then the export row does not exist, so repeat the request, not DescribeExport.
        deadline = time.time() + 60
        while (desc := client.export_table_to_point_in_time(**request)['ExportDescription'])['ExportStatus'] == 'IN_PROGRESS':
            assert time.time() < deadline, desc
            time.sleep(0.1)
        assert desc['ExportStatus'] == 'FAILED', desc
        again = client.export_table_to_point_in_time(**request)['ExportDescription']
        assert (again['ExportArn'], again['ExportStatus']) == (desc['ExportArn'], 'FAILED')


# Test that a ClientToken insert which fails with an unavailable error writes nothing.
def test_export_error_injection_client_token_insert_unavailable(cql, scylla_only, rest_api, test_table_s, s3):
    injection = 'alternator_export_to_s3_client_token_insert_unavailable'
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    token = str(uuid.uuid4())

    with new_s3_bucket(s3) as bucket:
        request = {'TableArn': table_arn, 'S3Bucket': bucket, 'ClientToken': token}
        with scylla_inject_error(rest_api, injection, one_shot=True):
            with pytest.raises(ClientError, match=f'InternalServerError.*{injection}'):
                client.export_table_to_point_in_time(**request)
        assert not list(execute_at_cl_one(cql,
            "SELECT export_arn FROM system_distributed.alternator_export_to_s3_client_tokens WHERE client_token = %s", [token]))
        assert not list(execute_at_cl_one(cql,
            "SELECT export_arn FROM system_distributed.alternator_export_to_s3_exports WHERE client_token = %s ALLOW FILTERING", [token]))

        # The token is free, so the retry starts the export.
        desc = client.export_table_to_point_in_time(**request)['ExportDescription']
        assert desc['ExportStatus'] == 'IN_PROGRESS'
        assert wait_for_export(client, desc['ExportArn'])['ExportStatus'] == 'COMPLETED'


# Test that a ClientToken insert which times out without applying fails the request with the error,
# not with a FAILED export: the token does not identify that export, so a retry starts a new one.
# The FAILED export row is still written, for the case that the insert applies later.
def test_export_error_injection_client_token_insert_timeout(cql, scylla_only, rest_api, test_table_s, s3):
    injection = 'alternator_export_to_s3_client_token_insert_timeout'
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    token = str(uuid.uuid4())

    with new_s3_bucket(s3) as bucket:
        request = {'TableArn': table_arn, 'S3Bucket': bucket, 'ClientToken': token}
        failed_export_arns = []
        try:
            with scylla_inject_error(rest_api, injection, one_shot=True):
                with pytest.raises(ClientError, match=f'InternalServerError.*{injection}'):
                    client.export_table_to_point_in_time(**request)
            assert not list(execute_at_cl_one(cql,
                "SELECT export_arn FROM system_distributed.alternator_export_to_s3_client_tokens WHERE client_token = %s", [token]))
            failed_export_arns = [row.export_arn for row in execute_at_cl_one(cql,
                "SELECT export_arn FROM system_distributed.alternator_export_to_s3_exports WHERE client_token = %s ALLOW FILTERING", [token])]
            assert len(failed_export_arns) == 1
            failed = client.describe_export(ExportArn=failed_export_arns[0])['ExportDescription']
            assert failed['ExportStatus'] == 'FAILED'
            assert failed['FailureCode'] == 'Exception'
            assert f'injected failure {injection}' in failed['FailureMessage']

            # The token is free, so the retry starts a new export.
            desc = client.export_table_to_point_in_time(**request)['ExportDescription']
            assert desc['ExportStatus'] == 'IN_PROGRESS'
            assert desc['ExportArn'] != failed_export_arns[0]
            assert wait_for_export(client, desc['ExportArn'])['ExportStatus'] == 'COMPLETED'
        finally:
            for export_arn in failed_export_arns:
                execute_at_cl_one(cql,
                    "DELETE FROM system_distributed.alternator_export_to_s3_exports WHERE export_arn = %s", [export_arn])


# Test that the export starts if the export row insert returns "not applied" but applied (this
# can occur with a contended CAS). The row is ours. If we do not start the export, the row stays
# IN_PROGRESS.
def test_export_error_injection_export_row_insert_not_applied(scylla_only, rest_api, test_table_s, s3):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)

    with new_s3_bucket(s3) as bucket:
        injection = 'alternator_export_to_s3_export_row_insert_not_applied'
        # Not one-shot: the count of a one-shot injection is gone when it is entered. The request
        # checks the injection once.
        with scylla_inject_error(rest_api, injection, one_shot=False):
            desc = client.export_table_to_point_in_time(
                TableArn=table_arn,
                S3Bucket=bucket,
            )['ExportDescription']
            assert scylla_injection_enter_count(rest_api, injection) >= 1
        assert desc['ExportStatus'] == 'IN_PROGRESS'

        export_arn = desc['ExportArn']
        final = wait_for_export(client, export_arn)
        assert final['ExportStatus'] == 'COMPLETED'
        assert 'ExportManifest' in final

        assert_listed_with_status(client, table_arn, export_arn, 'COMPLETED')


# Yields a list, and appends to it the shard which served the ExportTableToPointInTime request sent
# in the context (if the context exits without an exception). It uses the per-shard count of the
# requests, which the request increases first, also if it is refused. Tests run one at a time, so
# no other request changes the count.
@contextmanager
def export_request_shard(metrics):
    num_shards = scylla_shard_count(metrics)
    def counts():
        the_metrics = get_metrics(metrics)
        return [get_metric(metrics, 'scylla_alternator_operation', {'op': 'ExportTableToPointInTime', 'shard': str(shard)}, the_metrics)
                for shard in range(num_shards)]
    before = counts()
    shard = []
    yield shard
    after = counts()
    grown = [i for i in range(num_shards) if after[i] != before[i]]
    assert len(grown) == 1 and after[grown[0]] == before[grown[0]] + 1, (before, after)
    shard.append(grown[0])


# Sends an export request of `table_arn` to `bucket` with `request_client`. Returns the shard which
# served it, and the ARN of the export, or None if the shard has no free export slot.
def start_export_on_a_shard(request_client, metrics, table_arn, bucket):
    with export_request_shard(metrics) as shard:
        try:
            export_arn = request_client.export_table_to_point_in_time(
                TableArn=table_arn, S3Bucket=bucket)['ExportDescription']['ExportArn']
        except ClientError as e:
            assert 'LimitExceededException' in str(e), e
            export_arn = None
    return shard[0], export_arn


# Test that the export fiber retries a failed write of the final state. While the write fails, the
# export stays IN_PROGRESS, and the fiber holds the export slot. After the write succeeds, the
# export is COMPLETED, and the fiber gives back the slot.
def test_export_error_injection_final_write_retried(dynamodb, scylla_only, rest_api, s3, metrics,
                                                    new_dynamodb_session):
    injection = 'alternator_export_to_s3_final_write'
    with new_table_s(dynamodb) as table, new_s3_bucket(s3) as bucket:
        table.put_item(Item={'p': 'item'})
        client = table.meta.client
        table_arn = get_table_arn(table)
        # A request goes to the shard of its connection, and the client does not promise to keep
        # one connection. Thus the requests below which must reach the shard of the export use new
        # connections until one does. The exports which start on other shards are kept in
        # `other_exports`, and the test waits for them at the end.
        sessions = []
        other_exports = []
        def new_client():
            sessions.append(new_dynamodb_session())
            return sessions[-1].meta.client

        with scylla_config_temporary(dynamodb, 'alternator_max_concurrent_exports_per_shard', '1'):
            with scylla_inject_error(rest_api, injection, one_shot=False):
                with export_request_shard(metrics) as export_shard:
                    export_arn = client.export_table_to_point_in_time(
                        TableArn=table_arn,
                        S3Bucket=bucket,
                    )['ExportDescription']['ExportArn']
                # The write of the export fiber fails, and one retry also fails. Thus the fiber
                # retries, and it does not give up the row.
                scylla_wait_for_injection_enters(rest_api, injection, 2)
                desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
                assert desc['ExportStatus'] == 'IN_PROGRESS'
                # The export fiber holds the slot of the export, so a new export on the
                # shard of the export is refused.
                request_client = client
                for _ in range(100):
                    probe_shard, probe_arn = start_export_on_a_shard(request_client, metrics, table_arn, bucket)
                    if probe_shard == export_shard[0]:
                        assert probe_arn is None, 'an export on the shard of the export was accepted'
                        break
                    if probe_arn:
                        other_exports.append(probe_arn)
                    request_client = new_client()
                else:
                    pytest.fail('no request reached the shard of the export')

            # The injection is off, so the next retry writes the final state.
            desc = wait_for_export(client, export_arn)
            assert desc['ExportStatus'] == 'COMPLETED'
            assert 'ExportManifest' in desc
            assert_listed_with_status(client, table_arn, export_arn, 'COMPLETED')

            # The export fiber gives back the export slot. With a limit of one export per shard,
            # a new export on the same shard is accepted only after that. The fiber gives the slot
            # back shortly after the write, so retry until the deadline. Only an export on the shard
            # of the export shows the release.
            deadline = time.time() + 30
            while True:
                assert time.time() < deadline, 'The export fiber did not give back the export slot within 30s'
                accepted_shard, accepted_arn = start_export_on_a_shard(request_client, metrics, table_arn, bucket)
                if accepted_shard == export_shard[0]:
                    if accepted_arn:
                        break
                    time.sleep(0.05)
                    continue
                if accepted_arn:
                    other_exports.append(accepted_arn)
                else:
                    time.sleep(0.05)
                request_client = new_client()
            for arn in [accepted_arn] + other_exports:
                assert wait_for_export(client, arn)['ExportStatus'] == 'COMPLETED'


# An S3 server which answers every request with an error that is not retried, and whose <Message>
# is not valid UTF-8.
@contextmanager
def s3_server_with_non_utf8_error_message():
    body = b'<Error><Code>InvalidParameterValue</Code><Message>bad value \xff</Message></Error>'
    class Handler(http.server.BaseHTTPRequestHandler):
        def answer(self):
            self.rfile.read(int(self.headers.get('Content-Length') or 0))
            self.send_response(400)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        do_PUT = do_POST = do_GET = do_DELETE = answer
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f'http://127.0.0.1:{server.server_address[1]}'
    finally:
        server.shutdown()

# Test that an export becomes FAILED when the S3 error message is not valid UTF-8. failure_message is
# a text column, which refuses invalid UTF-8, so set_failed() replaces each byte which starts an
# invalid sequence with '?'. Otherwise each retry of the final write fails, and the export stays
# IN_PROGRESS.
# The `s3` fixture skips the test if Scylla has no S3 endpoint to replace.
def test_export_fails_with_non_utf8_s3_error_message(dynamodb, scylla_only, test_table_s, s3):
    client = test_table_s.meta.client
    with s3_server_with_non_utf8_error_message() as url, s3_endpoint_replaced(dynamodb, url):
        export_arn = client.export_table_to_point_in_time(
            TableArn=get_table_arn(test_table_s), S3Bucket=unique_bucket_name())['ExportDescription']['ExportArn']
        desc = wait_for_export(client, export_arn)
    assert desc['ExportStatus'] == 'FAILED'
    assert 'bad value ?' in desc['FailureMessage'], desc


# Test that the export fiber stops after a garbage collector took its row, and does not overwrite the
# row. The garbage collector of another node takes the export of a node which it cannot reach, and
# that node can still run the export. The fiber reads its row during the scan, and stops before it
# uploads the manifests. Its final write is conditional, so it does not apply.
def test_export_fiber_stops_after_its_row_was_collected(dynamodb, cql, scylla_only, rest_api, metrics, s3):
    with new_table_s(dynamodb) as table, new_s3_bucket(s3) as bucket:
        # One item, so that the export stops once (see paused_exports()).
        table.put_item(Item={'p': 'item'})
        client = table.meta.client
        with paused_exports(rest_api) as (wait_until_paused, release_paused):
            export_arn = client.export_table_to_point_in_time(
                TableArn=get_table_arn(table), S3Bucket=bucket)['ExportDescription']['ExportArn']
            wait_until_paused(1)
            # Take the row with a conditional write, as the garbage collector of another node does.
            # One node, so CL=ONE.
            applied = execute_at_cl_one(cql,
                "UPDATE system_distributed.alternator_export_to_s3_exports USING TTL 7776000"
                " SET export_status = 'FAILED', failure_code = 'NodeFailure', failure_message = 'taken by the test',"
                " node_id = %s WHERE export_arn = %s IF export_status = 'IN_PROGRESS'", [f'{uuid.uuid4()}:1', export_arn]).one()
            assert applied[0], applied
            items_before = get_metric(metrics, 'scylla_alternator_s3_exported_items')
            release_paused()
        # The fiber holds its export slot until its final write ends, so the gauge of the running
        # exports goes to 0 after that write.
        deadline = time.monotonic() + 60
        while get_metric(metrics, 'scylla_alternator_s3_exports_running') > 0:
            assert time.monotonic() < deadline, 'The export did not end within 60s'
            time.sleep(0.1)
        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
        assert desc['ExportStatus'] == 'FAILED', desc
        assert desc['FailureCode'] == 'NodeFailure', desc
        assert 'ExportManifest' not in desc
        # The export stopped: it did not upload the manifests.
        keys = [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket).get('Contents', [])]
        assert not [key for key in keys if 'manifest' in key], keys
        # The export stopped at its paused item, before it scanned that item.
        assert get_metric(metrics, 'scylla_alternator_s3_exported_items') == items_before


# ---------------------------------------------------------------------------
# Garbage collection tests
# ---------------------------------------------------------------------------

# Lets a test control the garbage collection of exports. In the context, the
# garbage collector does not run periodically. The yielded function starts one
# round and waits until it finishes. The "owner" parameter of the injection
# makes a round count only in the context which started it (see
# s3_exports_gc_finished_injection in alternator/export.cc).
@contextmanager
def export_garbage_collection(rest_api):
    wakeup = 'alternator_export_to_s3_gc_wakeup'
    finished = 'alternator_export_to_s3_gc_finished'
    def run_garbage_collection(timeout=60):
        before = scylla_injection_enter_count(rest_api, finished)
        scylla_injection_message(rest_api, wakeup)
        scylla_wait_for_injection_enters(rest_api, finished, before + 1, timeout)
    with scylla_inject_error(rest_api, finished, parameters={'owner': str(uuid.uuid4())}), \
         scylla_inject_error(rest_api, wakeup):
        yield run_garbage_collection

# Returns the node_id (see live_node_identifier) of the node behind `rest_api`:
# its host_id and gossip generation.
def node_id_of(rest_api):
    host_id = requests.get(f'{rest_api}/storage_service/hostid/local', timeout=30).json()
    generation = requests.get(f'{rest_api}/storage_service/generation_number', timeout=30).json()
    return f'{host_id}:{generation}'

# Returns a node_id (see live_node_identifier) of a dead node: the host_id of
# `node_id` with an old gossip generation.
def dead_node_id(node_id):
    host_id, _ = node_id.split(':')
    return f'{host_id}:1'

# Inserts an export row with the given status and node, yields its ARN, and
# removes the row on exit (the garbage collector does not fail rows of live nodes).
def in_progress_export(cql, table_arn, node_id, export_status='IN_PROGRESS'):
    return export_metadata(cql, unstarted_export_arn(table_arn),
        accepted_export_row(table_arn) | {'node_id': node_id, 'export_status': export_status})

# Inserts a ClientToken row with the given columns.
def insert_client_token_row(cql, client_token, export_arn, request, node_id):
    execute_at_cl_one(cql,
        "INSERT INTO system_distributed.alternator_export_to_s3_client_tokens (client_token, export_arn, request, node_id) "
        "VALUES (%s, %s, %s, %s)", [client_token, export_arn, request, node_id])

# Inserts a ClientToken row of the given node without an export row (as a node that died between
# the two inserts), and yields the reserved ARN. On exit, removes the ClientToken row and the export
# row of the reserved ARN.
@contextmanager
def client_token_reservation(cql, table_arn, node_id, export_id=None, **extra_request_fields):
    export_arn = f'{table_arn}/export/{export_id}' if export_id else unstarted_export_arn(table_arn)
    columns = accepted_export_row(table_arn, **extra_request_fields)
    insert_client_token_row(cql, columns['client_token'], export_arn, columns['request'], node_id)
    try:
        yield export_arn
    finally:
        execute_at_cl_one(cql,
            "DELETE FROM system_distributed.alternator_export_to_s3_exports WHERE export_arn = %s", [export_arn])
        execute_at_cl_one(cql,
            "DELETE FROM system_distributed.alternator_export_to_s3_client_tokens WHERE client_token = %s", [columns['client_token']])

# Test that the garbage collector marks as FAILED an IN_PROGRESS export of a
# dead node (e.g. a restarted node). It must not change an IN_PROGRESS export of
# a live node or a finished export of a dead node.
def test_export_garbage_collection_fails_export_of_dead_node(cql, scylla_only, rest_api, test_table_s):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    live_node_id = node_id_of(rest_api)

    with export_garbage_collection(rest_api) as run_garbage_collection:
        with in_progress_export(cql, table_arn, live_node_id) as live_export_arn, \
             in_progress_export(cql, table_arn, dead_node_id(live_node_id)) as dead_export_arn, \
             in_progress_export(cql, table_arn, dead_node_id(live_node_id), export_status='COMPLETED') as finished_export_arn, \
             ExitStack() as stack:
            # A node_id without a generation, with a generation which is not a number, and with a
            # host id which is not a UUID.
            malformed_export_arns = [stack.enter_context(in_progress_export(cql, table_arn, node_id))
                                     for node_id in ['not-a-node-id', f'{uuid.uuid4()}:x', 'not-a-uuid:1']]
            run_garbage_collection()
            assert client.describe_export(ExportArn=live_export_arn)['ExportDescription']['ExportStatus'] == 'IN_PROGRESS'
            # A finished export of a dead node does not change.
            assert client.describe_export(ExportArn=finished_export_arn)['ExportDescription']['ExportStatus'] == 'COMPLETED'
            # A row with an incorrect node_id does not change, and the round continues.
            for malformed_export_arn in malformed_export_arns:
                assert client.describe_export(ExportArn=malformed_export_arn)['ExportDescription']['ExportStatus'] == 'IN_PROGRESS'
            desc = client.describe_export(ExportArn=dead_export_arn)['ExportDescription']
            assert desc['ExportStatus'] == 'FAILED'
            assert desc['FailureCode'] == 'NodeFailure'
            assert desc['FailureMessage']
            assert desc['EndTime']
            assert_export_row_expires(cql, dead_export_arn)

# Test that the garbage collector marks as FAILED an IN_PROGRESS export of a node
# which is not in the cluster any more (it was removed or replaced), and of which
# the gossiper has no state. Only a member which the gossiper does not know keeps
# its exports, because the gossip view of this node can still be incomplete.
def test_export_garbage_collection_fails_export_of_removed_node(cql, scylla_only, rest_api, test_table_s):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    removed_node_id = f'{uuid.uuid4()}:1'

    with export_garbage_collection(rest_api) as run_garbage_collection:
        with in_progress_export(cql, table_arn, removed_node_id) as export_arn:
            run_garbage_collection()
            desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
            assert desc['ExportStatus'] == 'FAILED'
            assert desc['FailureCode'] == 'NodeFailure'

# Test that the garbage collector writes a FAILED export row if a node died
# after the ClientToken row insert and before the export row insert. The
# ExportTime of the row comes from the request, if the request has one.
@pytest.mark.parametrize('with_export_time', [False, True])
def test_export_garbage_collection_creates_failed_export_for_client_token_of_dead_node(cql, scylla_only, rest_api, test_table_s, with_export_time):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    live_node_id = node_id_of(rest_api)

    # A ClientToken row of a dead node without an export row, for an export accepted one
    # hour ago.
    accepted_at = time.time() - 3600
    export_time = accepted_at - 60.5
    extra_request_fields = {'ExportTime': export_time} if with_export_time else {}
    with client_token_reservation(cql, table_arn, dead_node_id(live_node_id),
                                  export_id=export_id_accepted_at(accepted_at), **extra_request_fields) as export_arn, \
         export_garbage_collection(rest_api) as run_garbage_collection:
        run_garbage_collection()
        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
        assert desc['ExportStatus'] == 'FAILED'
        assert desc['FailureCode'] == 'NodeFailure'
        # StartTime is the accept time from the export id. ExportTime is the one of the request,
        # or the accept time. Only EndTime is the time of the round.
        assert desc['StartTime'].timestamp() == pytest.approx(int(accepted_at * 1000) / 1000, abs=1e-3)
        if with_export_time:
            assert desc['ExportTime'].timestamp() == pytest.approx(export_time, abs=1e-3)
        else:
            assert desc['ExportTime'] == desc['StartTime']
        assert desc['EndTime'].timestamp() > accepted_at + 1800
        # The ClientToken row has no table id, and the table found by name can be another one.
        assert 'TableId' not in desc

# Test that an unreadable ClientToken row of a dead node (the request is not JSON, and the ARN
# has no export id) does not stop the round: the export of that node still becomes FAILED.
def test_export_garbage_collection_unreadable_client_token_row(cql, scylla_only, rest_api, test_table_s):
    client = test_table_s.meta.client
    table_arn = get_table_arn(test_table_s)
    live_node_id = node_id_of(rest_api)

    with export_garbage_collection(rest_api) as run_garbage_collection:
        client_token = random_string(20)
        malformed_export_arn = f'{table_arn}-not-an-export-arn'
        insert_client_token_row(cql, client_token, malformed_export_arn, 'not json', dead_node_id(live_node_id))
        try:
            with in_progress_export(cql, table_arn, dead_node_id(live_node_id)) as dead_export_arn:
                run_garbage_collection()
                assert client.describe_export(ExportArn=dead_export_arn)['ExportDescription']['ExportStatus'] == 'FAILED'
        finally:
            # The round wrote an export row with the malformed ARN, which nothing else removes
            # until its TTL expires. Every later ListExports of this cluster would warn about
            # that ARN, so remove the row and the ClientToken row which caused it.
            execute_at_cl_one(cql,
                "DELETE FROM system_distributed.alternator_export_to_s3_exports WHERE export_arn = %s", [malformed_export_arn])
            execute_at_cl_one(cql,
                "DELETE FROM system_distributed.alternator_export_to_s3_client_tokens WHERE client_token = %s", [client_token])
