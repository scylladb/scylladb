# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for the DynamoDB ExportTableToPointInTime, DescribeExport, and
# ListExports APIs (part of SCYLLADB-1939).

import base64
import collections
from concurrent.futures import ThreadPoolExecutor
import logging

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

from botocore.exceptions import ClientError
from contextlib import contextmanager, ExitStack

from test.alternator.util import get_table_arn, is_aws, manual_request, ManualRequestError, new_test_table, create_test_table, random_string, scylla_config_read, scylla_config_temporary, scylla_inject_error, full_scan, export_id_of, exported_lines, parse_exported_line, read_exported_items, unique_table_name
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

# Waits until Scylla entered the error injection `name`.
def wait_for_injection_enter(rest_api, name, timeout=60):
    deadline = time.time() + timeout
    while int(requests.get(f'{rest_api}/v2/error_injection/injection/{name}/enters', timeout=30).json()) == 0:
        assert time.time() < deadline, f'Scylla did not enter the error injection {name} within {timeout} s'
        time.sleep(0.1)

# Sends a message to the error injection `name`.
def scylla_injection_message(rest_api, name):
    requests.post(f'{rest_api}/v2/error_injection/injection/{name}/message', timeout=30).raise_for_status()

# Wait until the table is deleted. This can take some time, because DynamoDB deletes a
# table asynchronously.
def wait_for_table_deleted(dynamodb, table_name: str, timeout=60):
    deadline = time.time() + timeout
    while not is_table_deleted(dynamodb, table_name):
        assert time.time() < deadline, f"Table {table_name} is not deleted after {timeout} seconds"
        time.sleep(2 if is_aws(dynamodb) else 0.1)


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
# Scylla does not know it. See make_s3_client(). On Scylla, the fixture also configures the bucket of
# the backups of the exports.
@pytest.fixture
def s3(dynamodb, backup_bucket):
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


# On Scylla, the bucket of the backups of the exports: an export backs up the table to it, and then
# converts the backup (see alternator/export_service.hh). The fixture sets the cluster configuration
# option alternator_export_backup_bucket, and removes it at the end. DynamoDB needs no such bucket.
# The export needs tablets, so the fixture skips the test on Scylla without them, for example with
# "test/alternator/run --vnodes".
@pytest.fixture(scope='module')
def backup_bucket(dynamodb, request):
    if is_aws(dynamodb):
        yield None
        return
    if not request.getfixturevalue('has_tablets'):
        skip_env('The export needs tablets')
    cql = request.getfixturevalue('cql')
    with new_s3_bucket(make_s3_client(dynamodb)) as bucket:
        cql.execute(f"ALTER CLUSTER WITH alternator_export_backup_bucket = '{bucket}'")
        try:
            yield bucket
        finally:
            cql.execute("ALTER CLUSTER WITH alternator_export_backup_bucket = NULL")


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


# Helper: wait for exports whose result the test does not examine. A test that leaves an export
# running keeps a slot of the limit, and the export keeps writing to the bucket. This can make a
# later test fail.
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
# The items have an attribute of each type, so the test reads each type back from both formats. An
# attribute name with a space and a string with characters to escape check the quoting of Ion. For
# i = 0, d13 is 600, the number of the AWS example. It must be an Ion decimal.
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
def test_export_with_data_full(dynamodb, s3_prefix_value, export_format_value, num_items, s3):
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
                                 'd12 x': f'quote " backslash \\ newline \n zażółć {i}',
                                 'd13': 600 + i,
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
                'd12 x': { 'S': f'quote " backslash \\ newline \n zażółć {i}' },
                'd13': { 'N': str(600 + i) },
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
            #                         <unique-string>.json.gz # note - files might be empty; .ion.gz for ION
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
                # Decipher and read file with items. Insert read items into `items` list and count them in `item_count_map`.
                assert data_file.endswith('.json.gz' if export_format_value == 'DYNAMODB_JSON' else '.ion.gz')

                content = gzip.decompress(data_file_content).decode('utf-8')
                for line in exported_lines(content):
                    line = line.strip()
                    # An ION line is converted to the DynamoDB JSON format, to compare it the same way.
                    js = parse_exported_line(line, export_format_value)
                    # Note: sets are not ordered, so we will sort them here before text comparison.
                    sort_field(js, 'Item.d04.SS')
                    sort_field(js, 'Item.d05.NS')
                    sort_field(js, 'Item.d06.BS')

                    items.append(json.dumps(js, indent=None, sort_keys=True))
                    item_count_map[data_file] += 1


            # We've read all files with data content, so `items` should contain all items exported and `item_count_map` should contain count of items in each file
            # (that will be checked later).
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
                real_item_count = item_count_map[p.split('/')[-1]]
                assert js['itemCount'] == real_item_count
                total_real_item_count += real_item_count
                # The etag in the manifest has to be the one S3 reports for the data file. For a
                # data file of several parts it is not the md5 of the content, so Scylla takes it
                # from S3 - see `s3_storage_sink` in alternator/export.cc.
                s3_etag = s3.head_object(Bucket=bucket, Key=p)['ETag'].strip('"')
                assert js['etag'] == s3_etag, f"{js['etag']} != {s3_etag} for file {p}"

                # There is md5 file for each data file, we verify that the md5 in manifest matches the calculated md5 of the downloaded file.
                md5_checksum = js['md5Checksum'].encode('utf-8')
                assert md5_checksum
                calculated_md5 = calculate_md5(get_content_by_path(p))
                assert calculated_md5 == md5_checksum, f"{calculated_md5} != {md5_checksum} for file {p}"

            # Verify total item count in manifest files matches the number of items inserted into the table.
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


# Test that an export in the ION format fails at once, with the FailureCode UnsupportedItem, if an
# item has a value that has no Ion form. FLOAT32VECTOR is a type of ScyllaDB only, and boto3 does not
# know it, so the PutItem request is written out.
def test_export_ion_unsupported_item(dynamodb, scylla_only, s3):
    with new_table_s(dynamodb) as table:
        manual_request(table, 'PutItem', json.dumps({
            'TableName': table.name,
            'Item': {'p': {'S': random_string()}, 'v': {'FLOAT32VECTOR': [1.0, 2.5]}},
        }))
        client = table.meta.client
        with new_s3_bucket(s3) as bucket:
            export_arn = client.export_table_to_point_in_time(TableArn=get_table_arn(table), S3Bucket=bucket,
                    ExportFormat='ION', ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn']
            desc = wait_for_export(client, export_arn)
            assert desc['ExportStatus'] == 'FAILED', desc
            assert desc['FailureCode'] == 'UnsupportedItem', desc
            assert 'FLOAT32VECTOR' in desc['FailureMessage'], desc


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
            exported = read_exported_items(s3, bucket, final)
        key = lambda item: (item['p'], item['c'])
        assert sorted(exported, key=key) == sorted(items, key=key)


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
# long part of it (here, the region). DynamoDB reports a long account as AccessDeniedException.
def test_export_table_arn_too_long(test_table_s):
    client = test_table_s.meta.client
    table_arn = arn_with_part(get_table_arn(test_table_s), 3, 'a' * 1100)
    with pytest.raises(ClientError, match='ValidationException.*[Tt]ableArn'):
        client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name())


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
def test_export_client_token_changed_export_format(dynamodb, test_table_s, test_table_s_2, s3):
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
        wait_for_exports(client1, desc['ExportArn'])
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
    # Scylla does not support the first value of S3SseAlgorithm, and the second value of
    # S3BucketOwner.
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
        if param_name == 'S3BucketOwner':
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


# S3Bucket and S3Prefix end up in the path of the requests which the export sends to S3, so a
# character which has a meaning in an HTTP request line - a space, a CR or a LF - must not be
# accepted: it would otherwise let the request add requests of its own. DynamoDB rejects such a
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


# The same for S3Prefix. Alternator accepts any characters in a prefix, as DynamoDB does, but it
# refuses a "." or ".." segment between slashes: an HTTP server or proxy can resolve such a segment,
# and then the export writes elsewhere than DescribeExport reports, for example to another bucket
# with "../". Scylla refuses the request before it uses the bucket, so the bucket does not exist.
# This test is for Alternator only: DynamoDB accepts the segments.
@pytest.mark.parametrize('prefix', [
    '..',
    '../alternator-export-test',
    'alternator/./export',
    'alternator/..',
], ids=['dot_dot', 'parent', 'inner_dot', 'trailing_dot_dot'])
def test_export_bad_s3_prefix(test_table_s, scylla_only, prefix):
    client = enable_pitr(test_table_s)
    with pytest.raises(ClientError, match='ValidationException.*S3Prefix'):
        client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s),
                S3Bucket=unique_bucket_name(), S3Prefix=prefix)


# Test that an export accepts a prefix with characters that have a meaning in a URL, and characters
# that are not ASCII, as DynamoDB does. The export completes, and all its objects are under the
# prefix.
@pytest.mark.parametrize('prefix', [
    'alternator export test',
    'alternator?export=test&x=y',
    'alternator-\u00fc/\u20ac',
], ids=['space', 'query', 'not_ascii'])
def test_export_unusual_s3_prefix(test_table_s, s3, prefix):
    client = enable_pitr(test_table_s)
    with new_s3_bucket(s3) as bucket:
        desc = client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s),
                S3Bucket=bucket, S3Prefix=prefix)['ExportDescription']
        final = wait_for_export(client, desc['ExportArn'])
        assert final['ExportStatus'] == 'COMPLETED', final
        assert final['S3Prefix'] == prefix
        keys = [o['Key'] for o in s3.list_objects_v2(Bucket=bucket).get('Contents', [])]
        assert keys
        assert all(k.startswith(prefix) for k in keys), keys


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


# Test that requests with the same ClientToken which arrive at the same time start one export. This
# is the case of an SDK retry that overlaps the first request. One group0 command checks the token
# and writes the export, so only one of the requests starts an export.
def test_export_client_token_concurrent_requests(test_table_s, s3):
    client = enable_pitr(test_table_s)
    with new_s3_bucket(s3) as bucket:
        request = {'TableArn': get_table_arn(test_table_s), 'S3Bucket': bucket, 'ClientToken': str(uuid.uuid4())}
        # The two requests write and delete probe objects in the same buckets at the same time. The
        # local S3 server keeps the objects as files, and it can fail one of the requests then. The
        # request gets an InternalServerError. An SDK sends such a request again, so the test does too.
        def start_export(_):
            for attempt in range(3):
                try:
                    return client.export_table_to_point_in_time(**request)['ExportDescription']
                except ClientError as e:
                    if attempt == 2 or e.response['Error']['Code'] != 'InternalServerError':
                        raise
        with ThreadPoolExecutor(max_workers=2) as pool:
            descs = list(pool.map(start_export, range(2)))
        assert len({desc['ExportArn'] for desc in descs}) == 1, descs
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
        # A running export holds a slot of the limit, which a later test can need.
        if not is_aws(dynamodb):
            wait_for_exports(client, *export_arns)


# Puts two exports of `table` in the export history that ListExports reads, and returns their
# ARNs. The exports go to a bucket that does not exist, so they fail quickly, but they stay listed.
# On Scylla, an export needs the S3 server of the test, so the test is skipped without it.
@contextmanager
def two_listed_exports(request, table):
    client = table.meta.client
    table_arn = get_table_arn(table)
    if not is_aws(client):
        request.getfixturevalue('s3')
    arns = []
    try:
        for _ in range(2):
            arns.append(client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name(),
                ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn'])
        yield arns
    finally:
        wait_for_exports(client, *arns)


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
    # A running export holds a slot of the limit, which a later test can need.
    if not is_aws(client):
        wait_for_exports(client, first_export_arn, desc['ExportArn'])


# Test that the parameters of the export features which Alternator does not support are refused:
# an incremental export, the S3 options, and FilterSpecification (DynamoDB
# applies it to the exported items, Alternator exports all the items). The botocore version of the
# tests does not know FilterSpecification, so the requests are written out.
@pytest.mark.parametrize('parameters, error', [
    ({'ExportType': 'INCREMENTAL_EXPORT'}, '[eE]xportType'),
    ({'IncrementalExportSpecification': {'ExportFromTime': 1700000000, 'ExportToTime': 1700003600,
                                         'ExportViewType': 'NEW_IMAGE'}}, '[iI]ncrementalExportSpecification'),
    ({'S3BucketOwner': '123456789012'}, 'S3BucketOwner'),
    ({'S3SseAlgorithm': 'AES256'}, 'S3SseAlgorithm'),
    ({'S3SseKmsKeyId': 'test-key-id'}, 'S3SseKmsKeyId'),
    ({'FilterSpecification': {'FilterExpression': 'attribute_exists(p)'}}, 'FilterSpecification'),
], ids=['ExportType', 'IncrementalExportSpecification', 'S3BucketOwner', 'S3SseAlgorithm',
        'S3SseKmsKeyId', 'FilterSpecification'])
def test_export_table_unsupported_parameters(dynamodb, test_table_s_for_export_only, scylla_only, parameters, error):
    payload = json.dumps({'TableArn': get_table_arn(test_table_s_for_export_only), 'S3Bucket': 'my-bucket',
                          'ClientToken': str(uuid.uuid4()), **parameters})
    with pytest.raises(ManualRequestError, match=f'ValidationException.*{error}'):
        manual_request(dynamodb, 'ExportTableToPointInTime', payload)


# Test that call to UpdateContinuousBackups is rejected.
def test_update_continuous_backups_rejected(test_table_s_for_export_only, scylla_only):
    client = test_table_s_for_export_only.meta.client

    with pytest.raises(ClientError, match='UnknownOperationException.*UpdateContinuousBackups'):
        client.update_continuous_backups(
            TableName=test_table_s_for_export_only.name,
            PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True}
        )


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
    # A running export holds a slot of the limit, which a later test can need.
    if not is_aws(client):
        wait_for_export(client, response['ExportDescription']['ExportArn'])


# Test that an ExportTime out of the last 5 minutes is refused: a time more than 5 minutes before
# now, a time 2 minutes in the future, and a time after 9999-12-31T23:59:59Z, which is refused before
# its conversion to milliseconds. Scylla accepts a time up to 1 minute in the future, because the
# clocks of the client and of the node can be different. DynamoDB refuses a time in the future, and
# it accepts an earlier time of its point-in-time recovery window. boto3 cannot send the last time, so
# the requests are written out. They have a ClientToken, because the 5-minute check comes after the
# check of it.
@pytest.mark.parametrize('export_time, also_on_aws', [
    (lambda now: now - 5 * 60 - 1, False),
    (lambda now: now + 2 * 60, True),
    (lambda now: 1e300, False),
], ids=['before_5_minutes', 'future_2_minutes', 'after_year_9999'])
def test_export_table_invalid_export_time(dynamodb, test_table_s_for_export_only, export_time, also_on_aws):
    if not also_on_aws and is_aws(dynamodb):
        skip_env('Scylla-only feature not supported by AWS')
    payload = json.dumps({'TableArn': get_table_arn(test_table_s_for_export_only), 'S3Bucket': 'my-bucket',
                          'ExportTime': export_time(int(time.time())), 'ClientToken': str(uuid.uuid4())})
    with pytest.raises(ManualRequestError, match='InvalidExportTimeException.*Export ?Time'):
        manual_request(dynamodb, 'ExportTableToPointInTime', payload)


# ---------------------------------------------------------------------------
# Tests of the backup, the limit, the abort and the failures of an export on Scylla
# ---------------------------------------------------------------------------

# The objects of the backup of an export in the backup bucket. The backup prefix is not set, so
# the backup of an export is under its id.
def backup_objects(s3, backup_bucket, export_arn):
    response = s3.list_objects_v2(Bucket=backup_bucket, Prefix=export_id_of(export_arn) + '/')
    return [o['Key'] for o in response.get('Contents', [])]


# Deletes the object `key`. The local S3 server answers NoSuchKey for a missing key, where S3 answers
# success, so a missing key is not an error here either.
def delete_object(s3, bucket, key):
    try:
        s3.delete_object(Bucket=bucket, Key=key)
    except s3.exceptions.NoSuchKey:
        pass


# The tags of the snapshots on the node.
def snapshot_tags(rest_api):
    response = requests.get(f'{rest_api}/storage_service/snapshots', timeout=30)
    response.raise_for_status()
    return [s['key'] for s in response.json()]


# Error injections in alternator/export_service.cc that stop an export: before its snapshot, after
# the upload of its backup, and before each conversion of a tablet uploads its data file.
EXPORT_PAUSE_INJECTION = 'alternator_export_before_snapshot'
AFTER_BACKUP_UPLOAD_INJECTION = 'alternator_export_after_backup_upload'
CONVERSION_PAUSE_INJECTION = 'alternator_export_conversion_pause'
FINALIZATION_PAUSE_INJECTION = 'alternator_export_finalization_pause'

# Stops each export at `injection`, so that a test can keep exports in progress. On exit, a message
# releases the stopped exports, and the injection is disabled.
@contextmanager
def paused_exports(rest_api, injection=EXPORT_PAUSE_INJECTION):
    with scylla_inject_error(rest_api, injection):
        try:
            yield
        finally:
            scylla_injection_message(rest_api, injection)


# The id of the task of an export in the task manager.
def export_task_id(rest_api, export_arn):
    response = requests.get(f'{rest_api}/task_manager/list_module_tasks/alternator_exports', timeout=30)
    response.raise_for_status()
    for task in response.json():
        if task['entity'] == export_arn:
            return task['task_id']
    pytest.fail(f'Export {export_arn} has no task in the task manager: {response.json()}')


# Test that an export starts IN_PROGRESS, and completes. The response describes the request.
def test_export_table_basic(test_table_s_for_export_only, scylla_only, s3):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    client_token = random_string(20)
    with new_s3_bucket(s3) as bucket:
        export_desc = client.export_table_to_point_in_time(
            TableArn=table_arn,
            S3Bucket=bucket,
            S3Prefix='exports/test',
            ExportFormat='DYNAMODB_JSON',
            ClientToken=client_token,
        )['ExportDescription']
        assert export_desc['ExportStatus'] == 'IN_PROGRESS'
        assert export_desc['S3Bucket'] == bucket
        assert export_desc['S3Prefix'] == 'exports/test'
        assert export_desc['ExportFormat'] == 'DYNAMODB_JSON'
        assert export_desc['ClientToken'] == client_token
        assert export_desc['TableArn'] == table_arn
        assert wait_for_export(client, export_desc['ExportArn'])['ExportStatus'] == 'COMPLETED'


# Test the limit of the exports in progress in the cluster, alternator_max_concurrent_exports. A
# request above the limit gets LimitExceededException, and writes nothing, so its ClientToken starts
# an export later. A retry of an export in progress starts no export, so Scylla answers it also at
# the limit.
def test_export_concurrency_limit(cql, scylla_only, rest_api, test_table_s, s3):
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    with new_s3_bucket(s3) as bucket:
        first = {'TableArn': table_arn, 'S3Bucket': bucket, 'ClientToken': str(uuid.uuid4())}
        second = {'TableArn': table_arn, 'S3Bucket': bucket, 'ClientToken': str(uuid.uuid4())}
        cql.execute("ALTER CLUSTER WITH alternator_max_concurrent_exports = 1")
        try:
            with paused_exports(rest_api):
                export_arn = client.export_table_to_point_in_time(**first)['ExportDescription']['ExportArn']
                with pytest.raises(ClientError, match='LimitExceededException.*alternator_max_concurrent_exports'):
                    client.export_table_to_point_in_time(**second)
                assert client.export_table_to_point_in_time(**first)['ExportDescription']['ExportArn'] == export_arn
        finally:
            cql.execute("ALTER CLUSTER WITH alternator_max_concurrent_exports = NULL")
        assert wait_for_export(client, export_arn)['ExportStatus'] == 'COMPLETED'
        desc = client.export_table_to_point_in_time(**second)['ExportDescription']
        assert wait_for_export(client, desc['ExportArn'])['ExportStatus'] == 'COMPLETED'


# Test that an operator aborts an export through its task in the task manager, here after the upload
# of the backup. While the export cleans up, it is IN_PROGRESS and reports no failure, as on
# DynamoDB. The export ends FAILED with the failure code ExportAborted, without a manifest, and it
# deletes its backup. Then the task manager refuses to abort the export.
def test_export_abort(scylla_only, rest_api, test_table_s, s3, backup_bucket):
    client = enable_pitr(test_table_s)
    test_table_s.put_item(Item={'p': random_string()})
    with new_s3_bucket(s3) as bucket:
        with paused_exports(rest_api, AFTER_BACKUP_UPLOAD_INJECTION):
            export_arn = client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s), S3Bucket=bucket,
                    ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn']
            wait_for_injection_enter(rest_api, AFTER_BACKUP_UPLOAD_INJECTION)
            assert backup_objects(s3, backup_bucket, export_arn)
            task_id = export_task_id(rest_api, export_arn)
            requests.post(f'{rest_api}/task_manager/abort_task/{task_id}', timeout=30).raise_for_status()
            # The coordinator stays in the pause for up to 5 seconds before it sees the abort.
            desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
            if desc['ExportStatus'] == 'IN_PROGRESS':
                assert 'FailureCode' not in desc and 'FailureMessage' not in desc, desc
        desc = wait_for_export(client, export_arn)
        assert desc['ExportStatus'] == 'FAILED', desc
        assert desc['FailureCode'] == 'ExportAborted'
        assert 'ExportManifest' not in desc
        assert backup_objects(s3, backup_bucket, export_arn) == []
        assert export_id_of(export_arn) not in snapshot_tags(rest_api)
        assert requests.post(f'{rest_api}/task_manager/abort_task/{task_id}', timeout=30).status_code == 403


# Test that the export of a table that is deleted before its snapshot, or after the upload of its
# backup, fails without a manifest. The snapshot of the deleted table does not stay.
@pytest.mark.parametrize('injection', [EXPORT_PAUSE_INJECTION, AFTER_BACKUP_UPLOAD_INJECTION])
def test_export_table_deleted_during_export(dynamodb, scylla_only, rest_api, s3, injection):
    with new_s3_bucket(s3) as bucket:
        with paused_exports(rest_api, injection):
            with new_table_s(dynamodb) as table:
                table.put_item(Item={'p': 'item'})
                client = table.meta.client
                export_arn = client.export_table_to_point_in_time(TableArn=get_table_arn(table), S3Bucket=bucket,
                        ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn']
                wait_for_injection_enter(rest_api, injection)
            wait_for_table_deleted(client, table.name)
        desc = wait_for_export(client, export_arn)
        assert desc['ExportStatus'] == 'FAILED', desc
        assert desc['FailureCode'] == 'TableNotFoundException'
        assert 'ExportManifest' not in desc
        assert export_id_of(export_arn) not in snapshot_tags(rest_api)


# Test that an S3 error of the conversion fails the export at once, with the failure code of the S3
# error: the backup objects are deleted before the conversion opens the SSTables, or after it opened
# them, or S3 refuses a request of the conversion. A missing object is not a missing bucket. The table
# has one tablet, so the paused conversion is the only one: no other conversion can fail first, at
# another stage.
@pytest.mark.parametrize('error', ['deleted_before_open', 'deleted_after_open', 'access_denied'])
def test_export_s3_error_in_conversion(dynamodb, scylla_only, rest_api, s3, backup_bucket, error):
    with new_test_table(dynamodb, KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
            Tags=[{'Key': 'system:initial_tablets', 'Value': '1'}]) as table:
        client = enable_pitr(table)
        table.put_item(Item={'p': random_string()})
        injection = AFTER_BACKUP_UPLOAD_INJECTION if error == 'deleted_before_open' else CONVERSION_PAUSE_INJECTION
        with new_s3_bucket(s3) as bucket, ExitStack() as s3_error:
            with paused_exports(rest_api, injection):
                export_arn = client.export_table_to_point_in_time(TableArn=get_table_arn(table), S3Bucket=bucket,
                        ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn']
                # The backup is complete at both injections.
                wait_for_injection_enter(rest_api, injection)
                if error == 'access_denied':
                    # One S3 request of Scylla fails: the next one after the conversion continues.
                    s3_error.enter_context(scylla_inject_error(rest_api, 's3_client_fail_authorization', one_shot=True))
                else:
                    for key in backup_objects(s3, backup_bucket, export_arn):
                        delete_object(s3, backup_bucket, key)
            desc = wait_for_export(client, export_arn)
            assert desc['ExportStatus'] == 'FAILED', desc
            assert desc['FailureCode'] == ('S3AccessDenied' if error == 'access_denied' else 'S3NoSuchKey')
            assert ('denied' if error == 'access_denied' else 'does not exist') in desc['FailureMessage']
            assert 'ExportManifest' not in desc


# Test that an export holds each item when the backup of an SSTable fails: the upload mark of the
# SSTable fails, or the node does not find the SSTable in the snapshot catalog. The backup fails until
# the test stops the failure, and then it runs again. The conversion finds the uploaded SSTables by
# their mark.
@pytest.mark.parametrize('injection', ['cluster_backup_mark_failure', 'cluster_backup_sstables_not_found'])
def test_export_backup_failure(dynamodb, scylla_only, rest_api, s3, injection):
    with new_test_table(dynamodb, KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}]) as table:
        items = [{'p': random_string()} for _ in range(20)]
        with table.batch_writer() as batch:
            for item in items:
                batch.put_item(Item=item)
        client = table.meta.client
        with new_s3_bucket(s3) as bucket:
            with scylla_inject_error(rest_api, injection):
                export_arn = client.export_table_to_point_in_time(TableArn=get_table_arn(table), S3Bucket=bucket,
                        ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn']
                wait_for_injection_enter(rest_api, injection)
            desc = wait_for_export(client, export_arn)
            assert desc['ExportStatus'] == 'COMPLETED', desc
            assert sorted(item['p'] for item in read_exported_items(s3, bucket, desc)) == sorted(item['p'] for item in items)


# Test that an export holds each item when the object of a data file is missing at the finalization.
# For example, a conversion whose row write timed out can add its row after an earlier finalization
# deleted the object as an extra data file. The finalization then converts the tablet again, so each
# data file in the manifests exists.
def test_export_data_file_missing_at_finalization(dynamodb, scylla_only, rest_api, s3):
    with new_test_table(dynamodb, KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}]) as table:
        items = [{'p': random_string()} for _ in range(20)]
        with table.batch_writer() as batch:
            for item in items:
                batch.put_item(Item=item)
        client = table.meta.client
        with new_s3_bucket(s3) as bucket:
            with paused_exports(rest_api, FINALIZATION_PAUSE_INJECTION):
                export_arn = client.export_table_to_point_in_time(TableArn=get_table_arn(table), S3Bucket=bucket,
                        ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn']
                wait_for_injection_enter(rest_api, FINALIZATION_PAUSE_INJECTION)
                data_prefix = f'AWSDynamoDB/{export_id_of(export_arn)}/data/'
                keys = [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket, Prefix=data_prefix)['Contents']]
                delete_object(s3, bucket, keys[0])
            desc = wait_for_export(client, export_arn)
            assert desc['ExportStatus'] == 'COMPLETED', desc
            assert sorted(item['p'] for item in read_exported_items(s3, bucket, desc)) == sorted(item['p'] for item in items)


# Test the export of a table that keeps its data in object storage. As cluster backup does, the export
# backs up such a table in place: a backup reference pins each SSTable in the bucket of the table, and
# the export releases the references when it ends. The table keeps its items. Alternator creates
# such a table only in a keyspace with object storage that CQL created before the table, and only if
# restrict_mixed_storage_clusters is not true.
def test_export_table_in_object_storage(dynamodb, scylla_only, cql, s3, backup_bucket):
    # The configuration maps the name of each endpoint to its settings.
    endpoint = next(iter(json.loads(scylla_config_read(dynamodb, 'object_storage_endpoints'))))
    table_name = unique_table_name()
    keyspace = f'"alternator_{table_name}"'
    with scylla_config_temporary(dynamodb, 'restrict_mixed_storage_clusters', 'warn'), \
            new_s3_bucket(s3) as storage_bucket, new_s3_bucket(s3) as bucket:
        cql.execute(f"CREATE KEYSPACE {keyspace} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} "
                f"AND storage = {{'type': 'S3', 'endpoint': '{endpoint}', 'bucket': '{storage_bucket}'}}")
        try:
            table = dynamodb.create_table(TableName=table_name, BillingMode='PAY_PER_REQUEST',
                    KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
                    AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])
            items = [{'p': random_string()} for _ in range(20)]
            with table.batch_writer() as batch:
                for item in items:
                    batch.put_item(Item=item)
            client = table.meta.client
            export_arn = client.export_table_to_point_in_time(TableArn=get_table_arn(table), S3Bucket=bucket,
                    ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn']
            desc = wait_for_export(client, export_arn)
            assert desc['ExportStatus'] == 'COMPLETED', desc
            expected = sorted(item['p'] for item in items)
            assert sorted(item['p'] for item in read_exported_items(s3, bucket, desc)) == expected
            assert sorted(item['p'] for item in full_scan(table)) == expected
            assert backup_objects(s3, backup_bucket, export_arn) == []
            keys = [obj['Key'] for obj in s3.list_objects_v2(Bucket=storage_bucket).get('Contents', [])]
            # No backup reference, no snapshot reference and no manifest of the backup stays.
            assert not [key for key in keys if '/refs/backups/' in key or '/refs/snapshot-' in key or '/snapshots/' in key], keys
        finally:
            cql.execute(f"DROP KEYSPACE IF EXISTS {keyspace}")


# Test that the request refuses an export directory in its own backup location: the deletion of the
# backup would delete the export. Without S3Prefix, the export directory is AWSDynamoDB/<export id>/,
# and the backup prefix AWSDynamoDB puts the backup there too.
def test_export_directory_in_own_backup(cql, scylla_only, test_table_s, s3, backup_bucket):
    cql.execute("ALTER CLUSTER WITH alternator_export_backup_prefix = 'AWSDynamoDB'")
    try:
        with pytest.raises(ClientError, match='ValidationException.*backup location'):
            test_table_s.meta.client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s), S3Bucket=backup_bucket,
                    ClientToken=str(uuid.uuid4()))
    finally:
        cql.execute("ALTER CLUSTER WITH alternator_export_backup_prefix = NULL")


# Test that the request refuses an export directory in the backup location of an export in progress:
# the deletion of that backup would delete the export. The backup location of an export is
# <backup prefix>/<export id>, or <export id> without a backup prefix.
@pytest.mark.parametrize('backup_prefix', [None, 'backups'])
def test_export_directory_in_backup_of_running_export(cql, scylla_only, rest_api, test_table_s, s3, backup_bucket, backup_prefix):
    client = test_table_s.meta.client
    cql.execute(f"ALTER CLUSTER WITH alternator_export_backup_prefix = {repr(backup_prefix) if backup_prefix else 'NULL'}")
    try:
        with new_s3_bucket(s3) as bucket:
            with paused_exports(rest_api):
                running_arn = client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s), S3Bucket=bucket,
                        ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn']
                s3_prefix = f'{backup_prefix}/{export_id_of(running_arn)}' if backup_prefix else export_id_of(running_arn)
                with pytest.raises(ClientError, match='ValidationException.*backup location'):
                    client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s), S3Bucket=backup_bucket,
                            S3Prefix=s3_prefix, ClientToken=str(uuid.uuid4()))
            assert wait_for_export(client, running_arn)['ExportStatus'] == 'COMPLETED'
    finally:
        cql.execute("ALTER CLUSTER WITH alternator_export_backup_prefix = NULL")


# Test that ExportTableToPointInTime does not find the CDC log of a table with a stream. It is not a
# table in DynamoDB. In Scylla it is a table of the same keyspace.
def test_export_cdc_log_not_a_table(dynamodb, s3):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
            StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'}) as table:
        client = enable_pitr(table)
        with new_s3_bucket(s3) as bucket:
            with pytest.raises(ClientError, match='TableNotFoundException'):
                client.export_table_to_point_in_time(TableArn=get_table_arn(table) + '_scylla_cdc_log', S3Bucket=bucket,
                        ClientToken=str(uuid.uuid4()))


# Test that an export fails with the failure code S3NoSuchBucket when its bucket is deleted after the
# request: the conversion cannot upload its data file.
def test_export_bucket_deleted(scylla_only, rest_api, test_table_s, s3, backup_bucket):
    client = enable_pitr(test_table_s)
    test_table_s.put_item(Item={'p': random_string()})
    with paused_exports(rest_api, CONVERSION_PAUSE_INJECTION):
        with new_s3_bucket(s3) as bucket:
            export_arn = client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s), S3Bucket=bucket,
                    ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn']
            # The bucket is deleted while a conversion waits, so the conversion is what fails.
            wait_for_injection_enter(rest_api, CONVERSION_PAUSE_INJECTION)
            # The request wrote the _started object.
            for o in s3.list_objects_v2(Bucket=bucket).get('Contents', []):
                delete_object(s3, bucket, o['Key'])
            s3.delete_bucket(Bucket=bucket)
    desc = wait_for_export(client, export_arn)
    assert desc['ExportStatus'] == 'FAILED', desc
    assert desc['FailureCode'] == 'S3NoSuchBucket'
    assert backup_objects(s3, backup_bucket, export_arn) == []
    assert export_id_of(export_arn) not in snapshot_tags(rest_api)


# Test that an export deletes its backup and its snapshot when it ends, and that it keeps the backup
# with alternator_export_keep_backup. The export reads the option when it ends, so an operator can
# change it during the export: the test sets it while the export waits before its snapshot.
@pytest.mark.parametrize('keep_backup', [False, True])
def test_export_backup_deleted(cql, scylla_only, rest_api, test_table_s, s3, backup_bucket, keep_backup):
    client = enable_pitr(test_table_s)
    test_table_s.put_item(Item={'p': random_string(), 'a': 1})
    cql.execute(f"ALTER CLUSTER WITH alternator_export_keep_backup = {'false' if keep_backup else 'true'}")
    try:
        with new_s3_bucket(s3) as bucket:
            with paused_exports(rest_api):
                desc = client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s), S3Bucket=bucket,
                        ClientToken=str(uuid.uuid4()))['ExportDescription']
                wait_for_injection_enter(rest_api, EXPORT_PAUSE_INJECTION)
                cql.execute(f"ALTER CLUSTER WITH alternator_export_keep_backup = {'true' if keep_backup else 'false'}")
            assert wait_for_export(client, desc['ExportArn'])['ExportStatus'] == 'COMPLETED'
            objects = backup_objects(s3, backup_bucket, desc['ExportArn'])
            assert bool(objects) == keep_backup, objects
            assert export_id_of(desc['ExportArn']) not in snapshot_tags(rest_api)
    finally:
        cql.execute("ALTER CLUSTER WITH alternator_export_keep_backup = NULL")


# Test that an export holds each item once, in its latest version: the export merges the SSTables of
# the table, so an overwritten item, an item with a removed attribute and a deleted item show as they
# are now. The flushes make several SSTables, which the merge reads together. With indexes, the key
# attributes of the indexes are in columns of their own, and the export holds the items of the table
# only.
@pytest.mark.parametrize('indexes', [False, True], ids=['no_indexes', 'indexes'])
def test_export_latest_versions(dynamodb, scylla_only, rest_api, s3, indexes):
    index_attributes = [{'AttributeName': 'v', 'AttributeType': 'S'}, {'AttributeName': 'x', 'AttributeType': 'N'}]
    index_parameters = {
        'GlobalSecondaryIndexes': [{'IndexName': 'gsi', 'KeySchema': [{'AttributeName': 'v', 'KeyType': 'HASH'}],
                'Projection': {'ProjectionType': 'ALL'}}],
        'LocalSecondaryIndexes': [{'IndexName': 'lsi', 'KeySchema': [{'AttributeName': 'p', 'KeyType': 'HASH'},
                {'AttributeName': 'x', 'KeyType': 'RANGE'}], 'Projection': {'ProjectionType': 'ALL'}}],
    }
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}, {'AttributeName': 'c', 'KeyType': 'RANGE'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}, {'AttributeName': 'c', 'AttributeType': 'N'}]
                    + (index_attributes if indexes else []),
            **(index_parameters if indexes else {})) as table:
        def flush():
            requests.post(f'{rest_api}/storage_service/keyspace_flush/alternator_{table.name}', params={'cf': table.name},
                    timeout=60).raise_for_status()
        for i in range(10):
            table.put_item(Item={'p': f'p{i % 3}', 'c': i, 'v': 'old', 'x': i, 'b': b'bytes', 'l': [1, 'two'], 'm': {'k': True}})
        flush()
        for i in range(0, 10, 2):
            table.put_item(Item={'p': f'p{i % 3}', 'c': i, 'v': 'new'})
        table.update_item(Key={'p': 'p1', 'c': 1}, UpdateExpression='REMOVE x')
        table.delete_item(Key={'p': 'p0', 'c': 3})
        flush()
        table.update_item(Key={'p': 'p2', 'c': 5}, UpdateExpression='SET v = :v', ExpressionAttributeValues={':v': 'newest'})
        expected = {(item['p'], item['c']): item for item in full_scan(table)}
        client = table.meta.client
        with new_s3_bucket(s3) as bucket:
            desc = client.export_table_to_point_in_time(TableArn=get_table_arn(table), S3Bucket=bucket,
                    ClientToken=str(uuid.uuid4()))['ExportDescription']
            desc = wait_for_export(client, desc['ExportArn'])
            assert desc['ExportStatus'] == 'COMPLETED', desc
            exported = read_exported_items(s3, bucket, desc)
        assert len(exported) == len(expected)
        assert {(item['p'], item['c']): item for item in exported} == expected


# Test that the rows of an export expire: the export row 90 days after the export started, as
# DynamoDB keeps exports for 90 days, and the ClientToken row 8 hours after the export ended. A
# write of a row without its TTL makes a row that never expires.
def test_export_rows_expire(cql, scylla_only, test_table_s, s3):
    client = enable_pitr(test_table_s)
    token = str(uuid.uuid4())
    with new_s3_bucket(s3) as bucket:
        export_arn = client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s), S3Bucket=bucket,
                ClientToken=token)['ExportDescription']['ExportArn']
        assert wait_for_export(client, export_arn)['ExportStatus'] == 'COMPLETED'
    [ttl] = [row.ttl for row in cql.execute("SELECT export_arn, TTL(export_status) AS ttl FROM system.alternator_exports")
             if row.export_arn == export_arn]
    assert 89 * 24 * 3600 < ttl <= 90 * 24 * 3600
    [row] = cql.execute("SELECT TTL(export_id) AS ttl FROM system.alternator_export_client_tokens WHERE client_token = %s", [token])
    assert 7 * 3600 < row.ttl <= 8 * 3600
