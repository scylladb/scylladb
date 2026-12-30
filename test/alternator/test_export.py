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
import random
import re

from botocore.exceptions import ClientError
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.util import uuid_from_time
from contextlib import contextmanager, ExitStack, nullcontext

from test.alternator.util import (error_injection_supported, get_table_arn, is_aws, manual_request, ManualRequestError, new_test_table, create_test_table, random_string,
                                  scylla_inject_error, unique_table_name, wait_for_injection_enter)
from test.pylib.skip_types import skip_env

# Bucket names allow neither uppercase letters nor underscores, so
# unique_table_name() cannot be used.
def unique_bucket_name():
    return f"alternator-export-test-{uuid.uuid4().hex[:12]}"

# An S3 client in the "dynamodb" fixture's region. DynamoDB allows a bucket
# in another region, but keeping it in the table's region saves cost and
# latency. On Scylla, the tests use no S3 server, because Alternator does not
# write to S3 yet.
def make_s3_client(dynamodb):
    if is_aws(dynamodb):
        return boto3.client('s3', region_name=dynamodb.meta.client.meta.region_name)
    raise NotImplementedError('Alternator does not write to S3 yet, so the tests use no S3 server on Scylla')

# An S3 client for the bucket of a test. See make_s3_client(). Only the tests
# that read the objects of an export use it.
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


# The schema of a table with a string partition key `p` and no sort key.
table_s_schema = {'KeySchema': [{'AttributeName': 'p', 'KeyType': 'HASH'}],
                  'AttributeDefinitions': [{'AttributeName': 'p', 'AttributeType': 'S'}]}

def new_table_s(dynamodb):
    return new_test_table(dynamodb, **table_s_schema)


# This creates an empty table with string partition key and no sort key. We do
# not use the shared test_table_s fixture because exports may take longer for a
# table with data written by other tests.
@pytest.fixture(scope='module')
def test_table_s_for_export_only(dynamodb):
    table = create_test_table(dynamodb, **table_s_schema)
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


# ---------------------------------------------------------------------------
# ExportTableToPointInTime tests
# ---------------------------------------------------------------------------

# Test that ExportTableToPointInTime starts an export and returns an
# ExportDescription with expected fields.
@pytest.mark.xfail(reason="Not yet implemented on Scylla")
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


# Test that an export stays after the deletion of its table. DescribeExport still describes the export,
# with the TableArn and the TableId of the deleted table. ListExports with the TableArn of the deleted
# table answers without ExportSummaries. ListExports without TableArn still lists the export.
# Amazon seems to delete the table asynchronously - after the delete request, the table exists for some time and export still goes on
# (IN_PROGRESS status). Once the table gets actually deleted the export status (asynchronously) goes to FAILED / COMPLETED.
# Note, that it's theoritically possible in this test to complete an export before the table actually gets deleted.
# The bucket does not exist, because the test needs only the record of the export. Alternator records
# the export as FAILED, because it does not export the table yet.
def test_export_start_and_delete_table(dynamodb):
    bucket = unique_bucket_name()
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
        table_id = desc['TableId']
        assert desc['ExportStatus'] in ('IN_PROGRESS', 'COMPLETED', 'FAILED')
        assert desc['TableArn'] == table_arn
        assert desc['S3Bucket'] == bucket
        assert desc['ExportFormat'] == 'DYNAMODB_JSON'  # default format is DYNAMODB_JSON
        assert 'ExportType' not in desc # default is FULL_EXPORT, but AWS does not return it in the response for some reason.

    client.get_waiter('table_not_exists').wait(TableName=table.name, WaiterConfig={'Delay': 2})

    # ListExports for the ARN of the deleted table answers without ExportSummaries. Without the
    # filter, it still lists the export.
    assert 'ExportSummaries' not in client.list_exports(TableArn=table_arn)
    assert export_arn in [ex['ExportArn'] for ex in iterate_over_exports(client)]

    desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
    assert desc['ExportArn'] == export_arn
    assert desc['TableArn'] == table_arn
    assert desc['TableId'] == table_id
    assert desc['S3Bucket'] == bucket
    # We might be fast enough here to still get IN_PROGRESS (rare, but happens)
    assert desc['ExportStatus'] in ('IN_PROGRESS', 'COMPLETED', 'FAILED')
    assert 'StartTime' in desc
    assert 'ExportFormat' in desc


# Test that ExportTableToPointInTime starts an export and returns an
# ExportDescription with expected fields. Wait for completion and verify that final description
# is also valid.
@pytest.mark.xfail(reason="Not yet implemented on Scylla")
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
# Test for ION will skip S3 file content verification for now until we get python ion library set up for testing -
#   directory content will still be verified and as will be manifest files.
# Test is parameterized to run with both supported export formats and with/without S3 prefix.
@pytest.mark.xfail(reason="Not yet implemented on Scylla")
@pytest.mark.parametrize('s3_prefix_value', [None, 'dira/dirb/dirc'])
@pytest.mark.parametrize('export_format_value', ['DYNAMODB_JSON', 'ION'])
def test_export_with_data_full(dynamodb, s3, s3_prefix_value, export_format_value):
    with new_test_table(dynamodb,
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
    ) as table:
        # Insert some items
        inserted_items_as_text = []

        num_items = 10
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
                # Every entry must start with `s3_prefix_value`
                for p in s3_prefix_value.split('/'):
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

            # Next is some unique-str (randomly choosen by AWS) - there must be an single entry, so we just take it.
            assert len(root_dir) == 1
            root_dir = next(iter(root_dir.values()))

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

            assert 's3Prefix' in manifest_summary
            assert 's3SseAlgorithm' in manifest_summary
            assert 's3SseKmsKeyId' in manifest_summary
            assert 'manifestFilesS3Key' in manifest_summary
            assert get_content_by_path(manifest_summary['manifestFilesS3Key']) == root_dir['manifest-files.json']

            assert 'billedSizeBytes' in manifest_summary
            assert manifest_summary['billedSizeBytes'] >= 0

            assert 'itemCount' in manifest_summary
            assert manifest_summary['itemCount'] == num_items

            assert 'outputFormat' in manifest_summary
            assert manifest_summary['outputFormat'] == export_format_value


# Test that a retry with the same ClientToken and the same parameters gets the same export, also if
# only the first request, or only the retry, has a parameter with its default value. If only the first
# request has ExportType with its default value, DynamoDB reports a conflict, and Alternator returns the
# same export. In all other cases DynamoDB also makes a parameter with its default value equal to the
# absent parameter.
@pytest.mark.parametrize('defaults', [{}, {'ExportFormat': 'DYNAMODB_JSON'}, {'ExportType': 'FULL_EXPORT'},
                                      {'ExportFormat': 'DYNAMODB_JSON', 'ExportType': 'FULL_EXPORT'}],
                         ids=['same', 'ExportFormat', 'ExportType', 'both'])
@pytest.mark.parametrize('defaults_in_retry', [True, False], ids=['in_retry', 'in_first'])
def test_export_client_token_idempotent(test_table_s, defaults, defaults_in_retry):
    client = enable_pitr(test_table_s)
    if is_aws(client) and 'ExportType' in defaults and not defaults_in_retry:
        pytest.xfail('DynamoDB reports a conflict')
    request = {'TableArn': get_table_arn(test_table_s), 'S3Bucket': unique_bucket_name(), 'ClientToken': str(uuid.uuid4())}
    first, retry = (request, request | defaults) if defaults_in_retry else (request | defaults, request)
    desc1 = client.export_table_to_point_in_time(**first)['ExportDescription']
    desc2 = client.export_table_to_point_in_time(**retry)['ExportDescription']
    assert desc1['ExportArn'] == desc2['ExportArn']
    assert desc1['ClientToken'] == desc2['ClientToken'] == request['ClientToken']


# Test that a retry gets TableNotFoundException after the source table was deleted. As DynamoDB
# does, Alternator checks the table before the ClientToken, so the retry does not find its export.
def test_export_client_token_after_table_deleted(dynamodb):
    token = str(uuid.uuid4())

    with new_table_s(dynamodb) as table:
        client = enable_pitr(table)
        request = {'TableArn': get_table_arn(table), 'S3Bucket': unique_bucket_name(), 'ClientToken': token}
        client.export_table_to_point_in_time(**request)

    client.get_waiter('table_not_exists').wait(TableName=table.name, WaiterConfig={'Delay': 2})

    with pytest.raises(ClientError, match='TableNotFoundException.*not found'):
        client.export_table_to_point_in_time(**request)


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


# Test that two requests with the same ClientToken and the same parameters, in a different order of
# the members, get the same export.
def test_export_client_token_idempotent_different_order_of_members(dynamodb, test_table_s):
    enable_pitr(test_table_s)
    request = {'TableArn': get_table_arn(test_table_s), 'S3Bucket': unique_bucket_name(), 'ClientToken': str(uuid.uuid4())}
    # json.dumps keeps the order of the dict, so the second request has the members in the reverse order.
    resp1 = manual_request(dynamodb, 'ExportTableToPointInTime', json.dumps(request))
    resp2 = manual_request(dynamodb, 'ExportTableToPointInTime', json.dumps(dict(reversed(request.items()))))
    assert resp1['ExportDescription']['ExportArn'] == resp2['ExportDescription']['ExportArn']
    assert resp1['ExportDescription']['ClientToken'] == resp2['ExportDescription']['ClientToken'] == request['ClientToken']


# Following tests check idempotency of export with respect to ClientToken - they verify that
# if we change some parameter of the export but keep the same ClientToken,
# the second call will fail with ExportConflictException.
# Note: we postpone test for `S3SseKmsKeyId` (due to complexity of setting up KMS)

# Test that trying to export a different table reusing the same client token fails with ExportConflictException.
def test_export_client_token_changed_export_format(dynamodb, test_table_s, test_table_s_2, request):
    client1 = enable_pitr(test_table_s)
    table_arn1 = get_table_arn(test_table_s)
    client2 = enable_pitr(test_table_s_2)
    table_arn2 = get_table_arn(test_table_s_2)
    token = str(uuid.uuid4())
    bucket = unique_bucket_name()

    client1.export_table_to_point_in_time(
        TableArn=table_arn1,
        S3Bucket=bucket,
        ExportFormat='DYNAMODB_JSON',
        ClientToken=token,
    )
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
@pytest.mark.parametrize("param_values", [
    ('ExportFormat', 'DYNAMODB_JSON', 'ION'),
    ('S3Bucket', unique_bucket_name(), unique_bucket_name()),
    ('S3BucketOwner', None, '000000000000'),
    ('S3Prefix', None, 'prefix' ),
    ('S3SseAlgorithm', 'AES256', 'KMS'),
])
def test_export_client_token_some_value_changed(dynamodb, test_table_s, param_values, request):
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

    client = enable_pitr(test_table_s)
    request_args = {'TableArn': get_table_arn(test_table_s), 'ClientToken': str(uuid.uuid4()),
                    'S3Bucket': unique_bucket_name(), param_name: first_param_value}
    # A parameter with the value None is not in the request.
    def export(args):
        return client.export_table_to_point_in_time(**{k: v for k, v in args.items() if v is not None})
    export(request_args)
    if param_name in ('ExportFormat', 'S3BucketOwner'):
        mark_unsupported_on_scylla()
    with pytest.raises(ClientError, match='ExportConflictException.*Duplicate request detected'):
        export(request_args | {param_name: second_param_value})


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
    ('ValidationException', 'ClientToken', '[cC]lientToken', '\u00e9' * 981),  # 981 characters, 1962 bytes
    ('ValidationException', 'ExportFormat', '[eE]xportFormat', ''),
    ('ValidationException', 'ExportFormat', '[eE]xportFormat', 'QWERTY'),
    ('InvalidExportTimeException', 'ExportTime', 'Export ?Time', -1),
    ('ValidationException', 'S3Prefix', '[sS]3Prefix', ''),
    ('ValidationException', 'S3Prefix', '[sS]3 ?Prefix', 'ab'),
    ('ValidationException', 'S3Prefix', '[sS]3 ?Prefix', 'p' * 949),
    ('ValidationException', 'S3Prefix', '[sS]3 ?Prefix', 'a\u00e9'),  # 2 characters, 3 bytes
    ('ValidationException', 'S3Bucket', '[sS]3Bucket', ''),
    ('ValidationException', 'S3Bucket', '[sS]3Bucket', 'ab'),
    ('ValidationException', 'S3Bucket', '[sS]3Bucket', 'a' * 256),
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
def test_export_bad_s3_bucket(test_table_s, bucket):
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    # (?s) - DOTALL flag, because error message will have newline in it. Without the flag .* part of the regex
    # won't consume newline
    with pytest.raises(ClientError, match='(?s)ValidationException.*[sS]3Bucket'):
        client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=bucket)


# The same for S3Prefix. Alternator accepts the characters that DynamoDB accepts in a prefix, but it
# refuses each "." or ".." segment between slashes: an HTTP server or proxy can resolve such a
# segment, and then the export writes elsewhere than DescribeExport reports, for example to another
# bucket with "../". DynamoDB refuses only a ".." segment that goes above the start of the prefix, with
# "/" or "\" as the separator, and a prefix of fewer than 3 characters. So the cases that DynamoDB
# accepts run only on Alternator. Both refuse the characters that XML 1.0 does not allow. The bucket does
# not exist.
@pytest.mark.parametrize('prefix, also_on_aws', [
    ('..', True),                           # DynamoDB: fewer than 3 characters
    ('../alternator-export-test', True),    # DynamoDB: "must not contain path traversal segments"
    ('alternator/./export', False),
    ('alternator/..', False),
    ('\x00abc', True),
    ('ab\x08c', True),
    ('ab\x0b', True),
    ('ab\x0c', True),
    ('ab\x0e', True),
    ('ab\x1f', True),
    ('ab\ufffe', True),
    ('ab\uffff', True),
], ids=['dot_dot', 'parent', 'inner_dot', 'trailing_dot_dot', 'U+0000', 'U+0008', 'U+000B', 'U+000C', 'U+000E', 'U+001F', 'U+FFFE', 'U+FFFF'])
def test_export_bad_s3_prefix(dynamodb, test_table_s, prefix, also_on_aws):
    if not also_on_aws and is_aws(dynamodb):
        skip_env('Scylla-only feature not supported by AWS')
    client = enable_pitr(test_table_s)
    with pytest.raises(ClientError, match='ValidationException.*[sS]3 ?Prefix'):
        client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s),
                S3Bucket=unique_bucket_name(), S3Prefix=prefix)


# Test the limits of DynamoDB on the accepted side: a ClientToken of 1024 characters, and of 1012
# characters with 1960 bytes of UTF-8; an S3Prefix of 3 and of 948 characters, of 3 characters with
# 4 bytes, and of 474 characters with 948 bytes; an S3Prefix with a segment of three dots, and with
# a name that starts with two dots, which are not "." or ".." segments; an S3Prefix with
# characters next to those that XML 1.0 does not allow; an S3Bucket of 255 characters. The ClientToken of
# each request starts with a UUID, so that each test run uses new tokens.
@pytest.mark.parametrize('params', [
    {'ClientToken': 't' * (1024 - 32)},
    {'ClientToken': 'a' * 32 + '\u00e9' * 948},
    {'S3Prefix': 'ppp'},
    {'S3Prefix': 'p' * 948},
    {'S3Prefix': 'ab\u00e9'},
    {'S3Prefix': '\u00e9' * 474},
    {'S3Prefix': '.../abc'},
    {'S3Prefix': '..a'},
    {'S3Prefix': '\t\n\r \x7f\x80\ufffd\U0001ffff'},
    {'S3Bucket': 'a' * 255},
], ids=['token_1024', 'token_1012_chars_1960_bytes', 'prefix_3', 'prefix_948', 'prefix_3_chars_4_bytes',
        'prefix_474_chars_948_bytes', 'prefix_three_dots', 'prefix_two_dots_and_a_letter', 'prefix_xml_characters', 'bucket_255'])
def test_export_limits_accepted(test_table_s, params):
    client = enable_pitr(test_table_s)
    if 'ClientToken' in params:
        params = {'ClientToken': uuid.uuid4().hex + params['ClientToken']}
    request = {'TableArn': get_table_arn(test_table_s), 'S3Bucket': unique_bucket_name(), 'ClientToken': str(uuid.uuid4())} | params
    # Not manual_request(): the response has no charset, and requests can guess a wrong one for
    # non-ASCII text. boto3 reads the response as UTF-8, as DynamoDB sends it.
    desc = client.export_table_to_point_in_time(**request)['ExportDescription']
    for name, value in params.items():
        assert desc[name] == value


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
def test_export_incremental_export_time_too_close(test_table_s, request):
    if not is_aws(test_table_s.meta.client):
        request.node.add_marker(pytest.mark.xfail(reason="INCREMENTAL_EXPORT is not supported on scylla"))
    client1 = enable_pitr(test_table_s)
    table_arn1 = get_table_arn(test_table_s)
    token = str(uuid.uuid4())
    export_time = int(datetime.datetime.now().timestamp())
    bucket = unique_bucket_name()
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
def test_export_client_token_changed_incremental_export_spec_fields(test_table_s, request):
    if not is_aws(test_table_s.meta.client):
        request.node.add_marker(pytest.mark.xfail(reason="INCREMENTAL_EXPORT is not supported on scylla"))
    client = enable_pitr(test_table_s)
    export_time = int(datetime.datetime.now().timestamp())
    min_export_time_diff = 1

    if is_aws(client):
        min_export_time_diff = 15 * 60
        # Amazon requires from and to times to be at least 15 minutes apart and we can't set to time in the future, so we need to wait.
        # ExportToTime is 1 second after the 15 minutes. The 62 seconds more keep ExportToTime more than
        # 1 minute in the past, so the clock of DynamoDB can be up to 1 minute behind.
        time.sleep(min_export_time_diff + 62)

    request_args = {'TableArn': get_table_arn(test_table_s), 'S3Bucket': unique_bucket_name(),
                    'ClientToken': str(uuid.uuid4()), 'ExportType': 'INCREMENTAL_EXPORT'}
    spec = {'ExportFromTime': export_time, 'ExportToTime': export_time + min_export_time_diff + 1,
            'ExportViewType': 'NEW_IMAGE'}
    client.export_table_to_point_in_time(IncrementalExportSpecification=spec, **request_args)
    # One test with a loop, not a parametrized test: on DynamoDB each test waits 15 minutes.
    for change in [{'ExportFromTime': export_time + 1},
                   {'ExportToTime': export_time + min_export_time_diff},
                   {'ExportViewType': 'NEW_AND_OLD_IMAGES'}]:
        with pytest.raises(ClientError, match='ExportConflictException.*Duplicate request detected'):
            client.export_table_to_point_in_time(IncrementalExportSpecification=spec | change, **request_args)


# Test that starts two exports on the same table (boto generates a different ClientToken for each)
def test_export_two_exports_without_client_token(test_table_s):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)
    bucket = unique_bucket_name()

    resp1 = client.export_table_to_point_in_time(
        TableArn=table_arn,
        S3Bucket=bucket
    )
    resp2 = client.export_table_to_point_in_time(
        TableArn=table_arn,
        S3Bucket=bucket
    )
    assert resp1['ExportDescription']['ExportArn'] != resp2['ExportDescription']['ExportArn']
    # The ExportArn is the TableArn, "/export/", and an id: the StartTime in milliseconds (14 digits),
    # a dash, and 8 hex digits.
    for desc in [resp1['ExportDescription'], resp2['ExportDescription']]:
        prefix, export_id = desc['ExportArn'].rsplit('/export/', 1)
        assert prefix == table_arn
        assert re.fullmatch(r'\d{14}-[0-9a-f]{8}', export_id)
        start_time = client.describe_export(ExportArn=desc['ExportArn'])['ExportDescription']['StartTime']
        assert int(export_id.split('-')[0]) == round(start_time.timestamp() * 1000)


# Test that trying to export from two tables using the same client token fails.
def test_export_client_token_doesnt_work_on_two_tables(test_table_s, test_table_s_2):
    client1 = enable_pitr(test_table_s)
    table_arn1 = get_table_arn(test_table_s)
    client2 = enable_pitr(test_table_s_2)
    table_arn2 = get_table_arn(test_table_s_2)
    token = str(uuid.uuid4())
    bucket = unique_bucket_name()

    client1.export_table_to_point_in_time(
        TableArn=table_arn1,
        S3Bucket=bucket,
        ClientToken=token,
    )
    with pytest.raises(ClientError, match='ExportConflictException.*Duplicate request detected'):
        client2.export_table_to_point_in_time(
            TableArn=table_arn2,
            S3Bucket=bucket,
            ClientToken=token,
        )


# Test that requests with the same ClientToken which arrive at the same time start one export. This
# is the case of an SDK retry that overlaps the first request. One group0 command checks the token
# and writes the export, so only one of the requests starts an export. On Scylla, both requests wait
# after their own lookup of the token, so that both reach the group0 command. A release build has no
# error injections, so there the requests only run at the same time.
# The table is new, so ListExports of the table lists only the exports of this test.
# With another S3Bucket, the second request gets ExportConflictException.
@pytest.mark.parametrize('same_request', [True, False], ids=['same_request', 'other_bucket'])
def test_export_client_token_concurrent_requests(dynamodb, optional_rest_api, same_request):
    with new_table_s(dynamodb) as table:
        client = enable_pitr(table)
        table_arn = get_table_arn(table)
        request = {'TableArn': table_arn, 'S3Bucket': unique_bucket_name(), 'ClientToken': str(uuid.uuid4())}
        requests = [request, request if same_request else request | {'S3Bucket': unique_bucket_name()}]
        # Returns None for a conflict.
        def start_export(request):
            try:
                return client.export_table_to_point_in_time(**request)['ExportDescription']['ExportArn']
            except ClientError as e:
                assert e.response['Error']['Code'] == 'ExportConflictException'
                return None
        can_wait = optional_rest_api and error_injection_supported(optional_rest_api)
        injection = scylla_inject_error(optional_rest_api, 'alternator_export_before_accept') if can_wait else nullcontext()
        # The injection ends before the pool waits for its threads, and the disabled injection releases
        # both requests.
        with ThreadPoolExecutor(max_workers=2) as pool, injection:
            futures = [pool.submit(start_export, r) for r in requests]
            if can_wait:
                wait_for_injection_enter(optional_rest_api, 'alternator_export_before_accept', count=2)
        arns = [f.result() for f in futures]
        [listed] = [summary['ExportArn'] for summary in client.list_exports(TableArn=table_arn)['ExportSummaries']]
        assert collections.Counter(arns) == collections.Counter([listed, listed if same_request else None])


# The clock of DynamoDB can be behind the clock of the client, and DynamoDB refuses an ExportTime in
# the future. So on DynamoDB, a test sends an ExportTime at least this many seconds in the past.
aws_clock_margin = 10


# Test that a retry compares ExportTime as DynamoDB does: its presence, and its value in whole
# milliseconds. The loop repeats requests whose ExportTime has 7 fraction digits. Such a number can
# change when a server prints it and parses it again. The requests are written out, because boto3
# sends ExportTime in whole seconds.
def test_export_client_token_export_time(dynamodb, test_table_s_for_export_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    # DynamoDB exports only from its point-in-time recovery window, which can start after the
    # fixture sees recovery enabled. Alternator reports no such window.
    pitr = client.describe_continuous_backups(TableName=test_table_s_for_export_only.name)['ContinuousBackupsDescription']
    earliest = pitr['PointInTimeRecoveryDescription'].get('EarliestRestorableDateTime')
    margin = aws_clock_margin if is_aws(dynamodb) else 2
    t0 = max(int(time.time()) - margin, int(earliest.timestamp()) + 1 if earliest else 0)
    time.sleep(max(0, t0 + margin - time.time()))
    bucket = unique_bucket_name()
    def export(token, **export_time):
        payload = json.dumps({'TableArn': table_arn, 'S3Bucket': bucket, 'ClientToken': token, **export_time})
        return manual_request(dynamodb, 'ExportTableToPointInTime', payload)['ExportDescription']['ExportArn']
    token = str(uuid.uuid4())
    arn = export(token, ExportTime=t0)
    assert export(token, ExportTime=float(t0)) == arn
    assert export(token, ExportTime=t0 + 0.0001) == arn
    for other in [{'ExportTime': t0 + 0.001}, {'ExportTime': t0 - 1}, {}]:
        with pytest.raises(ManualRequestError, match='ExportConflictException'):
            export(token, **other)
    rnd = random.Random(1)
    for _ in range(5 if is_aws(dynamodb) else 20):
        token = str(uuid.uuid4())
        export_time = t0 + rnd.randrange(10**7) / 10**7
        assert export(token, ExportTime=export_time) == export(token, ExportTime=export_time)


# Test that a retry gets its export after its ExportTime became older than 5 minutes. Alternator
# checks the age of ExportTime after the lookup of the ClientToken. A new request with the same
# ExportTime is refused. DynamoDB has no such limit of the age of ExportTime. The test does not wait:
# it makes the ExportTime of the stored request older by CQL.
def test_export_client_token_retry_after_export_time_window(dynamodb, cql, test_table_s, scylla_only):
    now = int(time.time())
    request = {'TableArn': get_table_arn(test_table_s), 'S3Bucket': unique_bucket_name(), 'ClientToken': str(uuid.uuid4()),
               'ExportTime': now}
    def export(**changes):
        return manual_request(dynamodb, 'ExportTableToPointInTime', json.dumps(request | changes))['ExportDescription']
    first = export()
    old = now - 3600
    [row] = cql.execute('SELECT request FROM system.alternator_export_client_tokens WHERE client_token = %s', [request['ClientToken']])
    stored = json.loads(row.request)
    assert stored['ExportTime'] == now * 1000
    cql.execute('UPDATE system.alternator_export_client_tokens SET request = %s WHERE client_token = %s',
                [json.dumps(stored | {'ExportTime': old * 1000}), request['ClientToken']])
    with pytest.raises(ManualRequestError, match='InvalidExportTimeException'):
        export(ExportTime=old, ClientToken=str(uuid.uuid4()))
    assert export(ExportTime=old) == first


# Test that a retry can name the table with another ARN that Alternator accepts, because Alternator does
# not check all parts of an ARN. The export keeps the ARN that DescribeTable shows.
def test_export_client_token_other_arn_of_table(test_table_s, scylla_only):
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    other_arn = arn_with_part(table_arn, 4, '123456789012')
    assert other_arn != table_arn
    request = {'S3Bucket': unique_bucket_name(), 'ClientToken': str(uuid.uuid4())}
    first = client.export_table_to_point_in_time(TableArn=other_arn, **request)['ExportDescription']
    assert first['TableArn'] == table_arn
    assert client.export_table_to_point_in_time(TableArn=table_arn, **request)['ExportDescription'] == first


# Test an export of a table that is deleted, and then created again with the same name. An ExportArn and a
# ClientToken name the table, and not its id. So the new table lists the export of the old table, and a
# retry gets that export. TableId shows that the export is of the old table. This was not checked on
# DynamoDB.
def test_export_of_table_created_again(dynamodb, scylla_only):
    request = {'S3Bucket': unique_bucket_name(), 'ClientToken': str(uuid.uuid4())}
    with new_table_s(dynamodb) as table:
        client = enable_pitr(table)
        name = table.name
        table_arn = get_table_arn(table)
        old_id = client.describe_table(TableName=name)['Table']['TableId']
        first = client.export_table_to_point_in_time(TableArn=table_arn, **request)['ExportDescription']
    table = create_test_table(dynamodb, name=name, **table_s_schema)
    try:
        assert client.describe_table(TableName=name)['Table']['TableId'] != old_id
        assert first['TableId'] == old_id
        assert client.describe_export(ExportArn=first['ExportArn'])['ExportDescription'] == first
        assert [e['ExportArn'] for e in iterate_over_exports(client, table_arn)] == [first['ExportArn']]
        assert client.export_table_to_point_in_time(TableArn=table_arn, **request)['ExportDescription'] == first
    finally:
        table.delete()


# Test a table that is deleted, and created again with the same name, after the request found it and before
# group0 records the export. The request must fail: it must not record an export of the old table.
def test_export_table_created_again_during_request(dynamodb, optional_rest_api, scylla_only):
    injection = 'alternator_export_before_accept'
    table = create_test_table(dynamodb, **table_s_schema)
    try:
        client = enable_pitr(table)
        table_arn = get_table_arn(table)
        with ThreadPoolExecutor(max_workers=1) as pool, scylla_inject_error(optional_rest_api, injection):
            export = pool.submit(client.export_table_to_point_in_time, TableArn=table_arn, S3Bucket=unique_bucket_name())
            wait_for_injection_enter(optional_rest_api, injection)
            table.delete()
            table = create_test_table(dynamodb, name=table.name, **table_s_schema)
        with pytest.raises(ClientError, match='TableNotFoundException'):
            export.result()
        assert client.list_exports(TableArn=table_arn)['ExportSummaries'] == []
    finally:
        table.delete()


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
@pytest.mark.xfail(reason="Not yet implemented on Scylla")
def test_export_nonexistent_bucket(test_table_s):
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
def test_export_failed_does_not_reserve_client_token(test_table_s, invalid, error):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)
    token = str(uuid.uuid4())
    invalid_value = {
        'S3Bucket': '',
        'ExportFormat': 'QWERTY',
        'ExportTime': datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=10),
    }[invalid]

    request = {'TableArn': table_arn, 'S3Bucket': unique_bucket_name(), 'ClientToken': token}
    listed_before = {ex['ExportArn'] for ex in iterate_over_exports(client, table_arn)}

    with pytest.raises(ClientError, match=error):
        client.export_table_to_point_in_time(**{**request, invalid: invalid_value})

    # The rejected request did not write an export...
    assert {ex['ExportArn'] for ex in iterate_over_exports(client, table_arn)} == listed_before
    # ...and did not reserve its ClientToken, so the corrected request starts an export.
    desc = client.export_table_to_point_in_time(**request)['ExportDescription']
    assert desc['ClientToken'] == token
    assert desc['ExportArn'] not in listed_before


# ---------------------------------------------------------------------------
# DescribeExport tests
# ---------------------------------------------------------------------------

# Test that DescribeExport returns the full ExportDescription for a
# known export.
@pytest.mark.xfail(reason="Not yet implemented on Scylla")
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
# ExportNotFoundException, whether the table it names exists or not. The id of an existing export
# with the ARN of another table, or with upper-case hex digits, is not the ARN of that export.
def test_describe_export_unknown(test_table_s):
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    # The id of an export that exists, with the ARN of a table that does not exist, and in upper case.
    # If the id has no hex letter, the upper case is the same id, and that case does not apply.
    existing_id = client.export_table_to_point_in_time(TableArn=table_arn,
            S3Bucket=unique_bucket_name())['ExportDescription']['ExportArn'].rsplit('/', 1)[1]
    export_arns = [f'{table_arn}/export/{unknown_export_id()}', f'{table_arn}_nonexistent/export/{unknown_export_id()}',
                   f'{table_arn}_nonexistent/export/{existing_id}']
    if existing_id.upper() != existing_id:
        export_arns.append(f'{table_arn}/export/{existing_id.upper()}')
    for export_arn in export_arns:
        with pytest.raises(ClientError, match=f'ExportNotFoundException.*{re.escape(export_arn)}') as error:
            client.describe_export(ExportArn=export_arn)
        assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 400


# An ARN with the part at `index` - arn, partition, service, region, account, resource - replaced by
# `value`, or dropped if `value` is None.
def arn_with_part(arn, index, value):
    parts = arn.split(':', 5)
    parts[index:index + 1] = [] if value is None else [value]
    return ':'.join(parts)


# The ARN of an export of `table` that does not exist; `table` itself may exist.
def unknown_export_arn(table):
    return f'{get_table_arn(table)}/export/{unknown_export_id()}'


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
# with `@` before the table name: `@` is a character that a table name cannot have. A valid table name gives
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
def test_list_exports_contains_export(test_table_s):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)

    response = client.export_table_to_point_in_time(
        TableArn=table_arn,
        S3Bucket=unique_bucket_name(),
    )
    export_arn = response['ExportDescription']['ExportArn']

    for filter_table_arn in [table_arn, None]:
        for e in iterate_over_exports(client, filter_table_arn):
            if e['ExportArn'] == export_arn:
                break
        else:
            pytest.fail(f"Export {export_arn} not found in ListExports with TableArn={filter_table_arn}")


# Test that ListExports pagination via MaxResults and NextToken works.
def test_list_exports_pagination(dynamodb):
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
                resp = client.export_table_to_point_in_time(
                    TableArn=table_arn,
                    S3Bucket=unique_bucket_name(),
                    S3Prefix=f'prefix-{uuid.uuid4()}',
                    ClientToken=str(uuid.uuid4()),
                )
                export_arns.append(resp['ExportDescription']['ExportArn'])

        # List with max_results set to 4, so we get some pagination.
        all_arns_by_table = collections.defaultdict(list)
        all_arns = []
        for summary in iterate_over_exports(client, max_results=4):
            assert 'ExportArn' in summary
            sm = summary["ExportArn"]
            all_arns.append(sm)

            # It seems ARNS are reversed (newest first), but only for the same table
            x = sm.find('/export/')
            assert x >= 0, sm
            arn_up_to_table = sm[:x]
            t = all_arns_by_table[arn_up_to_table]
            assert not t or sm < t[-1], (sm, t)
            t.append(sm)

        # we're not filtering, so we will get more stuff in the list, but at least all our exports should be there
        assert len(set(all_arns)) == len(all_arns)
        assert set(export_arns).issubset(set(all_arns))
        # Alternator lists all exports in reverse order of ExportArn, as the DynamoDB reference says.
        # The order of DynamoDB over more than one table was not measured, so this check is for
        # Alternator only.
        if not is_aws(dynamodb):
            assert all_arns == sorted(all_arns, reverse=True)
        # Without MaxResults, a page has at most 10 exports, as in DynamoDB. The test made at least 10.
        assert len(client.list_exports()['ExportSummaries']) == 10

        # The exports of one table, in reverse order of ExportArn, as pages of ARNs.
        def pages(max_results):
            result, next_token = [], {}
            while True:
                page = client.list_exports(TableArn=table_arn, MaxResults=max_results, **next_token)
                result.append([e['ExportArn'] for e in page['ExportSummaries']])
                if 'NextToken' not in page:
                    return result
                next_token = {'NextToken': page['NextToken']}
        # Alternator returns no NextToken with the page that holds the last export, also when the page
        # is full. DynamoDB can return a NextToken with a full page, and then the next page is empty.
        expected = sorted(export_arns[-exports_per_table:], reverse=True)
        for max_results, page_count in [(exports_per_table, 1), (exports_per_table - 1, 2)]:
            got = pages(max_results)
            if is_aws(dynamodb) and len(got) > 1 and got[-1] == []:
                got.pop()
            assert [arn for page in got for arn in page] == expected
            assert len(got) == page_count


# Puts two exports of `table` in the export history that ListExports reads, and returns their
# ARNs. The exports fail quickly, but they stay listed. DynamoDB fails them because the bucket does
# not exist. Alternator fails them because it does not export the table yet.
def two_listed_exports(table):
    client = table.meta.client
    table_arn = get_table_arn(table)
    return [client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name(),
                ClientToken=str(uuid.uuid4()))['ExportDescription']['ExportArn'] for _ in range(2)]


# DynamoDB ties a NextToken to the TableArn filter of the listing that handed it out, and answers a
# request with another filter with ValidationException. Alternator serves such a request. The tests
# below record this difference and make sure that Alternator survives such requests: the xfail
# covers only a request that succeeds, so any other error, such as a crashed node, fails them.
next_token_tied_to_filter = pytest.mark.xfail(raises=pytest.fail.Exception,
    reason='Alternator does not tie NextToken to the TableArn filter of its listing')


# Test that a NextToken of a listing filtered by TableArn is rejected without the filter.
@next_token_tied_to_filter
def test_list_exports_filtered_next_token_without_filter(test_table_s_for_export_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    two_listed_exports(test_table_s_for_export_only)
    next_token = client.list_exports(TableArn=table_arn, MaxResults=1)['NextToken']
    with pytest.raises(ClientError, match='ValidationException.*[Nn]ext[Tt]oken'):
        client.list_exports(MaxResults=1, NextToken=next_token)


# Test that a NextToken of an unfiltered listing is rejected with a TableArn filter, even one naming
# the table of the export the token ends on.
@next_token_tied_to_filter
def test_list_exports_unfiltered_next_token_with_filter(test_table_s_for_export_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    arns = two_listed_exports(test_table_s_for_export_only)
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
# fields: ExportArn, ExportStatus, ExportType. The export fails: the bucket does
# not exist, and Alternator does not export the table yet. The summary shows the
# status that DescribeExport shows.
def test_list_exports_summary_fields(test_table_s):
    table = test_table_s
    client = enable_pitr(table)
    table_arn = get_table_arn(table)

    resp = client.export_table_to_point_in_time(
        TableArn=table_arn,
        S3Bucket=unique_bucket_name(),
    )
    export_arn = resp['ExportDescription']['ExportArn']
    final = wait_for_export(client, export_arn)

    for summary in iterate_over_exports(client, table_arn):
        if summary['ExportArn'] == export_arn:
            assert 'ExportArn' in summary
            assert 'ExportStatus' in summary
            assert summary['ExportStatus'] == final['ExportStatus']
            assert 'ExportType' in summary
            assert summary['ExportType'] == 'FULL_EXPORT'
            break
    else:
        pytest.fail(f"Export {export_arn} not found in ListExports for table {table_arn}")


# Test that ExportTableToPointInTime echoes ExportType only when the request carried one. The
# bucket does not exist, so on DynamoDB the export fails by itself without writing anything.
def test_export_table_export_type_echoed_only_when_requested(test_table_s_for_export_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)

    desc = client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name())['ExportDescription']
    assert 'ExportType' not in desc

    desc = client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name(),
                                                ExportType='FULL_EXPORT')['ExportDescription']
    assert desc['ExportType'] == 'FULL_EXPORT'


# Test that the parameters of the export features which Alternator does not support are refused:
# another ExportFormat, an incremental export, the S3 options, and FilterSpecification (DynamoDB
# applies it to the exported items, Alternator exports all the items). The botocore version of the
# tests does not know FilterSpecification, so the requests are written out.
@pytest.mark.parametrize('parameters, error', [
    ({'ExportFormat': 'ION'}, '[eE]xportFormat'),
    ({'ExportType': 'INCREMENTAL_EXPORT'}, '[eE]xportType'),
    ({'IncrementalExportSpecification': {'ExportFromTime': 1700000000, 'ExportToTime': 1700003600,
                                         'ExportViewType': 'NEW_IMAGE'}}, '[iI]ncrementalExportSpecification'),
    ({'S3BucketOwner': '123456789012'}, 'S3BucketOwner'),
    ({'S3SseAlgorithm': 'AES256'}, 'S3SseAlgorithm'),
    ({'S3SseKmsKeyId': 'test-key-id'}, 'S3SseKmsKeyId'),
    ({'FilterSpecification': {'FilterExpression': 'attribute_exists(p)'}}, 'FilterSpecification'),
], ids=['ExportFormat', 'ExportType', 'IncrementalExportSpecification', 'S3BucketOwner', 'S3SseAlgorithm',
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
# DynamoDB does. Scylla also accepts an ExportTime 30 seconds in the future, because it allows up to 1
# minute of clock skew. Scylla truncates its current time to the millisecond, so the rounded ExportTime of
# "now" can be 1 ms after it. botocore before 1.43.93 sends an ExportTime in whole seconds, so the
# request is written out here. The bucket does not exist, so on DynamoDB the export fails by itself
# without writing anything.
@pytest.mark.parametrize('ahead', [None, 0, 30], ids=['before_now', 'now', 'ahead_30_seconds'])
def test_export_table_export_time_now(dynamodb, test_table_s_for_export_only, ahead):
    # DynamoDB refuses a time in the future, and the clock of the client can be ahead of its clock.
    if ahead is not None and is_aws(dynamodb):
        skip_env('The time of the client can be in the future for DynamoDB')
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    # DynamoDB exports only from its point-in-time recovery window, which can start after the
    # fixture sees recovery enabled. Alternator reports no such window.
    pitr = client.describe_continuous_backups(TableName=test_table_s_for_export_only.name)['ContinuousBackupsDescription']
    earliest = pitr['PointInTimeRecoveryDescription'].get('EarliestRestorableDateTime')
    margin = aws_clock_margin if is_aws(dynamodb) else 1
    second = max(int(time.time()) - margin, int(earliest.timestamp()) + 1 if earliest else 0)
    time.sleep(max(0, second + margin - time.time()))
    export_time = second + 0.1236 if ahead is None else time.time() + ahead
    payload = json.dumps({'TableArn': table_arn, 'S3Bucket': unique_bucket_name(), 'ExportTime': export_time,
                          'ClientToken': str(uuid.uuid4())})
    response = manual_request(dynamodb, 'ExportTableToPointInTime', payload)
    # The reported time is a whole millisecond, at most half a millisecond from export_time. At a
    # tie, the server and round() can choose different neighbours, so do not compare with round().
    reported = response['ExportDescription']['ExportTime']
    assert reported * 1000 == pytest.approx(round(reported * 1000), abs=1e-3)
    assert abs(reported - export_time) <= 0.0005 + 1e-6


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
# Tests of the exports on Scylla
# ---------------------------------------------------------------------------

# Test that the response of a request describes the request, and that DescribeExport reads the same
# description. Alternator records the export as FAILED, because it does not export the table yet.
# DynamoDB answers IN_PROGRESS, and some seconds later DescribeExport shows FAILED, because the
# bucket does not exist. So on DynamoDB the comparison skips the fields of the status.
def test_export_table_basic(test_table_s_for_export_only):
    client = test_table_s_for_export_only.meta.client
    table_arn = get_table_arn(test_table_s_for_export_only)
    client_token = random_string(20)
    bucket = unique_bucket_name()
    export_desc = client.export_table_to_point_in_time(
        TableArn=table_arn,
        S3Bucket=bucket,
        S3Prefix='exports/test',
        ExportFormat='DYNAMODB_JSON',
        ClientToken=client_token,
    )['ExportDescription']
    assert export_desc['S3Bucket'] == bucket
    assert export_desc['S3Prefix'] == 'exports/test'
    assert export_desc['ExportFormat'] == 'DYNAMODB_JSON'
    assert export_desc['ClientToken'] == client_token
    assert export_desc['TableArn'] == table_arn
    described = client.describe_export(ExportArn=export_desc['ExportArn'])['ExportDescription']
    if is_aws(client):
        status_fields = {'ExportStatus', 'FailureCode', 'FailureMessage', 'EndTime'}
        assert {k: v for k, v in described.items() if k not in status_fields} == \
               {k: v for k, v in export_desc.items() if k not in status_fields}
    else:
        assert export_desc['ExportStatus'] == 'FAILED'
        assert export_desc['FailureCode'] == 'NotImplemented'
        assert described == export_desc


# Test that ExportTableToPointInTime and ListExports do not find a table of Scylla that is not a table in DynamoDB,
# but is in the keyspace of an Alternator table: the CDC log of a table with a stream, and the Paxos
# state of a table that uses LWT.
@pytest.mark.parametrize('table_kind', ['cdc_log', 'paxos'])
def test_export_not_a_table(dynamodb, request, table_kind):
    if table_kind == 'paxos':
        # The table name of the Paxos state is not a valid table name in DynamoDB.
        request.getfixturevalue('scylla_only')
    parameters = {
        'cdc_log': {'StreamSpecification': {'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'}},
        'paxos': {'Tags': [{'Key': 'system:write_isolation', 'Value': 'always_use_lwt'}]},
    }[table_kind]
    with new_test_table(dynamodb, **table_s_schema, **parameters) as table:
        client = enable_pitr(table)
        # With LWT, the first write creates the Paxos state.
        table.put_item(Item={'p': random_string()})
        suffix = {'cdc_log': '_scylla_cdc_log', 'paxos': '$paxos'}[table_kind]
        with pytest.raises(ClientError, match='TableNotFoundException'):
            client.export_table_to_point_in_time(TableArn=get_table_arn(table) + suffix, S3Bucket=unique_bucket_name(),
                    ClientToken=str(uuid.uuid4()))
        if table_kind == 'cdc_log':
            assert 'ExportSummaries' not in client.list_exports(TableArn=get_table_arn(table) + suffix)


# Test that the rows of an export expire: the export row 90 days after the export ended, as DynamoDB
# lists the completed exports of the past 90 days, and the ClientToken row 8 hours after the request, as
# in DynamoDB. Alternator records each export as FAILED, so the export ended at its request.
def test_export_rows_expire(cql, scylla_only, test_table_s):
    client = enable_pitr(test_table_s)
    token = str(uuid.uuid4())
    made = client.export_table_to_point_in_time(TableArn=get_table_arn(test_table_s), S3Bucket=unique_bucket_name(),
            ClientToken=token)['ExportDescription']
    [token_row] = cql.execute("SELECT export_id, TTL(export_id) AS ttl FROM system.alternator_export_client_tokens WHERE client_token = %s", [token])
    [row] = cql.execute(f"SELECT export_id, TTL(export_status) AS ttl FROM system.alternator_exports WHERE {export_key_condition}",
                               export_key(made['ExportArn']))
    assert row.export_id == token_row.export_id
    assert 89 * 24 * 3600 < row.ttl <= 90 * 24 * 3600
    assert 7 * 3600 < token_row.ttl <= 8 * 3600


# Test that all tables together can have at most 5000 exports. Then a new export gets LimitExceededException, and a
# retry of an earlier request still gets its export. When a row is gone, Alternator accepts an export again. DynamoDB
# documents no such limit: Alternator keeps the exports in group0, whose state must stay small. The test writes most of
# the rows by CQL, as exports of two other tables.
def test_export_limit(cql, scylla_only, test_table_s):
    client = enable_pitr(test_table_s)
    request = {'TableArn': get_table_arn(test_table_s), 'S3Bucket': unique_bucket_name()}
    first = client.export_table_to_point_in_time(**request)['ExportDescription']
    [row] = cql.execute(f'SELECT * FROM system.alternator_exports WHERE {export_key_condition}', export_key(first['ExportArn']))
    insert = cql.prepare(f"INSERT INTO system.alternator_exports ({', '.join(row._fields)}) VALUES ({', '.join('?' * len(row._fields))})")
    other_tables = [unique_table_name(), unique_table_name()]
    # Other tests also leave exports.
    [(count,)] = cql.execute('SELECT count(*) FROM system.alternator_exports')
    copies = [row._replace(table_name=other_tables[i % 2], export_id=uuid.uuid1()) for i in range(4999 - count)]
    try:
        for result in execute_concurrent_with_args(cql, insert, copies):
            assert result.success
        last = client.export_table_to_point_in_time(**request)['ExportDescription']
        with pytest.raises(ClientError, match='LimitExceededException.*5000'):
            client.export_table_to_point_in_time(**request)
        retry = client.export_table_to_point_in_time(**request, ClientToken=last['ClientToken'])
        assert retry['ExportDescription'] == last
        cql.execute(f'DELETE FROM system.alternator_exports WHERE {export_key_condition}', [copies[0].table_name, copies[0].export_id])
        client.export_table_to_point_in_time(**request)
    finally:
        for name in other_tables:
            cql.execute('DELETE FROM system.alternator_exports WHERE table_name = %s', [name])


# The key of the row of an export in system.alternator_exports, from its ExportArn: the table
# and the export id as a time UUID. The UUID has the milliseconds of the id as its time, and the
# 8 hex digits as its last 32 bits.
def export_key(export_arn):
    table_arn, export_id = export_arn.rsplit('/export/', 1)
    millis, random_part = export_id.split('-')
    accepted_at = datetime.datetime(1970, 1, 1) + datetime.timedelta(milliseconds=int(millis))
    return [table_arn.split(':table/', 1)[1], uuid_from_time(accepted_at, node=int(random_part, 16), clock_seq=0)]


export_key_condition = 'table_name = %s AND export_id = %s'


# Writes by CQL a copy of the row of the export `made`, with a new id and the values in `changes`,
# and deletes it on exit. With `columns`, it writes only these columns. Yields the ARN of the copy.
# `new_id` is the id in the ExportArn of the copy.
@contextmanager
def export_row(cql, made, columns=None, new_id=None, **changes):
    rows = list(cql.execute(f'SELECT * FROM system.alternator_exports WHERE {export_key_condition}', export_key(made['ExportArn'])))
    assert len(rows) == 1, 'export_key() does not give the key of the export'
    export_arn = f"{made['ExportArn'].rsplit('/', 1)[0]}/{new_id or export_id_accepted_at(time.time())}"
    key = export_key(export_arn)
    values = rows[0]._asdict() | {'export_id': key[1]} | changes
    columns = columns or list(values)
    cql.execute(f"INSERT INTO system.alternator_exports ({', '.join(columns)}) VALUES ({', '.join(['%s'] * len(columns))})",
                [values[c] for c in columns])
    try:
        yield export_arn
    finally:
        cql.execute(f'DELETE FROM system.alternator_exports WHERE {export_key_condition}', key)


# Test what DescribeExport and ListExports show for the states of an export that an export of this
# version cannot reach, because each export is FAILED from its start: IN_PROGRESS, ABORTING and
# COMPLETED, and an incomplete row. The test writes the row by CQL, as a copy of the row of an export.
# The ABORTING row keeps the end time and the failure, as an export that cleans up after a failure does.
# ABORTING is internal, so DescribeExport shows it as IN_PROGRESS. During an upgrade, a node can read a
# status that only a newer version knows, and it also shows IN_PROGRESS. Only an ended export has EndTime
# and a failure. The reads ignore an incomplete row.
@pytest.mark.parametrize('case', ['IN_PROGRESS', 'ABORTING', 'COMPLETED', 'of_newer_version', 'incomplete'])
def test_export_states_from_cql_rows(cql, scylla_only, test_table_s, case):
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    made = client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name())['ExportDescription']
    manifest = 'AWSDynamoDB/01700000000000-0a0b0c0d/manifest-summary.json'
    changes = {
        'IN_PROGRESS': {'export_status': 'IN_PROGRESS', 'completed_at': None, 'failure_code': None, 'failure_message': None},
        'ABORTING': {'export_status': 'ABORTING'},
        'of_newer_version': {'export_status': 'PAUSED'},
        'COMPLETED': {'export_status': 'COMPLETED', 'failure_code': None, 'failure_message': None,
                      'export_manifest': manifest, 'item_count': 17, 'billed_size_bytes': 4096},
        'incomplete': {'export_status': 'IN_PROGRESS'},
    }[case]
    columns = ['table_name', 'export_id', 'export_status'] if case == 'incomplete' else None
    with export_row(cql, made, columns, **changes) as export_arn:
        listed = {e['ExportArn']: e['ExportStatus'] for e in iterate_over_exports(client, table_arn)}
        if case == 'incomplete':
            with pytest.raises(ClientError, match='ExportNotFoundException'):
                client.describe_export(ExportArn=export_arn)
            assert export_arn not in listed
            return
        desc = client.describe_export(ExportArn=export_arn)['ExportDescription']
        status = 'COMPLETED' if case == 'COMPLETED' else 'IN_PROGRESS'
        assert desc['ExportStatus'] == listed[export_arn] == status
        assert 'FailureCode' not in desc
        assert 'FailureMessage' not in desc
        if case == 'COMPLETED':
            assert desc['ExportManifest'] == manifest
            assert desc['ItemCount'] == 17
            assert desc['BilledSizeBytes'] == 4096
            assert 'EndTime' in desc
        else:
            assert 'EndTime' not in desc


# Test that ListExports of a table returns each export once, in descending order of ExportArn, also when
# exports have the same start time. A page of one table starts at the time of its NextToken, and time UUIDs
# with the same time have another order than their ExportArns: UUIDs compare their last bytes as signed
# numbers. So the ids differ in the sign of these bytes.
def test_list_exports_same_start_time(cql, scylla_only, dynamodb):
    with new_table_s(dynamodb) as table, ExitStack() as rows:
        client = enable_pitr(table)
        table_arn = get_table_arn(table)
        made = client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name())['ExportDescription']
        now = int(time.time() * 1000)
        ids = [f'{now - age:014d}-{suffix}' for age in [60001, 60000, 59999] for suffix in ['00000001', '7fffffff', '80000000', 'ffffffff']]
        arns = [made['ExportArn']] + [rows.enter_context(export_row(cql, made, new_id=i)) for i in ids]
        for max_results in range(1, len(arns) + 2):
            assert [e['ExportArn'] for e in iterate_over_exports(client, table_arn, max_results)] == sorted(arns, reverse=True), max_results


# Test that DescribeExport answers a corrupt export row with InternalServerError, and that ListExports
# leaves out a row that it cannot read, and still lists the other exports of the table. The node must
# stay up: test.py runs it with --abort-on-internal-error. The test writes the row by CQL, as a copy of
# the row of an export.
@pytest.mark.parametrize('case', ['request_not_json', 'request_without_table_arn'])
def test_export_corrupt_cql_row(cql, scylla_only, test_table_s, case):
    client = enable_pitr(test_table_s)
    table_arn = get_table_arn(test_table_s)
    made = client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket=unique_bucket_name())['ExportDescription']
    changes = {
        'request_not_json': {'request': 'not json'},
        'request_without_table_arn': {'request': json.dumps({'S3Bucket': 'my-bucket'})},
    }[case]
    with export_row(cql, made, **changes) as export_arn:
        listed = [e['ExportArn'] for e in iterate_over_exports(client, table_arn)]
        assert made['ExportArn'] in listed
        # A row that ListExports leaves out does not end the listing or make a page shorter.
        assert [e['ExportArn'] for e in iterate_over_exports(client, table_arn, max_results=1)] == listed
        with pytest.raises(ClientError, match='InternalServerError'):
            client.describe_export(ExportArn=export_arn)
        # ListExports reads only ExportType from the request. Thus it lists a row whose request has no
        # TableArn, but it leaves out a row whose request is not JSON.
        assert (export_arn in listed) == (case == 'request_without_table_arn')


# Test a retry whose ClientToken row is corrupt. If the export row of the token is gone, the retry
# gets InternalServerError. If the stored request is not JSON, no request is the same request, so the
# retry gets ExportConflictException. The node must stay up. The test changes the rows by CQL.
@pytest.mark.parametrize('case', ['export_row_gone', 'request_not_json'])
def test_export_corrupt_client_token_row(cql, scylla_only, test_table_s, case):
    client = enable_pitr(test_table_s)
    request = {'TableArn': get_table_arn(test_table_s), 'S3Bucket': unique_bucket_name(), 'ClientToken': str(uuid.uuid4())}
    made = client.export_table_to_point_in_time(**request)['ExportDescription']
    if case == 'export_row_gone':
        cql.execute(f'DELETE FROM system.alternator_exports WHERE {export_key_condition}', export_key(made['ExportArn']))
        error = 'InternalServerError'
    else:
        cql.execute("UPDATE system.alternator_export_client_tokens SET request = 'not json' WHERE client_token = %s",
                    [request['ClientToken']])
        error = 'ExportConflictException'
    with pytest.raises(ClientError, match=error):
        client.export_table_to_point_in_time(**request)
