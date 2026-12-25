# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

##############################################################################
# Tests for Scylla's metrics (see docs/dev/metrics.md) for Alternator
# queries. Reproduces issues #9406 and #17615, where although metrics were
# implemented for Alternator requests, they were missing for some operations
# (BatchGetItem).
# In the tests here we attempt to ensure that the metrics continue to work
# for the relevant operations as the code evolves.
#
# Note that all tests in this file test Scylla-specific features, and are
# "skipped" when not running against Scylla, or when unable to retrieve
# metrics through out-of-band HTTP requests to Scylla's Prometheus port (9180).
#
# test_vector.py includes additional tests for metrics related specifically
# to vector indexes and vector searches.
#
# IMPORTANT: we do not want these tests to assume that are not running in
# parallel with any other tests or workload - because such an assumption
# would limit our test deployment options in the future. NOT making this
# assumption means that these tests can't check that a certain operation
# increases a certain counter by exactly 1 - because other concurrent
# operations might increase it further! So our test can only check that the
# counter increases.
##############################################################################

import re
import time
from bisect import bisect_left
from contextlib import contextmanager
from functools import lru_cache

import pytest
import requests
from botocore.exceptions import ClientError

from test.alternator.test_cql_rbac import new_dynamodb, new_dynamodb_streams, new_role
from test.alternator.test_import import delete_table_afterwards
from test.alternator.util import random_string, new_test_table, is_aws, scylla_config_read, scylla_config_temporary, get_signed_request, unique_table_name, metrics, get_metrics, get_metric, check_increases_metric, check_increases_metric_exact, check_increases_operation, check_table_increases_operation
from test.pylib.skip_types import skip_env
from test.alternator.test_streams import wait_for_active_stream
from test.alternator.test_export import accepted_export_row, export_metadata, unstarted_export_arn

@lru_cache
def histogram_bucket_offsets(size, ratio=1.2):
    """
    Generate bucket offsets for an estimated histogram.

    Args:
        size (int): Number of bucket offsets to generate
        ratio (float): The multiplier for the exponential growth (default is 1.2)

    Returns:
        list: List of bucket offset values
    """
    if size == 0:
        return []

    bucket_offsets = [1]
    last = 1
    for _ in range(size - 1):
        current = round(last * ratio)
        if current == last:
            current += 1
        bucket_offsets.append(current)
        last = current
    return bucket_offsets

def expo_estimated_histogram_bucket_offsets(max=512, precision=2):
    """
    Generate deduplicated Prometheus ``le`` boundaries for
    ``estimated_histogram_with_max<max>``.

    This mirrors ``approx_exponential_histogram<1, max, 2**precision>`` and
    the deduplication done by ``to_metrics_histogram()``.

    Args:
        max (int): Histogram max value (must be a power of two and > 1).
        precision (int): Precision bits (schema). ``2`` means 4 buckets per
            exponential range.

    Returns:
        list[int]: Monotonically increasing bucket upper bounds (``le`` labels,
            excluding ``+Inf``).
    """
    if max <= 1 or (max & (max - 1)) != 0:
        raise ValueError(f"max must be a power of two greater than 1, got {max}")
    if precision < 0:
        raise ValueError(f"precision must be >= 0, got {precision}")

    min_value = 1
    buckets_per_range = 1 << precision

    min_bits = (min_value.bit_length() - 1)
    shift = precision - min_bits if precision > min_bits else 0
    scaled_min = min_value << shift
    scaled_max = max << shift

    num_exp_ranges = (scaled_max // scaled_min).bit_length() - 1
    num_buckets = num_exp_ranges * buckets_per_range + 1
    base_shift = scaled_min.bit_length() - 1
    lower_bits_mask = buckets_per_range - 1

    def get_bucket_lower_limit(bucket_id):
        if bucket_id == num_buckets - 1:
            return max
        exp_range = bucket_id >> precision
        limit = (scaled_min << exp_range) + ((bucket_id & lower_bits_mask) << (exp_range + base_shift - precision))
        return limit >> shift

    bounds = []
    for i in range(num_buckets - 1):
        upper_bound = get_bucket_lower_limit(i + 1)
        if not bounds or bounds[-1] != upper_bound:
            bounds.append(upper_bound)
    return bounds
def bucket_idx(size_in_kb, max=512, precision=2):
    buckets = expo_estimated_histogram_bucket_offsets(max, precision)
    return bisect_left(buckets, size_in_kb)

def bucket(size_in_kb, max=512, precision=2):
    buckets = expo_estimated_histogram_bucket_offsets(max, precision)
    idx = bucket_idx(size_in_kb, max, precision)
    return str(buckets[idx]) + '.000000' if size_in_kb <= buckets[-1] else '+Inf'

def next_bucket(size_in_kb, max=512, precision=2):
    buckets = expo_estimated_histogram_bucket_offsets(max, precision)
    idx = bucket_idx(size_in_kb, max, precision)
    return str(buckets[idx + 1]) + '.000000' if idx + 1 < len(buckets) else None

def prev_bucket(size_in_kb, max=512, precision=2):
    buckets = expo_estimated_histogram_bucket_offsets(max, precision)
    idx = bucket_idx(size_in_kb, max, precision)
    return str(buckets[idx - 1]) + '.000000' if idx > 0 else None

###### Test for metrics that count DynamoDB API operations:

def test_batch_write_item(test_table_s, metrics):
    with check_increases_operation(metrics, ['BatchWriteItem']):
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}}]})

def test_table_batch_write_item(test_table_s, metrics):
    with check_table_increases_operation(metrics, ['BatchWriteItem'], test_table_s.name, expected_value=1):
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}}]})

def test_batch_write_item_histogram(test_table_s, metrics):
    with check_increases_metric_exact(metrics, "scylla_alternator_batch_item_count_histogram_bucket", [[0, {'op': 'BatchWriteItem', 'le': '2.000000'}], [1, {'op': 'BatchWriteItem', 'le': '3.000000'}]]):
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}}, {'PutRequest': {'Item': {'p': random_string(), 'a': 'hi1'}}}, {'PutRequest': {'Item': {'p': random_string(), 'a': 'hi1'}}}]})
    items = [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}} for i in range(100)]
    items2 = [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}} for i in range(100)]
    with check_increases_metric_exact(metrics, "scylla_alternator_batch_item_count_histogram_bucket", [[0, {'op': 'BatchWriteItem', 'le': '86.000000'}], [2, {'op': 'BatchWriteItem', 'le': '112.000000'}]]):
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: items})
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: items2})

def test_table_batch_write_item_histogram(test_table_s, metrics):
    with check_increases_metric_exact(metrics, "scylla_alternator_table_batch_item_count_histogram_bucket", [[0, {'op': 'BatchWriteItem', 'le': '2.000000', 'cf': test_table_s.name}], [1, {'op': 'BatchWriteItem', 'le': '3.000000', 'cf': test_table_s.name}]]):
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}}, {'PutRequest': {'Item': {'p': random_string(), 'a': 'hi1'}}}, {'PutRequest': {'Item': {'p': random_string(), 'a': 'hi1'}}}]})
    items = [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}} for i in range(100)]
    items2 = [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}} for i in range(100)]
    with check_increases_metric_exact(metrics, "scylla_alternator_table_batch_item_count_histogram_bucket", [[0, {'op': 'BatchWriteItem', 'le': '86.000000', 'cf': test_table_s.name}], [2, {'op': 'BatchWriteItem', 'le': '112.000000', 'cf': test_table_s.name}]]):
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: items})
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: items2})

def test_batch_get_item_histogram(test_table_s, metrics):
    with check_increases_metric_exact(metrics, "scylla_alternator_batch_item_count_histogram_bucket", [[0, {'op': 'BatchWriteItem', 'le': '2.000000'}], [1, {'op': 'BatchGetItem', 'le': '3.000000'}]]):
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': [{'p': random_string()}, {'p': random_string()}, {'p': random_string()}], 'ConsistentRead': True}})
    keys = [{'p': random_string()} for i in range(100) ]
    keys2 = [{'p': random_string()} for i in range(100) ]
    with check_increases_metric_exact(metrics, "scylla_alternator_batch_item_count_histogram_bucket", [[0, {'op': 'BatchGetItem', 'le': '86.000000'}], [2, {'op': 'BatchGetItem', 'le': '112.000000'}]]):
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': keys, 'ConsistentRead': True}})
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': keys2, 'ConsistentRead': True}})

def test_table_batch_get_item_histogram(test_table_s, metrics):
    with check_increases_metric_exact(metrics, "scylla_alternator_table_batch_item_count_histogram_bucket", [[0, {'op': 'BatchWriteItem', 'le': '2.000000', 'cf': test_table_s.name}], [1, {'op': 'BatchGetItem', 'le': '3.000000', 'cf': test_table_s.name}]]):
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': [{'p': random_string()}, {'p': random_string()}, {'p': random_string()}], 'ConsistentRead': True}})
    keys = [{'p': random_string()} for i in range(100) ]
    keys2 = [{'p': random_string()} for i in range(100) ]
    with check_increases_metric_exact(metrics, "scylla_alternator_table_batch_item_count_histogram_bucket", [[0, {'op': 'BatchGetItem', 'le': '86.000000', 'cf': test_table_s.name}], [2, {'op': 'BatchGetItem', 'le': '112.000000', 'cf': test_table_s.name}]]):
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': keys, 'ConsistentRead': True}})
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': keys2, 'ConsistentRead': True}})

# Reproduces issue #9406:
def test_batch_get_item(test_table_s, metrics):
    with check_increases_operation(metrics, ['BatchGetItem']):
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': [{'p': random_string()}], 'ConsistentRead': True}})

# Reproduces issue #30754:
def test_table_batch_get_item(test_table_s, metrics):
    with check_table_increases_operation(metrics, ['BatchGetItem'], test_table_s.name, expected_value=1):
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': [{'p': random_string()}, {'p': random_string()}], 'ConsistentRead': True}})

def test_table_batch_get_item_counted_on_validation_error(test_table_s, metrics):
    p = random_string()
    with check_table_increases_operation(metrics, ['BatchGetItem'], test_table_s.name, expected_value=1):
        with pytest.raises(ClientError):
            test_table_s.meta.client.batch_get_item(RequestItems = {
                test_table_s.name: {'Keys': [{'p': p}, {'p': p}], 'ConsistentRead': True}})

def test_table_batch_get_item_counted_on_authorization_error(dynamodb, cql, test_table_s, metrics):
    with new_role(cql, superuser=True) as (super_role, super_key):
        with new_dynamodb(dynamodb, super_role, super_key) as auth_dynamodb:
            with scylla_config_auth_temporary(auth_dynamodb, True, False):
                with new_role(cql) as (role, key):
                    with new_dynamodb(dynamodb, role, key) as d:
                        with check_table_increases_operation(metrics, ['BatchGetItem'], test_table_s.name, expected_value=1):
                            with pytest.raises(ClientError, match='AccessDeniedException'):
                                d.meta.client.batch_get_item(RequestItems = {
                                    test_table_s.name: {'Keys': [{'p': random_string()}], 'ConsistentRead': True}})

def test_batch_write_item_count(test_table_s, metrics):
    with check_increases_operation(metrics, ['BatchWriteItem'], metric_name='scylla_alternator_batch_item_count', expected_value=2):
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}}, {'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}}]})

def test_batch_get_item_count(test_table_s, metrics):
    with check_increases_operation(metrics, ['BatchGetItem'], metric_name='scylla_alternator_batch_item_count', expected_value=2):
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': [{'p': random_string()}, {'p': random_string()}], 'ConsistentRead': True}})

# Regression test for #31259. BatchGetItem groups reads by partition internally,
# but the item-count metrics should count the requested keys, not the number of
# partitions they fall into. The metrics checked here are:
#   scylla_alternator_batch_item_count{op="BatchGetItem"}
#   scylla_alternator_table_batch_item_count{op="BatchGetItem", cf="<table>"}
# and their _histogram_bucket counterparts.
def test_batch_get_item_metrics_count_requested_keys(test_table_ss, metrics):
    p = random_string()
    keys = [{'p': p, 'c': c} for c in ('a', 'b', 'c')]
    global_histogram = [
        [0, {'op': 'BatchGetItem', 'le': '2.000000'}],
        [1, {'op': 'BatchGetItem', 'le': '3.000000'}],
    ]
    table_histogram = [
        [0, {'op': 'BatchGetItem', 'le': '2.000000', 'cf': test_table_ss.name}],
        [1, {'op': 'BatchGetItem', 'le': '3.000000', 'cf': test_table_ss.name}],
    ]
    with check_increases_operation(metrics, ['BatchGetItem'], metric_name='scylla_alternator_batch_item_count', expected_value=3), \
            check_table_increases_operation(metrics, ['BatchGetItem'], test_table_ss.name,
                    metric_name='scylla_alternator_table_batch_item_count', expected_value=3), \
            check_increases_metric_exact(metrics, 'scylla_alternator_batch_item_count_histogram_bucket', global_histogram), \
            check_increases_metric_exact(metrics, 'scylla_alternator_table_batch_item_count_histogram_bucket', table_histogram):
        test_table_ss.meta.client.batch_get_item(RequestItems={
            test_table_ss.name: {'Keys': keys, 'ConsistentRead': True}})

KB = 1024
def test_rcu(test_table_s, metrics):
    with check_increases_metric_exact(metrics, 'scylla_alternator_rcu_total', [[2, None]]):
        p = random_string()
        val = random_string()
        total_length = len(p) + len(val) + len("pattanother")
        val2 = 'a' * (4 * KB - total_length + 1) # message length 4KB +1

        test_table_s.put_item(Item={'p': p, 'att': val, 'another': val2})
        test_table_s.get_item(Key={'p': p}, ConsistentRead=True)

def test_wcu(test_table_s, metrics):
    with check_increases_operation(metrics, ['PutItem'], 'scylla_alternator_wcu_total', 3):
        p = random_string()
        val = random_string()
        total_length = len(p) + len(val) + len("pattanother")
        val2 = 'a' * (2 * KB - total_length + 1) # message length 2K + 1
        test_table_s.put_item(Item={'p': p, 'att': val, 'another': val2})

def test_rcu_per_table(test_table_s, metrics):
    with check_increases_metric_exact(metrics, 'scylla_alternator_table_rcu_total', [[2, {'cf': test_table_s.name}]]):
        p = random_string()
        val = random_string()
        total_length = len(p) + len(val) + len("pattanother")
        val2 = 'a' * (4 * KB - total_length + 1) # message length 4KB +1

        test_table_s.put_item(Item={'p': p, 'att': val, 'another': val2})
        test_table_s.get_item(Key={'p': p}, ConsistentRead=True)

def test_wcu_per_table(test_table_s, metrics):
    with check_table_increases_operation(metrics, ['PutItem'], test_table_s.name, 'scylla_alternator_table_wcu_total', 3):
        p = random_string()
        val = random_string()
        total_length = len(p) + len(val) + len("pattanother")
        val2 = 'a' * (2 * KB - total_length + 1) # message length 2K + 1
        test_table_s.put_item(Item={'p': p, 'att': val, 'another': val2})

def test_wcu_batch_write_item(test_table_s, metrics):
    with check_increases_operation(metrics, ['PutItem'], 'scylla_alternator_wcu_total', 3):
        p1 = random_string()
        p2 = random_string()
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: [{'PutRequest': {'Item': {'p': p1, 'a': 'hi'}}}, {'PutRequest': {'Item': {'p': p2, 'a': 'a' * KB}}}]
        })

# Test counters for CreateTable, DescribeTable, UpdateTable and DeleteTable
def test_table_operations(dynamodb, metrics):
    with check_increases_operation(metrics, ['CreateTable', 'DescribeTable', 'UpdateTable', 'DeleteTable']):
        with new_test_table(dynamodb,
            KeySchema=[ { 'AttributeName': 'p', 'KeyType': 'HASH' }, ],
            AttributeDefinitions=[ { 'AttributeName': 'p', 'AttributeType': 'S' } ]) as table:
            # Run DescribeTable and UpdateTable on the new table to have those
            # counted as well. The DescribeTable call isn't strictly necessary
            # here because new_test_table already does it (to make sure the
            # table exists before returning), but let's not assume it.
            dynamodb.meta.client.describe_table(TableName=table.name)
            dynamodb.meta.client.update_table(TableName=table.name, BillingMode='PAY_PER_REQUEST')

# Test counters for DeleteItem, GetItem, PutItem and UpdateItem:
def test_item_operations(test_table_s, metrics):
    with check_increases_operation(metrics, ['DeleteItem', 'GetItem', 'PutItem', 'UpdateItem']):
        p = random_string()
        test_table_s.put_item(Item={'p': p})
        test_table_s.get_item(Key={'p': p})
        test_table_s.delete_item(Key={'p': p})
        test_table_s.update_item(Key={'p': p})

# Test counters for DeleteItem, GetItem, PutItem and UpdateItem:
def test_table_item_operations(test_table_s, metrics):
    with check_table_increases_operation(metrics, ['DeleteItem', 'GetItem', 'PutItem', 'UpdateItem'], test_table_s.name):
        p = random_string()
        test_table_s.put_item(Item={'p': p})
        test_table_s.get_item(Key={'p': p})
        test_table_s.delete_item(Key={'p': p})
        test_table_s.update_item(Key={'p': p})

# Test counters for Query and Scan:
def test_scan_operations(test_table_s, metrics):
    with check_increases_operation(metrics, ['Query', 'Scan']):
        # We don't care whether test_table_s contains any content when we scan
        # it. We just want the scan to be counted
        test_table_s.scan(Limit=1)
        test_table_s.query(Limit=1, KeyConditionExpression='p=:p',
            ExpressionAttributeValues={':p': 'dog'})

def test_table_scan_operations(test_table_s, metrics):
    with check_table_increases_operation(metrics, ['Query', 'Scan'], test_table_s.name):
        test_table_s.scan(Limit=1)
        test_table_s.query(Limit=1, KeyConditionExpression='p=:p',
            ExpressionAttributeValues={':p': 'dog'})

def test_import_table_operations(dynamodb, metrics):
    client = dynamodb.meta.client
    table_name = unique_table_name()
    with delete_table_afterwards(client, table_name):
        with check_increases_operation(metrics, ['ImportTable']):
            client.import_table(
                S3BucketSource={'S3Bucket': 'my-bucket'},
                InputFormat='DYNAMODB_JSON',
                TableCreationParameters={
                    'TableName': table_name,
                    'KeySchema': [{'AttributeName': 'p', 'KeyType': 'HASH'}],
                    'AttributeDefinitions': [{'AttributeName': 'p', 'AttributeType': 'S'}],
                    'BillingMode': 'PAY_PER_REQUEST'})

def test_export_table_operations(test_table_s, metrics):
    table_arn = test_table_s.meta.client.describe_table(TableName=test_table_s.name)['Table']['TableArn']
    with check_increases_operation(metrics, ['ExportTableToPointInTime']):
        with check_table_increases_operation(metrics, ['ExportTableToPointInTime'], test_table_s.name):
            test_table_s.meta.client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket='my-bucket')

# DescribeExport counts against the table named by the export ARN, whether the export exists or
# not - the counter tracks the request, not its outcome. A table outside Alternator gets no per-table
# counter. Nothing writes export rows until export orchestration lands, so the existing export's row
# is put there over CQL, as test_export.py does.
def test_describe_export_operations(test_table_s, cql, metrics):
    client = test_table_s.meta.client
    table_arn = client.describe_table(TableName=test_table_s.name)['Table']['TableArn']
    export_arn = unstarted_export_arn(client, table_arn)
    with export_metadata(cql, export_arn, accepted_export_row(table_arn)):
        with check_increases_operation(metrics, ['DescribeExport']):
            with check_table_increases_operation(metrics, ['DescribeExport'], test_table_s.name):
                client.describe_export(ExportArn=export_arn)
    with check_increases_operation(metrics, ['DescribeExport']):
        with check_table_increases_operation(metrics, ['DescribeExport'], test_table_s.name):
            with pytest.raises(ClientError, match='ExportNotFoundException'):
                client.describe_export(ExportArn=f'{table_arn}/export/01790264607542-abcdef12')
    with pytest.raises(ClientError, match='ExportNotFoundException'):
        client.describe_export(ExportArn='arn:aws:dynamodb:us-east-1:000000000000:table/system@peers/export/01790264607542-abcdef12')
    assert get_metric(metrics, 'scylla_alternator_table_operation', {'ks': 'system', 'cf': 'peers'}) == 0

# ListExports has no table of its own, so like ListTables it only counts against the cluster.
def test_list_exports_operations(dynamodb, metrics):
    with check_increases_operation(metrics, ['ListExports']):
        dynamodb.meta.client.list_exports(MaxResults=1)

# Test counters for DescribeEndpoints:
def test_describe_endpoints_operations(dynamodb, metrics):
    with check_increases_operation(metrics, ['DescribeEndpoints']):
        dynamodb.meta.client.describe_endpoints()

# Test counters for ListTables:
def test_list_tables_operations(dynamodb, metrics):
    with check_increases_operation(metrics, ['ListTables']):
        dynamodb.meta.client.list_tables(Limit=1)

# Test counters for TagResource, UntagResource, ListTagsOfResource:
def test_tag_operations(test_table_s, metrics):
    with check_increases_operation(metrics, ['TagResource', 'UntagResource', 'ListTagsOfResource']):
        client = test_table_s.meta.client
        arn = client.describe_table(TableName=test_table_s.name)['Table']['TableArn']
        client.list_tags_of_resource(ResourceArn=arn)
        p = random_string()
        client.tag_resource(ResourceArn=arn, Tags=[{'Key': p, 'Value': 'dog'}])
        client.untag_resource(ResourceArn=arn, TagKeys=[p])

# Test counters for DescribeTimeToLive, UpdateTimeToLive:
def test_ttl_operations(test_table_s, metrics):
    with check_increases_operation(metrics, ['DescribeTimeToLive', 'UpdateTimeToLive']):
        client = test_table_s.meta.client
        client.describe_time_to_live(TableName=test_table_s.name)
        # We don't need to enable time-to-live to check that the
        # UpdateTimeToLive operation is counted. It's fine that it fails.
        with pytest.raises(ClientError, match='ValidationException'):
            client.update_time_to_live(TableName=test_table_s.name)

# Test counters for ListStreams, DescribeStream, GetShardIterator, GetRecords:
def test_streams_operations(test_table_s, dynamodbstreams, metrics):
    # Just to verify that these operations are counted, they don't have
    # to pass. So we can use them on a table which does not have
    # streams enabled, and bogus ARNs, ignoring the errors. This makes
    # this test faster than actually testing working streams (which we
    # test thoroughly in test_streams.py).
    with check_increases_operation(metrics, ['ListStreams', 'DescribeStream', 'GetShardIterator', 'GetRecords']):
        dynamodbstreams.list_streams(TableName=test_table_s.name)
        arn=random_string(37)
        with pytest.raises(ClientError, match='ValidationException'):
            dynamodbstreams.describe_stream(StreamArn=arn)
        shard_id=random_string(28)
        with pytest.raises(ClientError, match='ValidationException'):
            dynamodbstreams.get_shard_iterator(StreamArn=arn, ShardId=shard_id, ShardIteratorType='LATEST')
        shard_iterator='garbage'
        with pytest.raises(ClientError, match='ValidationException'):
            dynamodbstreams.get_records(ShardIterator=shard_iterator)

# TODO: The following DynamoDB operations are not yet supported by Alternator,
# so we can't increment their metrics so we don't have tests for them:
# CreateBackup, DeleteBackup, DescribeBackup, DescribeContinuousBackups,
# ListBackups, RestoreTableFromBackup, RestoreTableToPointInTime,
# UpdateContinuousBackups, TransactGetItems, TransactWriteItems,
# CreateGlobalTable, DescribeGlobalTable, DescribeGlobalTableSettings,
# ListGlobalTables, UpdateGlobalTable, UpdateGlobalTableSettings,
# DescribeLimits.

###### Test metrics that are latency histograms of DynamoDB API operations:

# Check that an operation sets the desired latency histograms to non-zero.
# We don't know what this latency should be, but we can still check that
# the desired latency metric gets updated.
#
# A latency histogram metric "scylla_alternator_op_latency" is actually three
# separate metrics: scylla_alternator_op_latency_count, ..._sum and ..._bucket.
# As discussed in issue #18847, we cannot assume that the _sum must increase
# on every request (it is possible for it to stay unchanged if the request is
# very short and to sum until now was high). But we can rely on the _count
# to change when the latency is updated, so that's what we'll check here.
# Remember that the goal of this test isn't to verify that the histogram
# metrics code is correct, but to verify that Alternator didn't forget
# to update latencies for one kind of operation (#17616, and compare #9406),
# and to do that checking that ..._count increases for that op is enough.
@contextmanager
def check_sets_latency_by_metric(metrics, operation_names, metric_name, extra_labels=None):
    def labels(op):
        d = {'op': op}
        if extra_labels:
            d.update(extra_labels)
        return d
    the_metrics = get_metrics(metrics)
    saved_latency_count = { x: get_metric(metrics, f'{metric_name}_count', labels(x), the_metrics) for x in operation_names }
    yield
    the_metrics = get_metrics(metrics)
    for op in operation_names:
        # The total "count" on all shards should strictly increase
        assert saved_latency_count[op] < get_metric(metrics, f'{metric_name}_count', labels(op), the_metrics)

def check_sets_latency(metrics, operation_names):
    return check_sets_latency_by_metric(metrics, operation_names, 'scylla_alternator_op_latency')

# Test latency metrics for PutItem, GetItem, DeleteItem, UpdateItem.
# We can't check what exactly the latency is - just that it gets updated.
def test_item_latency(test_table_s, metrics):
    with check_sets_latency(metrics, ['DeleteItem', 'GetItem', 'PutItem', 'UpdateItem', 'BatchWriteItem', 'BatchGetItem']):
        p = random_string()
        test_table_s.put_item(Item={'p': p})
        test_table_s.get_item(Key={'p': p})
        test_table_s.delete_item(Key={'p': p})
        test_table_s.update_item(Key={'p': p})
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}}]})
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': [{'p': random_string()}], 'ConsistentRead': True}})

def test_item_latency_per_table(test_table_s, metrics):
    with check_sets_latency_by_metric(metrics, ['DeleteItem', 'GetItem', 'PutItem', 'UpdateItem', 'BatchWriteItem', 'BatchGetItem'], 'scylla_alternator_table_op_latency', {'cf': test_table_s.name}):
        p = random_string()
        test_table_s.put_item(Item={'p': p})
        test_table_s.get_item(Key={'p': p})
        test_table_s.delete_item(Key={'p': p})
        test_table_s.update_item(Key={'p': p})
        test_table_s.meta.client.batch_write_item(RequestItems = {
            test_table_s.name: [{'PutRequest': {'Item': {'p': random_string(), 'a': 'hi'}}}]})
        test_table_s.meta.client.batch_get_item(RequestItems = {
            test_table_s.name: {'Keys': [{'p': random_string()}], 'ConsistentRead': True}})

# Test latency metrics for Query and Scan, both global and per-table.
def test_scan_query_latency(test_table_s, metrics):
    with check_sets_latency(metrics, ['Query', 'Scan']):
        test_table_s.scan(Limit=1)
        test_table_s.query(Limit=1, KeyConditionExpression='p=:p',
            ExpressionAttributeValues={':p': 'dog'})

def test_scan_query_latency_per_table(test_table_s, metrics):
    with check_sets_latency_by_metric(metrics, ['Query', 'Scan'], 'scylla_alternator_table_op_latency', {'cf': test_table_s.name}):
        test_table_s.scan(Limit=1)
        test_table_s.query(Limit=1, KeyConditionExpression='p=:p',
            ExpressionAttributeValues={':p': 'dog'})

# Test latency metrics for GetRecords. Other Streams-related operations -
# ListStreams, DescribeStream, and GetShardIterator, have an operation
# count (tested above) but do NOT currently have a latency histogram.
def test_streams_latency(dynamodb, dynamodbstreams, metrics):
    # Whereas the *count* metric for various operations also counts failed
    # operations so we could write this test without a real stream, the
    # latency metrics are only updated for *successful* operations so we
    # need to use a real Alternator Stream in this test.
    with new_test_table(dynamodb,
        KeySchema=[{ 'AttributeName': 'p', 'KeyType': 'HASH' }],
        AttributeDefinitions=[{ 'AttributeName': 'p', 'AttributeType': 'S' }],
        StreamSpecification={ 'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'}
        ) as table:
        arn, _ = wait_for_active_stream(dynamodbstreams, table)
        desc = dynamodbstreams.describe_stream(StreamArn=arn)
        shard_id = desc['StreamDescription']['Shards'][0]['ShardId'];
        it = dynamodbstreams.get_shard_iterator(StreamArn=arn, ShardId=shard_id, ShardIteratorType='LATEST')['ShardIterator']
        with check_sets_latency(metrics, ['GetRecords']):
            dynamodbstreams.get_records(ShardIterator=it)

# Test that a successful GetRecords call increments both
# scylla_alternator_returned_records (by the number of records returned) and
# scylla_alternator_operation_size_kb{op="GetRecords"} (the response-size
# histogram).
# This test does not verify the correctness of the measured operation_size_kb,
# just that it gets updated.
def test_getrecords_records_and_size(dynamodb, dynamodbstreams, metrics):
    with new_test_table(dynamodb,
        KeySchema=[{ 'AttributeName': 'p', 'KeyType': 'HASH' }],
        AttributeDefinitions=[{ 'AttributeName': 'p', 'AttributeType': 'S' }],
        StreamSpecification={ 'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'}
        ) as table:
        arn, _ = wait_for_active_stream(dynamodbstreams, table)
        # Get TRIM_HORIZON iterators for all shards so we catch the writes
        # regardless of which shard each item's partition key maps to.
        desc = dynamodbstreams.describe_stream(StreamArn=arn)
        iterators = {
            shard['ShardId']: dynamodbstreams.get_shard_iterator(
                StreamArn=arn, ShardId=shard['ShardId'],
                ShardIteratorType='TRIM_HORIZON')['ShardIterator']
            for shard in desc['StreamDescription']['Shards']
        }
        # Write some 2 items that should eventually appear in the stream:
        for i in range(2):
            table.put_item(Item={'p': random_string(), 'x': i})
        before_records = get_metric(metrics, 'scylla_alternator_returned_records')
        before_size = get_metric(metrics, 'scylla_alternator_operation_size_kb_count', {'op': 'GetRecords'})
        # Poll all shards until at least 2 records appear (the stream may
        # have a short delay, and items with random keys may land on
        # different shards).
        nreturned = 0
        deadline = time.time() + 60
        while time.time() < deadline and nreturned < 2:
            for shard_id, it in iterators.items():
                if it is None:
                    continue
                result = dynamodbstreams.get_records(ShardIterator=it)
                nreturned += len(result['Records'])
                iterators[shard_id] = result.get('NextShardIterator')
            if nreturned < 2:
                time.sleep(0.1)
        assert nreturned >= 2
        after_records = get_metric(metrics, 'scylla_alternator_returned_records')
        after_size = get_metric(metrics, 'scylla_alternator_operation_size_kb_count', {'op': 'GetRecords'})
        assert after_records >= before_records + nreturned
        assert after_size > before_size

# Test that GetRecords also updates per-table metrics: operation count,
# latency, returned_records, and operation_size_kb{op="GetRecords"}.
def test_getrecords_per_table_stats(dynamodb, dynamodbstreams, metrics):
    with new_test_table(dynamodb,
        KeySchema=[{ 'AttributeName': 'p', 'KeyType': 'HASH' }],
        AttributeDefinitions=[{ 'AttributeName': 'p', 'AttributeType': 'S' }],
        StreamSpecification={ 'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'}
        ) as table:
        arn, _ = wait_for_active_stream(dynamodbstreams, table)
        # Get TRIM_HORIZON iterators for all shards so we catch all writes.
        desc = dynamodbstreams.describe_stream(StreamArn=arn)
        iterators = {
            shard['ShardId']: dynamodbstreams.get_shard_iterator(
                StreamArn=arn, ShardId=shard['ShardId'],
                ShardIteratorType='TRIM_HORIZON')['ShardIterator']
            for shard in desc['StreamDescription']['Shards']
        }
        for i in range(2):
            table.put_item(Item={'p': random_string(), 'x': i})
        cf = table.name
        before_count = get_metric(metrics, 'scylla_alternator_table_operation', {'op': 'GetRecords', 'cf': cf})
        before_latency_count = get_metric(metrics, 'scylla_alternator_table_op_latency_count', {'op': 'GetRecords', 'cf': cf})
        before_records = get_metric(metrics, 'scylla_alternator_table_returned_records', {'cf': cf})
        before_size = get_metric(metrics, 'scylla_alternator_table_operation_size_kb_count', {'op': 'GetRecords', 'cf': cf})
        nreturned = 0
        npolls = 0
        deadline = time.time() + 60
        while time.time() < deadline and nreturned < 2:
            for shard_id, it in list(iterators.items()):
                if it is None:
                    continue
                result = dynamodbstreams.get_records(ShardIterator=it)
                nreturned += len(result['Records'])
                npolls += 1
                iterators[shard_id] = result.get('NextShardIterator')
            if nreturned < 2:
                time.sleep(0.1)
        assert nreturned >= 2
        after_count = get_metric(metrics, 'scylla_alternator_table_operation', {'op': 'GetRecords', 'cf': cf})
        after_latency_count = get_metric(metrics, 'scylla_alternator_table_op_latency_count', {'op': 'GetRecords', 'cf': cf})
        after_records = get_metric(metrics, 'scylla_alternator_table_returned_records', {'cf': cf})
        after_size = get_metric(metrics, 'scylla_alternator_table_operation_size_kb_count', {'op': 'GetRecords', 'cf': cf})
        assert after_count == before_count + npolls
        assert after_latency_count == before_latency_count + npolls
        assert after_records == before_records + nreturned
        assert after_size == before_size + npolls

###### Test metrics that are item size histograms of DynamoDB API operations which manipulate data:
# Tests for histogram metrics operation_size_kb.

INF = float('inf')

def check_histogram_metric_increases(op, name, metrics, do_test, probes):
    points = [[value, {'op': op, 'le': le}] for value, le in probes]
    metric_bucket = f'scylla_alternator_table_{name}_bucket'
    with check_increases_metric_exact(metrics, metric_bucket, points):
        do_test()

@pytest.mark.parametrize("force_rbw", [True, False])
def test_get_item_size_not_found_doesnt_increase_the_metric(dynamodb, test_table_s, metrics, force_rbw):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', str(force_rbw).lower()):
        def do_test():
            test_table_s.get_item(Key={'p': random_string()})
        check_histogram_metric_increases('GetItem', 'operation_size_kb', metrics, do_test, [(0, bucket(INF))])

@pytest.mark.parametrize("force_rbw", [True, False])
def test_get_item_size_item_falls_into_appropriate_bucket(dynamodb, test_table_s, metrics, force_rbw):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', str(force_rbw).lower()):
        pk = random_string()
        test_table_s.put_item(Item={'p': pk, 'a': 'a' * 7 * KB, 'b': 'b' * 10 * KB})
        def do_test():
            test_table_s.get_item(Key={'p': pk})
        check_histogram_metric_increases('GetItem', 'operation_size_kb', metrics, do_test, [(0, bucket(16)), (1, bucket(16.1)), (1, bucket(INF))])

def test_put_item_many_items_fall_into_appropriate_buckets(test_table_s, metrics):
    def do_test():
        pk = random_string()
        test_table_s.put_item(Item={'p': pk, 'a': 'a' * 1 * KB, 'b': 'b' * 5 * KB})
        test_table_s.put_item(Item={'p': pk, 'a': 'a' * 6 * KB})
        test_table_s.put_item(Item={'p': pk, 'a': 'a' * 401 * KB})
    check_histogram_metric_increases('PutItem', 'operation_size_kb', metrics, do_test, [(0, prev_bucket(6.1)), (2, bucket(6.1)), (2, prev_bucket(401.1)), (3, bucket(401.1)), (3, bucket(INF))])

# Verify that only the new item size is counted in the histogram. The WCU is
# calculated as the maximum of the old and new item sizes, but the histogram
# should log only the new item size.
def test_put_item_increases_metrics_for_new_item_size_only(test_table_s, metrics):
    pk = random_string()
    points = [[value, {'op': 'PutItem', 'le': le}] for value, le in [(0, prev_bucket(6.1)), (1, bucket(6.1)), (1, bucket(INF))]]

    test_table_s.put_item(Item={'p': pk, 'b': 'b' * 3 * KB})
    with check_increases_metric_exact(metrics, 'scylla_alternator_table_operation_size_kb_bucket', points):
        test_table_s.put_item(Item={'p': pk, 'a': 'a' * 6 * KB})

@pytest.mark.parametrize("force_rbw", [True, False])
def test_delete_item_is_zero_for_nonexistent_item(dynamodb, test_table_s, metrics, force_rbw):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', str(force_rbw).lower()):
        def do_test():
            test_table_s.delete_item(Key={'p': random_string()})
        check_histogram_metric_increases('DeleteItem', 'operation_size_kb', metrics, do_test, [(0, bucket(INF))])

@pytest.mark.parametrize("force_rbw", [True, False])
def test_delete_item_many_items_fall_into_appropriate_buckets(dynamodb, test_table_s, metrics, force_rbw):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', str(force_rbw).lower()):
        if force_rbw:
            points = [[value, {'op': 'DeleteItem', 'le': le}] for value, le in [(0, prev_bucket(24.1)), (1, bucket(24.1)), (1, prev_bucket(378.1)), (2, bucket(378.1)), (3, bucket(INF))]]
        else:
            points = [[0, {'op': 'DeleteItem', 'le': bucket(INF)}]]

        # ~378KB, ~24KB, ~401KB
        pks = [random_string() for _ in range(3)]
        test_table_s.put_item(Item={'p': pks[0], 'a': 'a' * 128 * KB, 'b': 'b' * 250 * KB})
        test_table_s.put_item(Item={'p': pks[1], 'a': 'a' * 24 * KB})
        test_table_s.put_item(Item={'p': pks[2], 'a': 'a' * 447 * KB})
        with check_increases_metric_exact(metrics, 'scylla_alternator_table_operation_size_kb_bucket', points):
            for pk in pks:
                test_table_s.delete_item(Key={'p': pk})

# The item does not exist, so only the new item size is counted in the histogram.
@pytest.mark.parametrize("force_rbw", [True, False])
def test_update_item_single_pk_item(dynamodb, test_table_s, metrics, force_rbw):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', str(force_rbw).lower()):
        def do_test():
            test_table_s.update_item(Key={'p': random_string()})
        check_histogram_metric_increases('UpdateItem', 'operation_size_kb', metrics, do_test, [(1, bucket(0.1)), (1, bucket(INF))])

@pytest.mark.xfail(reason="Updates doesn't add up the existing parameters and the new parameters. This issue will be fixed in a next PR.")
def test_update_item_many_items_fall_into_appropriate_buckets(dynamodb, test_table_s, metrics):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', 'true'):
        pk = random_string()
        test_table_s.put_item(Item={'p': pk, 'a': 'a'})

        def do_test():
            # Update 1: item becomes ~216KB
            test_table_s.update_item(Key={'p': pk}, UpdateExpression="SET b = :b, c = :c", ExpressionAttributeValues={':b': 'b' * 47 * KB, ':c': 'c' * 169 * KB})
            # Update 2: item becomes ~250KB, 34KB + 216KB = 250KB logged
            test_table_s.update_item(Key={'p': pk}, UpdateExpression="SET a = :a", ExpressionAttributeValues={':a': 'a' * 34 * KB})
            # Update 3: item becomes ~550KB, 250KB + 300KB = 550KB logged
            test_table_s.update_item(Key={'p': pk}, UpdateExpression="SET a = :a", ExpressionAttributeValues={':a': 'a' * 300 * KB})
        check_histogram_metric_increases('UpdateItem', 'operation_size_kb', metrics, do_test, [(0, prev_bucket(216.1)), (2, bucket(250.1)), (2, prev_bucket(550.1)), (3, bucket(INF))])

# Verify that only the new item size is counted in the histogram if RBW is
# disabled, and both sizes if it is enabled. The WCU is calculated as the
# maximum of the old and new item sizes.
@pytest.mark.parametrize("force_rbw", [pytest.param(True, marks=pytest.mark.xfail(reason="Updates don't consider the larger of the old item size and the new item size.")), False])
def test_update_item_increases_metrics_for_new_item_size_only(dynamodb, test_table_s, metrics, force_rbw):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', str(force_rbw).lower()):
        if force_rbw:
            points = [(0, prev_bucket(32.1)), (1, bucket(32.1)), (1, bucket(INF))]
        else:
            points = [(0, prev_bucket(22.1)), (1, bucket(22.1)), (1, bucket(INF))]

        pk = random_string()
        test_table_s.put_item(Item={'p': pk, 'a': 'a' * 10 * KB })
        def do_test():
            test_table_s.update_item(Key={'p': pk}, UpdateExpression="SET a = :a", ExpressionAttributeValues={':a': 'a' * 22 * KB})
        check_histogram_metric_increases('UpdateItem', 'operation_size_kb', metrics, do_test, points)

def test_batch_get_item_size_no_items_increases_zero_interval(test_table_s, metrics):
    def do_test():
        # An item whose size rounds down to 0 KB shouldn't increase any metric.
        test_table_s.meta.client.batch_get_item(RequestItems={
            test_table_s.name: {
                'Keys': [{'p': random_string()}],
                'ConsistentRead': True,
            }
        })
    check_histogram_metric_increases('BatchGetItem', 'operation_size_kb', metrics, do_test, [(0, bucket(INF))])

@pytest.mark.parametrize("force_rbw", [True, False])
def test_batch_get_item_size_256kb_item_falls_into_appropriate_bucket(dynamodb, test_table_s, metrics, force_rbw):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', str(force_rbw).lower()):
        def do_test():
            pk = random_string()
            test_table_s.put_item(Item={'p': pk, 'a': 'a' * 256 * KB})
            test_table_s.meta.client.batch_get_item(RequestItems={
                test_table_s.name: {
                    'Keys': [{'p': pk}],
                    'ConsistentRead': True,
                }
            })
        check_histogram_metric_increases('BatchGetItem', 'operation_size_kb', metrics, do_test, [(0, prev_bucket(256.1)), (1, bucket(256.1)), (1, bucket(INF))])

@pytest.mark.parametrize("force_rbw", [True, False])
def test_batch_get_item_size_many_items_fall_into_appropriate_buckets(dynamodb, test_table_s, metrics, force_rbw):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', str(force_rbw).lower()):
        def do_test():
            pk = random_string()
            pk2 = random_string()
            pk3 = random_string()
            test_table_s.put_item(Item={'p': pk, 'a': 'a' * 2 * KB, 'b': 'b' * 8 * KB})
            test_table_s.put_item(Item={'p': pk3, 'a': 'a' * 7 * KB})
            test_table_s.meta.client.batch_get_item(RequestItems={
                test_table_s.name: {
                    'Keys': [{'p': pk}, {'p': pk2}, {'p': pk3}],
                    'ConsistentRead': True,
                }
            })
        check_histogram_metric_increases('BatchGetItem', 'operation_size_kb', metrics, do_test, [(0, prev_bucket(7.1)), (1, bucket(7.1)),
                                                                                                 (1, prev_bucket(10.1)), (2, bucket(10.1)), (2, bucket(INF))])

def test_batch_write_item_many_putitems_falls_into_appropriate_bucket(dynamodb, test_table_s, metrics):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', 'true'):
        def do_test():
            items = [
                {'PutRequest': {'Item': {'p': random_string(), 'a': 'a' * 47 * KB, 'b': 'b' * 169 * KB}}},
                {'PutRequest': {'Item': {'p': random_string(), 'a': 'a' * 80 * KB}}},
            ]
            test_table_s.meta.client.batch_write_item(RequestItems={test_table_s.name: items})
        check_histogram_metric_increases('BatchWriteItem', 'operation_size_kb', metrics, do_test, [(0, prev_bucket(80.1)), (1, bucket(80.1)),
                                                                                                   (1, prev_bucket(216.1)), (2, bucket(216.1)), (2, bucket(INF))])

def test_batch_write_item_increases_metrics_for_bigger_item_only(dynamodb, test_table_s, metrics):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', 'true'):
        pk = random_string()
        probes = [[value, {'op': 'BatchWriteItem', 'le': le}] for value, le in [(0, prev_bucket(250.1)), (1, bucket(250.1)), (1, bucket(INF))]]
        test_table_s.put_item(Item={'p': pk, 'a': 'a', 'b': 'b' * 250 * KB})
        with check_increases_metric_exact(metrics, 'scylla_alternator_table_operation_size_kb_bucket', probes):
            test_table_s.meta.client.batch_write_item(RequestItems={
                test_table_s.name: [{'PutRequest': {'Item': {'p': pk, 'a': 'a' * 128 * KB}}}]
            })

### Test isolation of operation_size_kb metrics between multiple tables:
# The tests check if operations on two different tables don't affect each
# others' metrics.

def check_table_histogram_metric_increases(op, metrics, do_test, table_name_and_probes):
    points = [[value, {'op': op, 'le': le, 'cf': table_name}] for table_name in table_name_and_probes for value, le in table_name_and_probes[table_name]]
    with check_increases_metric_exact(metrics, 'scylla_alternator_table_operation_size_kb_bucket', points):
        do_test()

def test_get_item_size_separate_tables_track_metrics_independently(test_table_s, test_table_s_2, metrics):
    # Prepare items in both tables
    pk_1 = random_string()
    pk_2 = random_string()
    test_table_s.put_item(Item={'p': pk_1, 'a': 'a' * 12 * KB})  # 12KB item
    test_table_s_2.put_item(Item={'p': pk_2, 'a': 'a' * 35 * KB})  # 35KB item

    def do_test():
        # Table1: Get 12KB+ item. Should fall in (12.000000, 14.000000] bucket
        test_table_s.get_item(Key={'p': pk_1})
        # Table2: Get 35KB+ item. Should fall in (35.000000, 42.000000] bucket
        test_table_s_2.get_item(Key={'p': pk_2})

    check_table_histogram_metric_increases('GetItem', metrics, do_test, {
        test_table_s.name: [(0, prev_bucket(12.1)), (1, bucket(12.1)), (1, bucket(INF))],
        test_table_s_2.name: [(0, prev_bucket(35.1)), (1, bucket(35.1)), (1, bucket(INF))],
    })

def test_put_item_size_separate_tables_track_metrics_independently(test_table_s, test_table_s_2, metrics):
    def do_test():
        # Table1: Put 8KB item. Should fall in (8.000000, 10.000000] bucket
        pk_1 = random_string()
        test_table_s.put_item(Item={'p': pk_1, 'a': 'a' * 8 * KB})
        # Table2: Put 50KB item. Should fall in (50.000000, 60.000000] bucket
        pk_2 = random_string()
        test_table_s_2.put_item(Item={'p': pk_2, 'a': 'a' * 50 * KB})

    check_table_histogram_metric_increases('PutItem', metrics, do_test, {
        test_table_s.name: [(0, prev_bucket(8.1)), (1, bucket(8.1)), (1, bucket(INF))],
        test_table_s_2.name: [(0, prev_bucket(50.1)), (1, bucket(50.1)), (1, bucket(INF))],
    })

def test_delete_item_size_separate_tables_track_metrics_independently(dynamodb, test_table_s, test_table_s_2, metrics):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', 'true'):
        # Prepare items in both tables
        pk_1 = random_string()
        pk_2 = random_string()
        test_table_s.put_item(Item={'p': pk_1, 'a': 'a' * 60 * KB})  # 60KB item
        test_table_s_2.put_item(Item={'p': pk_2, 'a': 'a' * 86 * KB})  # 86KB item

        def do_test():
            # Table1: Delete 60KB+ item. Should fall in (60.000000, 72.000000] bucket
            test_table_s.delete_item(Key={'p': pk_1})
            # Table2: Delete 86KB item. Should fall in (86.000000, 103.000000] bucket
            test_table_s_2.delete_item(Key={'p': pk_2})

        check_table_histogram_metric_increases('DeleteItem', metrics, do_test, {
            test_table_s.name: [(0, prev_bucket(60.1)), (1, bucket(60.1)), (1, bucket(INF))],
            test_table_s_2.name: [(0, prev_bucket(86.1)), (1, bucket(86.1)), (1, bucket(INF))],
        })

def test_update_item_size_separate_tables_track_metrics_independently(dynamodb, test_table_s, test_table_s_2, metrics):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', 'true'):
        # Prepare items in both tables
        pk_1 = random_string()
        pk_2 = random_string()
        test_table_s.put_item(Item={'p': pk_1})
        test_table_s_2.put_item(Item={'p': pk_2})

        def do_test():
            # Table1: Update to create 24KB+ item. Should fall in (24.000000, 29.000000] bucket
            test_table_s.update_item(Key={'p': pk_1}, UpdateExpression="SET a = :a",
                                     ExpressionAttributeValues={':a': 'a' * 24 * KB})
            # Table2: Update to create 72KB+ item. Should fall in (72.000000, 86.000000] bucket
            test_table_s_2.update_item(Key={'p': pk_2}, UpdateExpression="SET b = :b",
                                       ExpressionAttributeValues={':b': 'b' * 72 * KB})

        check_table_histogram_metric_increases('UpdateItem', metrics, do_test, {
            test_table_s.name: [(0, prev_bucket(24.1)), (1, bucket(24.1)), (1, bucket(INF))],
            test_table_s_2.name: [(0, prev_bucket(72.1)), (1, bucket(72.1)), (1, bucket(INF))],
        })

def test_batch_get_item_size_separate_tables_track_metrics_independently(test_table_s, test_table_s_2, metrics):
    # Prepare items in both tables
    pk_1 = random_string()
    pk_2 = random_string()
    test_table_s.put_item(Item={'p': pk_1, 'a': 'a' * 72 * KB})  # 72KB item
    test_table_s_2.put_item(Item={'p': pk_2, 'a': 'a' * 86 * KB})  # 86KB item

    def do_test():
        # Table1: BatchGet 72KB+ item. Should fall in (72.000000, 86.000000] buckets
        test_table_s.meta.client.batch_get_item(RequestItems={
            test_table_s.name: {
                'Keys': [{'p': pk_1}],
                'ConsistentRead': True,
            }
        })
        # Table2: BatchGet 86KB item. Should fall in (86.000000, 103.000000] bucket
        test_table_s_2.meta.client.batch_get_item(RequestItems={
            test_table_s_2.name: {
                'Keys': [{'p': pk_2}],
                'ConsistentRead': True,
            }
        })

    check_table_histogram_metric_increases('BatchGetItem', metrics, do_test, {
        test_table_s.name: [(0, prev_bucket(72.1)), (1, bucket(72.1)), (1, bucket(INF))],
        test_table_s_2.name: [(0, prev_bucket(86.1)), (1, bucket(86.1)), (1, bucket(INF))],
    })

def test_batch_write_item_size_separate_tables_track_metrics_independently(dynamodb, test_table_s, test_table_s_2, metrics):
    with scylla_config_temporary(dynamodb, 'alternator_force_read_before_write', 'true'):
        def do_test():
            # Table1: BatchWrite 60KB item. Should fall in (60.000000, 72.000000] bucket
            items_1 = [{'PutRequest': {'Item': {'p': random_string(), 'a': 'a' * 60 * KB}}}]
            test_table_s.meta.client.batch_write_item(RequestItems={test_table_s.name: items_1})
            # Table2: BatchWrite 86KB item. Should fall in (86.000000, 103.000000] bucket
            items_2 = [{'PutRequest': {'Item': {'p': random_string(), 'a': 'a' * 86 * KB}}}]
            test_table_s_2.meta.client.batch_write_item(RequestItems={test_table_s_2.name: items_2})

        check_table_histogram_metric_increases('BatchWriteItem', metrics, do_test, {
            test_table_s.name: [(0, prev_bucket(60.1)), (1, bucket(60.1)), (1, bucket(INF))],
            test_table_s_2.name: [(0, prev_bucket(86.1)), (1, bucket(86.1)), (1, bucket(INF))],
        })

###### Test for other metrics, not counting specific DynamoDB API operations:

# Test that unsupported operations operations increment a counter. Instead
# using an actual unsupported operation - which can change in the future as
# Alternator supports more operations - let's use a bogus operation name
# which will never be implemented.
# An unsupported operation also increments the total_operations counter.
def test_unsupported_operation(dynamodb, metrics):
    with check_increases_metric(metrics, ['scylla_alternator_unsupported_operations', 'scylla_alternator_total_operations']):
        req = get_signed_request(dynamodb, 'BoguousOperationName', '{}')
        requests.post(req.url, headers=req.headers, data=req.body, verify=False, cert=req.cert)

# Test that also supported operations (such as DescribeEndPoints in this
# example) increment the total_operations metric:
def test_total_operations(dynamodb, metrics):
    with check_increases_metric(metrics, ['scylla_alternator_total_operations']):
        dynamodb.meta.client.describe_endpoints()

# A fixture to read alternator-ttl-period-in-seconds from Scylla's
# configuration. If we're testing something which isn't Scylla, or
# this configuration does not exist, skip this test. If the configuration
# isn't low enough (it is more than one second), skip this test unless
# the "--runveryslow" option is used.
@pytest.fixture(scope="module")
def alternator_ttl_period_in_seconds(dynamodb, request):
    # If not running on Scylla, skip the test
    if is_aws(dynamodb):
        skip_env('Scylla-only test skipped')
    # In Scylla, we can inspect the configuration via a system table
    # (which is also visible in Alternator)
    period = scylla_config_read(dynamodb, 'alternator_ttl_period_in_seconds')
    if period is None:
        skip_env('missing TTL feature, skipping test')
    period = float(period)
    if period > 1 and not request.config.getoption('runveryslow'):
        skip_env('need --runveryslow option to run')
    return period

# Test metrics of the background expiration thread run for Alternator's TTL
# feature. The metrics tested in this test are scylla_expiration_scan_passes,
# scylla_expiration_scan_table and scylla_expiration_items_deleted. The
# metric scylla_expiration_secondary_ranges_scanned is not tested in this
# test - testing it requires a multi-node cluster because it counts the
# number of times that this node took over another node's expiration duty.
#
# Unfortunately, to see TTL expiration in action this test may need to wait
# up to the setting of alternator_ttl_period_in_seconds. test/alternator/run
# sets this to 1 second, which becomes the maximum delay of this test, but
# if it is set higher we skip this test unless --runveryslow is enabled.
def test_ttl_stats(dynamodb, metrics, alternator_ttl_period_in_seconds):
    print(alternator_ttl_period_in_seconds)
    with check_increases_metric(metrics, ['scylla_expiration_scan_passes', 'scylla_expiration_scan_table', 'scylla_expiration_items_deleted']):
        with new_test_table(dynamodb,
            KeySchema=[ { 'AttributeName': 'p', 'KeyType': 'HASH' }, ],
            AttributeDefinitions=[ { 'AttributeName': 'p', 'AttributeType': 'S' } ]) as table:
            # Insert one already-expired item, and then enable TTL:
            p0 = random_string()
            table.put_item(Item={'p': p0, 'expiration': int(time.time())-60})
            assert 'Item' in table.get_item(Key={'p': p0})
            client = table.meta.client
            client.update_time_to_live(TableName=table.name,
                TimeToLiveSpecification= {'AttributeName': 'expiration', 'Enabled': True})
            # After alternator_ttl_period_in_seconds, we expect the metrics
            # to have increased. Add some time to that, to account for
            # extremely overloaded test machines.
            start_time = time.time()
            while time.time() < start_time + alternator_ttl_period_in_seconds + 120:
                if not 'Item' in table.get_item(Key={'p': p0}):
                    break
                time.sleep(0.1)
            assert not 'Item' in table.get_item(Key={'p': p0})

# The following tests check the authentication and authorization failure
# counters:
#  * scylla_alternator_authentication_failures
#  * scylla_alternator_authorization_failures
# as well as their interaction with the alternator_enforce_authorization
# and alternator_warn_authorization configuration options:
#
# 1. When alternator_enforce_authorization and alternator_warn_authorization
#    are both set to "false", these two metrics aren't incremented (and
#    operations are allowed).
# 2. When alternator_enforce_authorization is set to false but
#    alternator_warn_authorization is set to true, the two metrics are
#    incremented but the operations are still allowed.
# 3. When alternator_enforce_authorization is set to "true", the two metrics
#    are incremented and the operations are not allowed.
#
# We have several tests here, for several kinds of authentication and
# authorization errors. These are tests for issue #25308.

@contextmanager
def scylla_config_auth_temporary(dynamodb, enforce_auth, warn_auth):
    with scylla_config_temporary(dynamodb, 'alternator_enforce_authorization', 'true' if enforce_auth else 'false'):
        with scylla_config_temporary(dynamodb, 'alternator_warn_authorization', 'true' if warn_auth else 'false'):
            yield

# authentication failure 1: bogus username and secret key
@pytest.mark.parametrize("enforce_auth", [True, False])
@pytest.mark.parametrize("warn_auth", [True, False])
def test_authentication_failure_1(dynamodb, metrics, test_table_s, enforce_auth, warn_auth):
    with scylla_config_auth_temporary(dynamodb, enforce_auth, warn_auth):
        with new_dynamodb(dynamodb, 'bogus_username', 'bogus_secret_key') as d:
            # We don't expect get_item() to find any item, we just care if
            # to see if it experiences an authentication failure, and if
            # it increments the authentication failure metric.
            saved_auth_failures = get_metric(metrics, 'scylla_alternator_authentication_failures')
            tab = d.Table(test_table_s.name)
            try:
                tab.get_item(Key={'p': 'dog'})
                operation_succeeded = True
            except ClientError as e:
                assert 'UnrecognizedClientException' in str(e)
                operation_succeeded = False
            if enforce_auth:
                assert not operation_succeeded
            else:
                assert operation_succeeded
            new_auth_failures = get_metric(metrics, 'scylla_alternator_authentication_failures')
            if warn_auth or enforce_auth:
                # If Alternator has any reason to check the authentication
                # headers (i.e., either warn_auth or enforce_auth is enabled)
                # then it will count the errors.
                assert new_auth_failures == saved_auth_failures + 1
            else:
                # If Alternator has no reason to check the authentication
                # headers (i.e., both warn_auth and enforce_auth are off)
                # it won't check - and won't find or count auth errors.
                assert new_auth_failures == saved_auth_failures

# authentication failure 2: real username, wrong secret key
# Unfortunately, tests that create a new role need to use CQL too.
@pytest.mark.parametrize("enforce_auth", [True, False])
@pytest.mark.parametrize("warn_auth", [True, False])
def test_authentication_failure_2(dynamodb, cql, metrics, test_table_s, enforce_auth, warn_auth):
    with scylla_config_auth_temporary(dynamodb, enforce_auth, warn_auth):
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, 'bogus_secret_key') as d:
                saved_auth_failures = get_metric(metrics, 'scylla_alternator_authentication_failures')
                tab = d.Table(test_table_s.name)
                try:
                    tab.get_item(Key={'p': 'dog'})
                    operation_succeeded = True
                except ClientError as e:
                    assert 'UnrecognizedClientException' in str(e)
                    operation_succeeded = False
                if enforce_auth:
                    assert not operation_succeeded
                else:
                    assert operation_succeeded
                new_auth_failures = get_metric(metrics, 'scylla_alternator_authentication_failures')
                if enforce_auth or warn_auth:
                    assert new_auth_failures == saved_auth_failures + 1
                else:
                    assert new_auth_failures == saved_auth_failures

# Authorization failure - a valid user but without permissions to do a
# given operation.
@pytest.mark.parametrize("enforce_auth", [True, False])
@pytest.mark.parametrize("warn_auth", [True, False])
def test_authorization_failure(dynamodb, cql, metrics, test_table_s, enforce_auth, warn_auth):
    with scylla_config_auth_temporary(dynamodb, enforce_auth, warn_auth):
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                saved_auth_failures = get_metric(metrics, 'scylla_alternator_authorization_failures')
                tab = d.Table(test_table_s.name)
                try:
                    # Note that the new role is not a superuser, so should
                    # not have permissions to read from this table created
                    # earlier by the superuser.
                    tab.get_item(Key={'p': 'dog'})
                    operation_succeeded = True
                except ClientError as e:
                    assert 'AccessDeniedException' in str(e)
                    operation_succeeded = False
                if enforce_auth:
                    assert not operation_succeeded
                else:
                    assert operation_succeeded
                new_auth_failures = get_metric(metrics, 'scylla_alternator_authorization_failures')
                if enforce_auth or warn_auth:
                    assert new_auth_failures == saved_auth_failures + 1
                else:
                    assert new_auth_failures == saved_auth_failures

# Some users looked for a metric which counts read and write activity and
# that both CQL and Alternator operations increment, and found the metrics
# scylla_storage_proxy_coordinator_{read,write}_latency_count. This is a
# regression test to make sure that Alternator operations continue to
# increment these metrics. We can modify or remove this test if we decide
# one day that we don't really need these specific metrics.
#
# Because this metric is not per-table, we can't assert exactly how much
# the metric increases after an operation - because there is always the
# risk that some concurrent operation (e.g., the driver reads some system
# table) can also increment the same metric. So we can only assert that
# the metric increases - but not by how much.
#
# Note: a Scan operation does *not* increment read_latency_count. The code in
# storage_proxy treats it not as a "read" but as a "range read" (referring to
# a range of partitions, as opposed to a single partition), so it updates a
# separate counter stats.range, but unlike stats.read it is not exposed
# as a Prometheus metric, so we cannot test Scan in this test.
def test_storage_proxy_coordinator_metrics(test_table_s, metrics):
    read_count = 'scylla_storage_proxy_coordinator_read_latency_count'
    write_count = 'scylla_storage_proxy_coordinator_write_latency_count'
    p = random_string()
    with check_increases_metric(metrics, [read_count]):
        test_table_s.get_item(Key={'p': p})
    with check_increases_metric(metrics, [read_count]):
        test_table_s.meta.client.batch_get_item(RequestItems={
            test_table_s.name: {'Keys': [{'p': p}], 'ConsistentRead': True}})
    with check_increases_metric(metrics, [read_count]):
        test_table_s.query(KeyConditions={
            'p': {'AttributeValueList': [p], 'ComparisonOperator': 'EQ'}},
            ConsistentRead=True)
    with check_increases_metric(metrics, [write_count]):
        test_table_s.put_item(Item={'p': p})
    with check_increases_metric(metrics, [write_count]):
        test_table_s.delete_item(Key={'p': p})
    with check_increases_metric(metrics, [write_count]):
        test_table_s.update_item(Key={'p': p})
    with check_increases_metric(metrics, [write_count]):
        with test_table_s.batch_writer() as batch:
            batch.put_item(Item={'p': p})

# Test that the per-table metrics scylla_column_family_read_latency_count and
# scylla_column_family_write_latency_count are incremented for Alternator
# operations. These are replica-level metrics (incremented in table::query()
# and table::apply() on the shard that locally executes the operation), as
# opposed to scylla_storage_proxy_coordinator_read_latency_count which is
# incremented at the coordinator level. Because they are per-table (filtered
# by cf=<table_name>), they allow exact-count assertions without interference
# from concurrent operations on other tables.
# Scan is checked separately, in test_cf_read_latency_metrics_scan below.
def test_cf_read_write_latency_metrics(test_table_s, metrics):
    read_count = 'scylla_column_family_read_latency_count'
    write_count = 'scylla_column_family_write_latency_count'
    p = random_string()
    cf = {'cf': test_table_s.name}
    with check_increases_metric_exact(metrics, read_count, [[1, cf]]):
        test_table_s.get_item(Key={'p': p})
    with check_increases_metric_exact(metrics, read_count, [[1, cf]]):
        test_table_s.meta.client.batch_get_item(RequestItems={
            test_table_s.name: {'Keys': [{'p': p}], 'ConsistentRead': True}})
    with check_increases_metric_exact(metrics, read_count, [[1, cf]]):
        test_table_s.query(KeyConditions={
            'p': {'AttributeValueList': [p], 'ComparisonOperator': 'EQ'}},
            ConsistentRead=True)
    with check_increases_metric_exact(metrics, write_count, [[1, cf]]):
        test_table_s.put_item(Item={'p': p})
    with check_increases_metric_exact(metrics, write_count, [[1, cf]]):
        test_table_s.delete_item(Key={'p': p})
    with check_increases_metric_exact(metrics, write_count, [[1, cf]]):
        test_table_s.update_item(Key={'p': p})
    with check_increases_metric_exact(metrics, write_count, [[1, cf]]):
        with test_table_s.batch_writer() as batch:
            batch.put_item(Item={'p': p})

# Unlike the coordinator metric scylla_storage_proxy_coordinator_read_latency_count,
# the per-table scylla_column_family_read_latency_count should also be
# incremented by Scan. A Scan may be split across multiple shards and generate
# multiple reads, so we only check it increases (not by how much), but do
# filter by cf.
# This currently fails for a table using vnodes instead of tablets: its range
# scans are read on the replica without table::query(), which is where this
# metric is incremented (SCYLLADB-5105).
def test_cf_read_latency_metrics_scan(test_table_s, metrics, has_tablets, request):
    if not has_tablets:
        request.node.add_marker(pytest.mark.xfail(reason='SCYLLADB-5105: per-table read metrics do not count range scans with vnodes'))
    read_count = 'scylla_column_family_read_latency_count'
    cf = {'cf': test_table_s.name}
    with check_increases_metric(metrics, [read_count], cf):
        test_table_s.scan(ConsistentRead=True, Limit=1)

# Test that the reads_before_write and write_using_lwt metrics are incremented
# for Alternator conditional-write operations.
#
# reads_before_write is incremented whenever a write operation must first
# perform a read (e.g., conditional writes using ConditionExpression).
#
# write_using_lwt is incremented when a write uses LWT (Lightweight
# Transactions). With the default 'only_rmw_uses_lwt' write isolation policy,
# this happens for conditional writes. With 'always_use_lwt', it also happens
# for unconditional writes.
#
# Global metrics are checked for increase only (not exact count) to avoid
# spurious failures from concurrent Alternator traffic on other tables.
# Per-table metrics allow exact assertions because they are filtered by table.
def test_reads_before_write_and_write_using_lwt_metrics(dynamodb, test_table_s, metrics):
    global_rbw = 'scylla_alternator_reads_before_write'
    global_lwt = 'scylla_alternator_write_using_lwt'
    table_rbw = 'scylla_alternator_table_reads_before_write'
    table_lwt = 'scylla_alternator_table_write_using_lwt'
    p = random_string()
    cf = {'cf': test_table_s.name}
    # Conditional PutItem: must read before write, and uses LWT.
    with check_increases_metric(metrics, [global_rbw, global_lwt]):
        with check_increases_metric_exact(metrics, table_rbw, [[1, cf]]):
            with check_increases_metric_exact(metrics, table_lwt, [[1, cf]]):
                test_table_s.put_item(Item={'p': p},
                    ConditionExpression='attribute_not_exists(p)')
    # Conditional UpdateItem: must read before write, and uses LWT.
    with check_increases_metric(metrics, [global_rbw, global_lwt]):
        with check_increases_metric_exact(metrics, table_rbw, [[1, cf]]):
            with check_increases_metric_exact(metrics, table_lwt, [[1, cf]]):
                test_table_s.update_item(Key={'p': p},
                    ConditionExpression='attribute_exists(p)')
    # Conditional DeleteItem: must read before write, and uses LWT.
    with check_increases_metric(metrics, [global_rbw, global_lwt]):
        with check_increases_metric_exact(metrics, table_rbw, [[1, cf]]):
            with check_increases_metric_exact(metrics, table_lwt, [[1, cf]]):
                test_table_s.delete_item(Key={'p': p},
                    ConditionExpression='attribute_exists(p)')
    # With the 'always_use_lwt' write isolation policy, even unconditional
    # writes use LWT, so write_using_lwt is incremented but reads_before_write
    # is not. Create a temporary table with that policy and verify.
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
            Tags=[{'Key': 'system:write_isolation', 'Value': 'always_use_lwt'}]) as lwt_table:
        lwt_cf = {'cf': lwt_table.name}
        # Unconditional PutItem: no read before write, but still uses LWT.
        with check_increases_metric_exact(metrics, table_rbw, [[0, lwt_cf]]):
            with check_increases_metric_exact(metrics, table_lwt, [[1, lwt_cf]]):
                lwt_table.put_item(Item={'p': p})

# Regression test for #31262: PutItem, UpdateItem and DeleteItem must count an
# LWT shard bounce in both the global and the per-table metric.
def test_write_item_table_shard_bounce_for_lwt(dynamodb, metrics):
    # A shard bounce can only happen when Scylla runs on more than one shard,
    # so on a single-shard Scylla this test has nothing to check.
    shards = {int(shard) for shard in re.findall(r'(?:\{|,)shard="(\d+)"', get_metrics(metrics))}
    if len(shards) < 2:
        skip_env('requires at least two shards')

    global_metric = 'scylla_alternator_shard_bounce_for_lwt'
    table_metric = 'scylla_alternator_table_shard_bounce_for_lwt'
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
            # This tag is essential: without it these writes would not use LWT
            # at all, and would never bounce between shards.
            Tags=[{'Key': 'system:write_isolation', 'Value': 'always_use_lwt'}]) as lwt_table:
        cf = {'cf': lwt_table.name}

        def check_table_bounce(operation_name, operation):
            before_global = get_metric(metrics, global_metric)
            before_table = get_metric(metrics, table_metric, cf)
            # Each operation uses a different partition key, so it lands on a
            # random shard. With at least two shards, the chance that none of
            # 200 different keys needs a bounce is infinitesimal.
            for i in range(200):
                operation(i)
                if get_metric(metrics, table_metric, cf) > before_table:
                    break
            assert get_metric(metrics, global_metric) > before_global, (
                f'{operation_name} did not exercise an LWT shard bounce')
            assert get_metric(metrics, table_metric, cf) > before_table, (
                f'{table_metric} did not increase for {operation_name}')

        check_table_bounce('PutItem',
            lambda i: lwt_table.put_item(Item={'p': f'put-{i}'}))
        check_table_bounce('UpdateItem',
            lambda i: lwt_table.update_item(Key={'p': f'update-{i}'},
                UpdateExpression='SET a = :a',
                ExpressionAttributeValues={':a': i}))
        check_table_bounce('DeleteItem',
            lambda i: lwt_table.delete_item(Key={'p': f'delete-{i}'}))

# Test that scylla_alternator_conditional_check_failed  is incremented when a
# conditional write (PutItem, UpdateItem, DeleteItem) fails due to an
# unsatisfied ConditionExpression. Both the global metric and the per-table
# metric must increase.
def test_conditional_check_failed(test_table_s, metrics):
    p = random_string()
    test_table_s.put_item(Item={'p': p, 'x': 1})
    with check_increases_metric(metrics, ['scylla_alternator_conditional_check_failed']):
        # PutItem with a condition that will fail because 'x' equals 1, not 2
        try:
            test_table_s.put_item(Item={'p': p, 'x': 3},
                ConditionExpression='x = :val',
                ExpressionAttributeValues={':val': 2})
        except ClientError as e:
            assert e.response['Error']['Code'] == 'ConditionalCheckFailedException'
    with check_increases_metric(metrics, ['scylla_alternator_conditional_check_failed']):
        # UpdateItem with a condition that will fail
        try:
            test_table_s.update_item(Key={'p': p},
                UpdateExpression='SET x = :val',
                ConditionExpression='x = :cond',
                ExpressionAttributeValues={':val': 5, ':cond': 99})
        except ClientError as e:
            assert e.response['Error']['Code'] == 'ConditionalCheckFailedException'
    with check_increases_metric(metrics, ['scylla_alternator_conditional_check_failed']):
        # DeleteItem with a condition that will fail
        try:
            test_table_s.delete_item(Key={'p': p},
                ConditionExpression='x = :val',
                ExpressionAttributeValues={':val': 99})
        except ClientError as e:
            assert e.response['Error']['Code'] == 'ConditionalCheckFailedException'

def test_conditional_check_failed_per_table(test_table_s, metrics):
    p = random_string()
    test_table_s.put_item(Item={'p': p, 'x': 1})
    with check_increases_metric(metrics, ['scylla_alternator_table_conditional_check_failed'],
                                requested_labels={'cf': test_table_s.name}):
        try:
            test_table_s.put_item(Item={'p': p, 'x': 3},
                ConditionExpression='x = :val',
                ExpressionAttributeValues={':val': 2})
        except ClientError as e:
            assert e.response['Error']['Code'] == 'ConditionalCheckFailedException'

# Test that scylla_alternator_returned_items is incremented by the number of
# items returned by Query and Scan operations. This counts items *after*
# filter evaluation (i.e., items the caller receives), not the number of
# items scanned. Both global and per-table variants must increase.
def test_returned_item_count(test_table_ss, metrics):
    p = random_string()
    test_table_ss.put_item(Item={'p': p, 'c': 'a', 'x': 1})
    test_table_ss.put_item(Item={'p': p, 'c': 'b', 'x': 2})
    # Query returns 2 items. Check the global metric increases by at least 2
    # (it may increase by more if running in parallel with other tests on a
    # shared server).
    before = get_metric(metrics, 'scylla_alternator_returned_items')
    result = test_table_ss.query(KeyConditionExpression='p = :p',
        ExpressionAttributeValues={':p': p}, ConsistentRead=True)
    assert len(result['Items']) == 2
    after = get_metric(metrics, 'scylla_alternator_returned_items')
    assert after >= before + 2
    # Also try Scan. The test table may have many items, but it must have
    # at least the 2 we just added, so scanning with Limit=2 must return
    # two items.
    before = after
    result = test_table_ss.scan(Limit=2, ConsistentRead=True)
    assert len(result['Items']) == 2
    after = get_metric(metrics, 'scylla_alternator_returned_items')
    assert after >= before + 2
    # Also check the returned_items_histogram. A query returning 2 items should
    # fall in the le=2 bucket but not the le=1 bucket.
    with check_increases_metric_exact(metrics, 'scylla_alternator_returned_items_histogram_bucket', [[0, {'le': '1.000000'}], [1, {'le': '2.000000'}]]):
        result = test_table_ss.query(KeyConditionExpression='p = :p',
            ExpressionAttributeValues={':p': p}, ConsistentRead=True)
        assert len(result['Items']) == 2

def test_returned_item_count_per_table(test_table_ss, metrics):
    p = random_string()
    test_table_ss.put_item(Item={'p': p, 'c': 'a', 'x': 1})
    test_table_ss.put_item(Item={'p': p, 'c': 'b', 'x': 2})
    test_table_ss.put_item(Item={'p': p, 'c': 'c', 'x': 3})
    # While testing the per-table metric, because we are working on a
    # temporary table not shared by unrelated workloads we can expect the
    # metric to increase by exactly the number of items returned.
    # Let's try a Query with a filter, which returns 2 items out of the 3
    # scanned, and verify the metric increases by 2, not 3:
    before = get_metric(metrics, 'scylla_alternator_table_returned_items', {'cf': test_table_ss.name})
    result = test_table_ss.query(KeyConditionExpression='p = :p',
        FilterExpression='x > :one',
        ExpressionAttributeValues={':p': p, ':one': 1})
    assert len(result['Items']) == 2
    after = get_metric(metrics, 'scylla_alternator_table_returned_items', {'cf': test_table_ss.name})
    assert after == before + 2
    # Also check the per-table returned_items_histogram. The same query
    # returning 2 items should fall in the le=2 bucket but not the le=1 bucket.
    with check_increases_metric_exact(metrics, 'scylla_alternator_table_returned_items_histogram_bucket', [[0, {'le': '1.000000', 'cf': test_table_ss.name}], [1, {'le': '2.000000', 'cf': test_table_ss.name}]]):
        result = test_table_ss.query(KeyConditionExpression='p = :p',
            FilterExpression='x > :one',
            ExpressionAttributeValues={':p': p, ':one': 1})
        assert len(result['Items']) == 2
    # GetItem and BatchGetItem should not increment returned_items. We check
    # this using the per-table metric (not global) to allow exact equality.
    before = get_metric(metrics, 'scylla_alternator_table_returned_items', {'cf': test_table_ss.name})
    result = test_table_ss.get_item(Key={'p': p, 'c': 'a'})
    assert 'Item' in result
    result = test_table_ss.meta.client.batch_get_item(RequestItems={
        test_table_ss.name: {'Keys': [{'p': p, 'c': 'a'}, {'p': p, 'c': 'b'}], 'ConsistentRead': True}})
    assert len(result['Responses'][test_table_ss.name]) == 2
    assert get_metric(metrics, 'scylla_alternator_table_returned_items', {'cf': test_table_ss.name}) == before

# Test that scylla_alternator_returned_items is NOT incremented by a Query
# or Scan with Select=COUNT, because those operations return a count rather
# than actual items.
# We test this with the per-table metric scylla_alternator_table_returned_items
# to potentially allow running this test on a server shared by other workloads.
def test_returned_item_count_not_incremented_for_select_count(test_table_ss, metrics):
    p = random_string()
    test_table_ss.put_item(Item={'p': p, 'c': 'a'})
    test_table_ss.put_item(Item={'p': p, 'c': 'b'})
    before = get_metric(metrics, 'scylla_alternator_table_returned_items', {'cf': test_table_ss.name})
    result = test_table_ss.query(KeyConditionExpression='p = :p',
        ExpressionAttributeValues={':p': p}, Select='COUNT', ConsistentRead=True)
    assert result['Count'] == 2
    assert 'Items' not in result
    assert get_metric(metrics, 'scylla_alternator_table_returned_items', {'cf': test_table_ss.name}) == before

# Test the filtered_rows_{read,matched,dropped}_total metrics: a Query or Scan
# with a filter counts every row it read, the rows which passed the filter, and
# the rows which did not. A request without a filter counts nothing.
# Reproduces SCYLLADB-5325, where the read rows were not counted, so the
# number of dropped rows was negative.
# The per-table metrics are checked exactly, because nothing else uses this
# test's table. The global ones can also be increased by unrelated requests,
# so for them we can only check a minimal increase.
@pytest.mark.parametrize("op", ["query", "scan"])
def test_filtered_rows(dynamodb, metrics, op):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}, {'AttributeName': 'c', 'KeyType': 'RANGE'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}, {'AttributeName': 'c', 'AttributeType': 'N'}]) as table:
        p = random_string()
        with table.batch_writer() as batch:
            for i in range(5):
                batch.put_item(Item={'p': p, 'c': i, 'x': i})
        names = ['read', 'matched', 'dropped']
        def get_filtered_rows():
            the_metrics = get_metrics(metrics)
            return ([get_metric(metrics, f'scylla_alternator_filtered_rows_{n}_total', None, the_metrics) for n in names],
                    [get_metric(metrics, f'scylla_alternator_table_filtered_rows_{n}_total', {'cf': table.name}, the_metrics) for n in names])
        def request(**kwargs):
            values = kwargs.pop('ExpressionAttributeValues', {})
            if op == 'query':
                kwargs['KeyConditionExpression'] = 'p = :p'
                values = {**values, ':p': p}
            if values:
                kwargs['ExpressionAttributeValues'] = values
            # A page may end early, so read all of them
            count = scanned = 0
            while True:
                response = getattr(table, op)(ConsistentRead=True, **kwargs)
                count += response['Count']
                scanned += response['ScannedCount']
                if 'LastEvaluatedKey' not in response:
                    return count, scanned
                kwargs['ExclusiveStartKey'] = response['LastEvaluatedKey']
        # Of the 5 rows read, 2 match the filter and 3 are dropped. Counting
        # them does not depend on returning the items or on paging.
        for args in [{}, {'Select': 'COUNT'}, {'Limit': 2}]:
            global_before, table_before = get_filtered_rows()
            assert request(FilterExpression='x < :two', ExpressionAttributeValues={':two': 2}, **args) == (2, 5)
            global_after, table_after = get_filtered_rows()
            global_increase = dict(zip(names, [a - b for a, b in zip(global_after, global_before)]))
            table_increase = dict(zip(names, [a - b for a, b in zip(table_after, table_before)]))
            assert global_increase['read'] >= 5 and global_increase['matched'] >= 2 and global_increase['dropped'] >= 3, global_increase
            assert table_increase == {'read': 5, 'matched': 2, 'dropped': 3}
        # Without a filter, nothing is counted
        _, table_before = get_filtered_rows()
        assert request() == (5, 5)
        _, table_after = get_filtered_rows()
        assert table_after == table_before

# Test that HTTP 400 errors increment scylla_alternator_user_errors, but
# that ConditionalCheckFailedException (which DynamoDB excludes from its
# UserErrors metric) does not.
def test_user_errors(test_table_s, metrics):
    # A ValidationException (HTTP 400) should increment user_errors
    with check_increases_metric(metrics, ['scylla_alternator_user_errors']):
        try:
            test_table_s.get_item(Key={'wrong_key': 'x'})
        except ClientError as e:
            assert e.response['Error']['Code'] == 'ValidationException'
    # A ConditionalCheckFailedException (HTTP 400) should NOT increment user_errors
    p = random_string()
    test_table_s.put_item(Item={'p': p, 'x': 1})
    before = get_metric(metrics, 'scylla_alternator_user_errors')
    try:
        test_table_s.put_item(Item={'p': p},
            ConditionExpression='x = :val',
            ExpressionAttributeValues={':val': 2})
    except ClientError as e:
        assert e.response['Error']['Code'] == 'ConditionalCheckFailedException'
    assert get_metric(metrics, 'scylla_alternator_user_errors') == before

# Test that HTTP 500 errors increment scylla_alternator_system_errors.
# An unsupported Content-Encoding header triggers a 500 response.
def test_system_errors(dynamodb, test_table_s, metrics):
    with check_increases_metric(metrics, ['scylla_alternator_system_errors']):
        p = random_string()
        payload = '{}'
        req = get_signed_request(dynamodb, 'DescribeEndpoints', payload)
        headers = dict(req.headers)
        headers.update({'Content-Encoding': 'garbage'})
        r = requests.post(req.url, headers=headers, data=req.body, verify=False, cert=req.cert)
        assert r.status_code == 500

# Test that reads_before_write is incremented exactly once per RMW operation.
# We especially check this for "unsafe_rmw" write isolation mode, because we
# used to have a bug that double-counted reads_before_write in that mode.
# We use the per-table metric in the test so the test is isolated from any
# potential parallel workloads on other tables.
@pytest.mark.parametrize("write_isolation", ['unsafe_rmw', 'always'])
def test_metric_reads_before_write(dynamodb, metrics, write_isolation):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
            Tags=[{'Key': 'system:write_isolation', 'Value': write_isolation}]) as table:
        p = random_string()
        table.put_item(Item={'p': p})
        with check_increases_metric_exact(metrics, 'scylla_alternator_table_reads_before_write',
                [[1, {'cf': table.name}]]):
            table.update_item(Key={'p': p},
                UpdateExpression='SET a = :val',
                ConditionExpression='attribute_exists(p)',
                ExpressionAttributeValues={':val': 'newval'})

# Test that when the user is *unauthorized* to perform an operation, both
# global and per-table operation-count metrics (scylla_alternator_operation
# and scylla_alternator_table_operation) are still incremented for that
# operation. We test this for every operation that can fail on
# authorization.
#
# Note that this test is about authorization failures, NOT authentication
# failures. If authentication failed, the request is not parsed at all,
# so neither of the operation counters would be incremented.
#
# Two of the operations below (CreateTable, DeleteTable) don't have a
# per-table metric to check at all: it's not a bug, it's a deliberate
# choice (see the "Metrics that do not make sense to report per table"
# comment in alternator/stats.cc). All the other operations below *do*
# have a per-table metric.
#
# Reproduces issue #31261 where some operations were incrementing the global
# metric but not the per-table metric on authorization failure, and issue
# #30754 where some operations never incremented the per-table metric at
# all (not even on success).
def test_unauthorized_operation_counted(dynamodb, cql, dynamodbstreams, metrics):
    # Since "GetRecords" is one of the operations we want to test, we need
    # a table with a stream enabled to be able to get a shard iterator
    # to pass to GetRecords.
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
            StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'}) as table:
        # table_arn is for TagResource/UntagResource.
        # stream_arn/shard_iterator are for GetRecords.
        table_arn = dynamodb.meta.client.describe_table(TableName=table.name)['Table']['TableArn']
        stream_arn, _ = wait_for_active_stream(dynamodbstreams, table)
        shard_id = dynamodbstreams.describe_stream(StreamArn=stream_arn)['StreamDescription']['Shards'][0]['ShardId']
        shard_iterator = dynamodbstreams.get_shard_iterator(
            StreamArn=stream_arn, ShardId=shard_id, ShardIteratorType='TRIM_HORIZON')['ShardIterator']

        # Each entry is (operation name, whether this operation has a
        # per-table metric to check (all but CreateTable and DeleteTable do),
        # and a function performing the operation given the unauthorized
        # role's table resource and streams client).
        ops = [
            ('GetItem', True, lambda tab, streams: tab.get_item(Key={'p': random_string()}, ConsistentRead=True)),
            ('PutItem', True, lambda tab, streams: tab.put_item(Item={'p': random_string()})),
            ('UpdateItem', True, lambda tab, streams: tab.update_item(Key={'p': random_string()})),
            ('DeleteItem', True, lambda tab, streams: tab.delete_item(Key={'p': random_string()})),
            ('Query', True, lambda tab, streams: tab.query(KeyConditionExpression='p = :p',
                ExpressionAttributeValues={':p': random_string()}, ConsistentRead=True)),
            ('Scan', True, lambda tab, streams: tab.scan(ConsistentRead=True, Limit=1)),
            ('BatchWriteItem', True, lambda tab, streams: tab.meta.client.batch_write_item(RequestItems={
                tab.name: [{'PutRequest': {'Item': {'p': random_string()}}}]})),
            ('BatchGetItem', True, lambda tab, streams: tab.meta.client.batch_get_item(RequestItems={
                tab.name: {'Keys': [{'p': random_string()}], 'ConsistentRead': True}})),
            ('TagResource', True, lambda tab, streams: tab.meta.client.tag_resource(
                ResourceArn=table_arn, Tags=[{'Key': random_string(), 'Value': 'dog'}])),
            ('UntagResource', True, lambda tab, streams: tab.meta.client.untag_resource(
                ResourceArn=table_arn, TagKeys=[random_string()])),
            ('UpdateTable', True, lambda tab, streams: tab.meta.client.update_table(
                TableName=tab.name, BillingMode='PAY_PER_REQUEST')),
            ('UpdateTimeToLive', True, lambda tab, streams: tab.meta.client.update_time_to_live(
                TableName=tab.name, TimeToLiveSpecification={'AttributeName': 'expiration', 'Enabled': True})),
            ('GetRecords', True, lambda tab, streams: streams.get_records(ShardIterator=shard_iterator)),
            ('CreateTable', False, lambda tab, streams: tab.meta.client.create_table(TableName=unique_table_name(),
                KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
                AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}],
                BillingMode='PAY_PER_REQUEST')),
            ('DeleteTable', False, lambda tab, streams: tab.meta.client.delete_table(TableName=tab.name)),
        ]
        with scylla_config_auth_temporary(dynamodb, True, False):
            with new_role(cql) as (role, key):
                with new_dynamodb(dynamodb, role, key) as d:
                    with new_dynamodb_streams(dynamodb, role, key) as streams:
                        tab = d.Table(table.name)
                        # "tab" and "streams" both use a new role "role"
                        # that has no permission to access the table, so all
                        # operations that need authorization should fail with
                        # AccessDeniedException.
                        for op, per_table, do in ops:
                            def run():
                                try:
                                    do(tab, streams)
                                    pytest.fail(f"{op} unexpectedly succeeded for an unauthorized role")
                                except ClientError as e:
                                    assert e.response['Error']['Code'] == 'AccessDeniedException'
                            with check_increases_operation(metrics, [op]):
                                if per_table:
                                    with check_table_increases_operation(metrics, [op], table.name):
                                        run()
                                else:
                                    run()

# TODO: there are additional metrics which we don't yet test here. At the
# time of this writing they are:
# requests_blocked_memory, requests_shed
