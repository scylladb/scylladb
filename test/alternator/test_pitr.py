# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for point-in-time recovery (PITR) of a table, which the DynamoDB API also
# calls continuous backups.

import json
import os
import re
import time
import uuid
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import boto3
import botocore
import pytest
import requests
from botocore.exceptions import ClientError
from cassandra.protocol import InvalidRequest
from packaging.version import Version

from test.pylib.skip_types import skip_env
from .test_vector import vector_store_configured, wait_for_vector_index_active
from .util import (full_query, full_scan, get_table_arn, is_aws, list_tables,
                   multiset, new_test_table, scylla_inject_error, unique_table_name)

#############################################################################
# Tests for UpdateContinuousBackups, which enables or disables point-in-time
# recovery (PITR) of a table.
#
# Scylla needs to know where to keep continuous backups before PITR can be
# enabled: the cluster config options object_storage_endpoints and
# continuous_backup_location, set through CQL. On AWS, nothing needs to be set.
#############################################################################

PITR_ENDPOINT = 'pitr_test_endpoint'
# These tests don't check what is uploaded, so they need no server, and use a
# gs endpoint because it needs no credentials either. Connecting to this address
# always fails, because no program can listen on port 0.
PITR_ENDPOINTS = f'[{{"name":"{PITR_ENDPOINT}","type":"gs","uri":"http://127.0.0.1:0","credentials_file":"none"}}]'
PITR_LOCATION = f'{{"endpoint":"{PITR_ENDPOINT}","bucket":"pitr-test-bucket"}}'

# Sets a cluster-scope option through CQL for the duration of the block, and
# then restores its previous value: these options are global state of the
# shared test server. The value None unsets the option.
@contextmanager
def cluster_option(cql, name, value):
    row = cql.execute("SELECT configs FROM system_schema.scylla_clusters WHERE cluster_name = 'cluster'").one()
    previous = row.configs.get(name) if row and row.configs else None
    try:
        cql.execute(f'ALTER CLUSTER WITH {name} = %s', [value])
        yield
    finally:
        cql.execute(f'ALTER CLUSTER WITH {name} = %s', [previous])

# A usable location for continuous backups, on Scylla. The "cql" fixture is
# only requested on Scylla, because it skips the test on AWS.
@pytest.fixture(scope='function')
def pitr_location(dynamodb, request):
    if is_aws(dynamodb):
        yield
        return
    if 'S3_SERVER_ADDRESS_FOR_TEST' in os.environ:
        # This isn't needed, but without it Scylla tries for a few seconds to
        # upload to an address that doesn't work, and the next test waits.
        request.getfixturevalue('pitr_s3_location')
        yield
        return
    cql = request.getfixturevalue('cql')
    # The previous location can name an endpoint that PITR_ENDPOINTS doesn't
    # have, so it must be unset before the endpoints are replaced.
    with cluster_option(cql, 'continuous_backup_location', None), \
         cluster_option(cql, 'object_storage_endpoints', PITR_ENDPOINTS), \
         cluster_option(cql, 'continuous_backup_location', PITR_LOCATION):
        yield

# A location for continuous backups in a real (local) S3 server, for tests that
# check what is uploaded. Returns a function that lists the objects there, as
# boto3 objects.
# test.py always runs this server, and test/alternator/run does it with the
# "--mock-s3" option.
@pytest.fixture(scope='function')
def pitr_s3_location(scylla_only, cql):
    if 'S3_SERVER_ADDRESS_FOR_TEST' not in os.environ:
        skip_env('needs an S3 server: run with --mock-s3')
    url = f'http://{os.environ["S3_SERVER_ADDRESS_FOR_TEST"]}:{os.environ["S3_SERVER_PORT_FOR_TEST"]}'
    bucket = boto3.resource('s3', endpoint_url=url, region_name='local').Bucket(os.environ['S3_BUCKET_FOR_TEST'])
    prefix = f'pitr-{uuid.uuid4()}'
    location = json.dumps({'endpoint': url, 'bucket': bucket.name, 'prefix': prefix})
    with cluster_option(cql, 'continuous_backup_location', location):
        yield lambda: list(bucket.objects.filter(Prefix=prefix + '/'))
    bucket.objects.filter(Prefix=prefix + '/').delete()

# The tests that change a table's PITR settings create their own table with
# this schema, because the shared test tables are expected to have PITR
# disabled. Tests where enabling PITR fails can use a shared table.
# Only a table that uses tablets can have PITR, so the tag asks for them even
# if the tests are run with the "--vnodes" option.
HASH_ONLY_SCHEMA = {
    'KeySchema': [{'AttributeName': 'p', 'KeyType': 'HASH'}],
    'AttributeDefinitions': [{'AttributeName': 'p', 'AttributeType': 'S'}],
    'Tags': [{'Key': 'system:initial_tablets', 'Value': '0'}],
}

# Calls UpdateContinuousBackups, retrying if the table is too new for it.
def update_pitr(table, **spec):
    deadline = time.time() + 120
    while True:
        try:
            return table.meta.client.update_continuous_backups(TableName=table.name, PointInTimeRecoverySpecification=spec)
        except ClientError as e:
            # On DynamoDB, for a while right after a table is created, this
            # operation fails with ContinuousBackupsUnavailableException and
            # the message "Backups are being enabled for the table: ...
            # Please retry later". Any other error, including the same
            # exception with a different message, is a real failure.
            if 'Backups are being enabled' not in e.response['Error']['Message'] or time.time() > deadline:
                raise
            time.sleep(2)

def describe_pitr(table):
    response = table.meta.client.describe_continuous_backups(TableName=table.name)
    return response['ContinuousBackupsDescription']['PointInTimeRecoveryDescription']

# Test enabling and then disabling PITR. Enabling without RecoveryPeriodInDays
# gives the default recovery period, 35 days. Both UpdateContinuousBackups and
# DescribeContinuousBackups return the new state.
def test_update_continuous_backups_enable_disable(dynamodb, pitr_location):
    with new_test_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        response = update_pitr(table, PointInTimeRecoveryEnabled=True)
        desc = response['ContinuousBackupsDescription']
        assert desc['ContinuousBackupsStatus'] == 'ENABLED'
        assert desc['PointInTimeRecoveryDescription']['PointInTimeRecoveryStatus'] == 'ENABLED'
        assert desc['PointInTimeRecoveryDescription']['RecoveryPeriodInDays'] == 35
        pitr = describe_pitr(table)
        assert pitr['PointInTimeRecoveryStatus'] == 'ENABLED'
        assert pitr['RecoveryPeriodInDays'] == 35

        response = update_pitr(table, PointInTimeRecoveryEnabled=False)
        assert response['ContinuousBackupsDescription']['PointInTimeRecoveryDescription']['PointInTimeRecoveryStatus'] == 'DISABLED'
        assert describe_pitr(table)['PointInTimeRecoveryStatus'] == 'DISABLED'

# Test that RecoveryPeriodInDays sets the recovery period, and what enabling
# again without it does.
def test_update_continuous_backups_recovery_period(dynamodb, pitr_location):
    with new_test_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        response = update_pitr(table, PointInTimeRecoveryEnabled=True, RecoveryPeriodInDays=7)
        assert response['ContinuousBackupsDescription']['PointInTimeRecoveryDescription']['RecoveryPeriodInDays'] == 7
        assert describe_pitr(table)['RecoveryPeriodInDays'] == 7
        # Enabling an enabled table without RecoveryPeriodInDays keeps its period.
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        assert describe_pitr(table)['RecoveryPeriodInDays'] == 7
        # Enabling a disabled table without RecoveryPeriodInDays returns to the
        # default period.
        update_pitr(table, PointInTimeRecoveryEnabled=False)
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        assert describe_pitr(table)['RecoveryPeriodInDays'] == 35

# Test that RecoveryPeriodInDays may have a fraction, which is dropped.
def test_update_continuous_backups_fractional_recovery_period(dynamodb, pitr_location):
    with new_test_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        update_pitr(table, PointInTimeRecoveryEnabled=True, RecoveryPeriodInDays=7.5)
        assert describe_pitr(table)['RecoveryPeriodInDays'] == 7

# Test that RecoveryPeriodInDays must be an integer from 1 to 35.
def test_update_continuous_backups_bad_recovery_period(pitr_location, test_table_s):
    for bad in [0, 36, -1]:
        with pytest.raises(ClientError, match='ValidationException'):
            update_pitr(test_table_s, PointInTimeRecoveryEnabled=True, RecoveryPeriodInDays=bad)
    assert describe_pitr(test_table_s)['PointInTimeRecoveryStatus'] == 'DISABLED'

# Test that a missing or malformed PointInTimeRecoverySpecification is a
# ValidationException. The test client doesn't let boto3 validate requests,
# so these reach the server.
def test_update_continuous_backups_bad_specification(pitr_location, test_table_s):
    client = test_table_s.meta.client
    with pytest.raises(ClientError, match='ValidationException'):
        client.update_continuous_backups(TableName=test_table_s.name)
    with pytest.raises(ClientError, match='ValidationException'):
        client.update_continuous_backups(TableName=test_table_s.name, PointInTimeRecoverySpecification={'RecoveryPeriodInDays': 7})
    # A member of the wrong type is a SerializationException.
    for bad in [{'PointInTimeRecoveryEnabled': 'dog'},
                {'PointInTimeRecoveryEnabled': True, 'RecoveryPeriodInDays': 'dog'}]:
        with pytest.raises(ClientError, match='SerializationException'):
            client.update_continuous_backups(TableName=test_table_s.name, PointInTimeRecoverySpecification=bad)
    assert describe_pitr(test_table_s)['PointInTimeRecoveryStatus'] == 'DISABLED'

# Test that DescribeContinuousBackups of a table with PITR enabled reports
# the range of times it can be restored to. On Scylla, this is only after the
# first snapshot of the table was uploaded, so this test needs an S3 server.
def test_describe_continuous_backups_restorable_times(dynamodb, request):
    if not is_aws(dynamodb):
        request.getfixturevalue('pitr_s3_location')
    with new_test_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        wait_until_restorable(table)
        pitr = describe_pitr(table)
        assert 'EarliestRestorableDateTime' in pitr
        assert 'LatestRestorableDateTime' in pitr
        assert pitr['EarliestRestorableDateTime'] <= pitr['LatestRestorableDateTime']

# Test UpdateContinuousBackups on a table that doesn't exist: like
# DescribeContinuousBackups, it reports TableNotFoundException.
def test_update_continuous_backups_nonexistent(test_table):
    with pytest.raises(ClientError, match='TableNotFoundException'):
        test_table.meta.client.update_continuous_backups(TableName=test_table.name+'nonexistent',
            PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True})

# Test that UpdateContinuousBackups can't enable PITR while Scylla has no
# continuous_backup_location: it reports ContinuousBackupsUnavailableException,
# like DynamoDB does while backups of a new table aren't available yet.
def test_update_continuous_backups_without_location(test_table_s, cql, has_tablets):
    # Without tablets, enabling PITR fails for that reason instead.
    if not has_tablets:
        skip_env('point-in-time recovery needs tablets')
    with cluster_option(cql, 'continuous_backup_location', None):
        with pytest.raises(ClientError, match='ContinuousBackupsUnavailableException.*continuous_backup_location'):
            test_table_s.meta.client.update_continuous_backups(TableName=test_table_s.name,
                PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True})
        assert describe_pitr(test_table_s)['PointInTimeRecoveryStatus'] == 'DISABLED'

# Test that a new Alternator table has PITR disabled even if CQL enabled it
# for the whole cluster: CreateTable sets the table's own option to false.
def test_create_table_disables_continuous_backups(dynamodb, cql, pitr_location):
    with cluster_option(cql, 'continuous_backup_enabled', True):
        with new_test_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
            assert describe_pitr(table)['PointInTimeRecoveryStatus'] == 'DISABLED'
            # Once the table's own option is removed, the table inherits the
            # cluster's.
            cql.execute(f'ALTER TABLE "alternator_{table.name}"."{table.name}" WITH continuous_backup_enabled = null')
            assert describe_pitr(table)['PointInTimeRecoveryStatus'] == 'ENABLED'

# Test that DescribeContinuousBackups reports the retention set in CQL, the
# narrowest scope winning, rounded down to whole days.
def test_describe_continuous_backups_retention_from_cql(dynamodb, cql, pitr_location):
    with new_test_table(dynamodb, **HASH_ONLY_SCHEMA) as table, \
         cluster_option(cql, 'continuous_backup_retention_seconds', 10*86400):
        cql_ks = f'"alternator_{table.name}"'
        cql_table = f'{cql_ks}."{table.name}"'
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        assert describe_pitr(table)['RecoveryPeriodInDays'] == 10
        cql.execute(f'ALTER KEYSPACE {cql_ks} WITH continuous_backup_retention_seconds = {3*86400}')
        assert describe_pitr(table)['RecoveryPeriodInDays'] == 3
        cql.execute(f'ALTER TABLE {cql_table} WITH continuous_backup_retention_seconds = {36*3600}')
        assert describe_pitr(table)['RecoveryPeriodInDays'] == 1
        cql.execute(f'ALTER TABLE {cql_table} WITH continuous_backup_retention_seconds = 3600')
        assert describe_pitr(table)['RecoveryPeriodInDays'] == 1

# Test that PITR can't be enabled for a table that doesn't use tablets.
def test_update_continuous_backups_vnodes_table(dynamodb, pitr_location, scylla_only):
    vnodes = {'Tags': [{'Key': 'system:initial_tablets', 'Value': 'none'}]}
    with new_test_table(dynamodb, **(HASH_ONLY_SCHEMA | vnodes)) as table:
        with pytest.raises(ClientError, match='ValidationException.*tablets'):
            table.meta.client.update_continuous_backups(TableName=table.name,
                PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True})

# Test that what is written to a table is uploaded to continuous_backup_location
# only while the table has PITR: nothing is uploaded before PITR is enabled, or
# for writes after it is disabled.
def test_continuous_backups_upload_only_while_enabled(dynamodb, rest_api, pitr_s3_location):
    def uploaded():
        requests.post(f'{rest_api}/storage_service/continuous_backup/sync').raise_for_status()
        return {o.key for o in pitr_s3_location() if '/commitlog/' in o.key}
    with new_test_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        table.put_item(Item={'p': 'before'})
        assert uploaded() == set()
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        table.put_item(Item={'p': 'x'})
        while_enabled = uploaded()
        assert while_enabled
        update_pitr(table, PointInTimeRecoveryEnabled=False)
        table.put_item(Item={'p': 'after'})
        assert uploaded() == while_enabled

#############################################################################
# Tests for RestoreTableToPointInTime, which restores a table that has PITR
# into a new table.
#
# On Scylla, the tests that restore data need an S3 server for the backup.
# test.py always runs one, and test/alternator/run does it with the "--mock-s3"
# option; without it these tests are skipped.
#
# On AWS, each restore takes many minutes, and a table can only be restored to
# a time that is at least 5 minutes ago. So the tests that restore a table run
# there only with the "--runveryslow" option.
#############################################################################

# A place for backups that can be restored.
@pytest.fixture(scope='function')
def restorable_location(dynamodb, request):
    if is_aws(dynamodb):
        if not request.config.getoption('--runveryslow'):
            pytest.skip('restoring a table on AWS is very slow, use --runveryslow')
    else:
        request.getfixturevalue('pitr_s3_location')

def key_schema(hash_key, range_key=None):
    ret = [{'AttributeName': hash_key, 'KeyType': 'HASH'}]
    return ret + [{'AttributeName': range_key, 'KeyType': 'RANGE'}] if range_key else ret

def index(name, *keys):
    return {'IndexName': name, 'KeySchema': key_schema(*keys), 'Projection': {'ProjectionType': 'ALL'}}

# A table with a sort key and with indexes of both kinds. The tag is explained
# above HASH_ONLY_SCHEMA.
INDEXED_SCHEMA = {
    'KeySchema': key_schema('p', 'c'),
    'AttributeDefinitions': [{'AttributeName': name, 'AttributeType': 'S'} for name in ['p', 'c', 'x', 'y']],
    'GlobalSecondaryIndexes': [index('gsi_x', 'x'), index('gsi_yx', 'y', 'x')],
    'LocalSecondaryIndexes': [index('lsi_y', 'p', 'y')],
    'Tags': [{'Key': 'system:initial_tablets', 'Value': '0'}],
}

# A table with PITR that can be restored to the present and to any later time.
@contextmanager
def new_pitr_table(dynamodb, **schema):
    with new_test_table(dynamodb, **schema) as table:
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        wait_until_restorable(table)
        yield table

# Returns the present, as a time that is surely after all the previous writes
# and before all the next ones.
def time_between_writes(dynamodb):
    margin = 2 if is_aws(dynamodb) else 0.001
    time.sleep(margin)
    ret = datetime.now(timezone.utc)
    time.sleep(margin)
    return ret

# Waits until the table can be restored to the time t, or to any time if it
# isn't given. On AWS, the present can be restored only 5 minutes later. On
# Scylla, a table can be restored only after its first snapshot was uploaded, a
# moment after PITR is enabled.
def wait_until_restorable(table, t=None):
    aws = is_aws(table)
    deadline = time.monotonic() + (600 if aws else 60)
    while (latest := describe_pitr(table).get('LatestRestorableDateTime')) is None or (t and latest < t):
        assert time.monotonic() < deadline
        time.sleep(10 if aws else 0.05)

# Starts to restore the source, with these parameters of the request. Returns the
# description of the new table.
def restore(source, target_name, **kwargs):
    client = source.meta.client
    request = {'SourceTableName': source.name, 'TargetTableName': target_name} | kwargs
    return with_exact_times(client, 'RestoreTableToPointInTime', request)['TableDescription']

# Our tests need times with a fraction of a second, because they write many times
# in one second. Both DynamoDB and Alternator accept this, but botocore before
# version 1.43.93 silently drops the fraction, and so, for example, asks to
# restore to the beginning of the second, before the writes of the test (see
# https://github.com/boto/botocore/issues/3255). To support these versions, this
# function replaces the times in the request that botocore built, before botocore
# signs and sends it, by the exact times. When we no longer need to support these
# versions, this function can be deleted and its callers can use the client.
def with_exact_times(client, operation, request):
    def set_exact_times(params, **_):
        body = json.loads(params['body'])
        body |= {name: value.timestamp() for name, value in request.items() if isinstance(value, datetime)}
        params['body'] = json.dumps(body).encode()
    event = f'before-call.dynamodb.{operation}'
    method = getattr(client, botocore.xform_name(operation))
    if Version(botocore.__version__) >= Version('1.43.93'):
        return method(**request)
    client.meta.events.register(event, set_exact_times)
    try:
        return method(**request)
    finally:
        client.meta.events.unregister(event, set_exact_times)

def describe(table):
    return table.meta.client.describe_table(TableName=table.name)['Table']

def wait_for_restore(table):
    aws = is_aws(table)
    deadline = time.monotonic() + (3600 if aws else 60)
    while (description := describe(table))['TableStatus'] != 'ACTIVE':
        assert time.monotonic() < deadline
        time.sleep(5 if aws else 0.02)
    return description

# A table that doesn't exist yet, whose name ends with the given suffix. If it
# exists at the end, it is deleted.
@contextmanager
def new_table_name(dynamodb, suffix=''):
    table = dynamodb.Table(unique_table_name() + suffix)
    try:
        yield table
    finally:
        try:
            if is_aws(dynamodb):
                # DynamoDB can't delete a table while it is being restored.
                wait_for_restore(table)
            table.meta.client.delete_table(TableName=table.name)
        except ClientError as e:
            if e.response['Error']['Code'] != 'ResourceNotFoundException':
                raise

# Restores the source into a new table, and waits until this is done.
@contextmanager
def restored_table(dynamodb, source, **kwargs):
    with new_table_name(dynamodb) as table:
        restore(source, table.name, **kwargs)
        wait_for_restore(table)
        yield table

# Keeps the tables that are being restored in this state. On AWS a restore is
# slow enough without it.
@contextmanager
def paused_restores(dynamodb, optional_rest_api):
    if is_aws(dynamodb):
        yield
    else:
        with scylla_inject_error(optional_rest_api, 'pitr_restore_pause'):
            yield

def restore_row(cql, table):
    return cql.execute('SELECT * FROM system.table_restores WHERE keyspace_name = %s AND table_name = %s', [f'alternator_{table.name}', table.name]).one()

def wait_until_restore_ends(cql, table):
    deadline = time.monotonic() + 60
    while (row := restore_row(cql, table)).status == 'RESTORING':
        assert time.monotonic() < deadline
        time.sleep(0.02)
    return row

def keyspace_exists(cql, table):
    return bool(list(cql.execute('SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = %s', [f'alternator_{table.name}'])))

# Test that a table can be restored to any time since PITR was enabled, and then
# has exactly the items that it had at that time. Changes of the table's
# settings between the writes don't matter.
def test_restore_to_different_times(dynamodb, restorable_location):
    with new_pitr_table(dynamodb, **INDEXED_SCHEMA) as table:
        client = table.meta.client
        arn = get_table_arn(table)
        # The expected items at each time.
        history = []
        def remember():
            history.append((time_between_writes(dynamodb), full_scan(table)))
        remember()
        values = {'number': Decimal('3.14'), 'bytes': b'\x00\xff', 'none': None, 'bool': True, 'set': {'a', 'b'},
                  'map': {'list': [1, 'x', {'y': []}]}, 'empty': ''}
        for i in range(10):
            table.put_item(Item={'p': f'p{i % 3}', 'c': f'c{i}', 'x': f'x{i % 2}', 'y': f'y{i}', **values})
        remember()
        client.tag_resource(ResourceArn=arn, Tags=[{'Key': 'animal', 'Value': 'dog'}])
        table.update_item(Key={'p': 'p0', 'c': 'c0'}, UpdateExpression='SET #m.#l[1] = :v, x = :v REMOVE #n',
            ExpressionAttributeNames={'#m': 'map', '#l': 'list', '#n': 'number'}, ExpressionAttributeValues={':v': 'new'})
        table.delete_item(Key={'p': 'p1', 'c': 'c1'})
        remember()
        client.update_time_to_live(TableName=table.name, TimeToLiveSpecification={'AttributeName': 'expiration', 'Enabled': True})
        with table.batch_writer() as batch:
            batch.put_item({'p': 'p1', 'c': 'c1', 'again': 1})
            batch.put_item({'p': 'p2', 'c': 'c2', 'replaced': 1})
            batch.delete_item({'p': 'p0', 'c': 'c3'})
        remember()
        table.delete_item(Key={'p': 'p0', 'c': 'c0'})
        remember()
        for item in full_scan(table):
            table.delete_item(Key={'p': item['p'], 'c': item['c']})
        remember()
        assert len({len(items) for _, items in history}) > 3
        wait_until_restorable(table, history[-1][0])
        with ExitStack() as stack:
            targets = []
            for t, items in history:
                target = stack.enter_context(new_table_name(dynamodb))
                restore(table, target.name, RestoreDateTime=t)
                targets.append((target, items))
            for target, items in targets:
                wait_for_restore(target)
                assert multiset(full_scan(target)) == multiset(items)

# Scylla takes a snapshot of a table every 30 minutes, and a restore begins with
# one. This gives a function that waits until a table has a new snapshot, without
# waiting so long. It must be used before PITR is enabled on the table. On AWS,
# we can't know when DynamoDB does something like this, so the function does
# nothing.
@contextmanager
def quick_snapshots(dynamodb, request):
    if is_aws(dynamodb):
        yield lambda table: None
        return
    cql = request.getfixturevalue('cql')
    rest_api = request.getfixturevalue('rest_api')
    def last_snapshot(table):
        return cql.execute('SELECT last_base_writetime FROM system.continuous_backup_periods WHERE keyspace_name = %s AND table_name = %s',
            [f'alternator_{table.name}', table.name]).one().last_base_writetime
    def wait_for_next_snapshot(table):
        before = last_snapshot(table)
        with scylla_inject_error(rest_api, 'pitr_base_interval_seconds', parameters={'value': '0'}):
            deadline = time.monotonic() + 60
            while last_snapshot(table) == before:
                assert time.monotonic() < deadline
                time.sleep(0.02)
    # Scylla usually checks only every 10 seconds if a snapshot is needed.
    with scylla_inject_error(rest_api, 'pitr_base_check_interval_ms', parameters={'value': '50'}):
        yield wait_for_next_snapshot

# A test of the whole life of a backup: write items, enable PITR, and then
# continue to write, with a snapshot between the writes, in addition to the one
# taken when PITR was enabled. Check that the table can be restored to the times
# between the writes, before and after this snapshot, and that each restored
# table has exactly the items of that time, including those from before PITR was
# enabled. One of the restores begins in the middle, to check that the backup
# continues as usual during it and after it.
def test_restore_between_snapshots(dynamodb, request, restorable_location):
    schema = {
        'KeySchema': key_schema('p', 'c'),
        'AttributeDefinitions': [{'AttributeName': name, 'AttributeType': 'S'} for name in ['p', 'c', 'x']],
        'GlobalSecondaryIndexes': [index('gsi_x', 'x')],
        'Tags': INDEXED_SCHEMA['Tags'],
    }
    with quick_snapshots(dynamodb, request) as wait_for_next_snapshot, new_test_table(dynamodb, **schema) as table, ExitStack() as stack:
        with table.batch_writer() as batch:
            for i in range(100):
                batch.put_item({'p': f'p{i % 10}', 'c': str(i), 'x': f'x{i % 7}', 'v': 0})
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        wait_until_restorable(table)
        # The expected items at each time, and the tables restored to it.
        history = []
        targets = []
        def remember():
            history.append((time_between_writes(dynamodb), full_scan(table)))
        def start_restore(t, items):
            target = stack.enter_context(new_table_name(dynamodb))
            restore(table, target.name, RestoreDateTime=t)
            targets.append((target, items))
        # Replaces some items, adds an item, and deletes an item. Each version
        # changes other items, but some of them were changed by the last one.
        def change(version):
            with table.batch_writer() as batch:
                for i in range(version * 5, version * 5 + 10):
                    batch.put_item({'p': f'p{i % 10}', 'c': str(i), 'x': f'x{version}', 'v': version})
            table.put_item(Item={'p': 'new', 'c': str(version), 'x': 'x1'})
            table.delete_item(Key={'p': f'p{version}', 'c': str(90 + version)})
        remember()
        change(1)
        remember()
        change(2)
        wait_until_restorable(table, history[1][0])
        start_restore(*history[1])
        remember()
        wait_for_next_snapshot(table)
        change(3)
        remember()
        change(4)
        wait_until_restorable(table, history[-1][0])
        for i in [0, 2, 3]:
            start_restore(*history[i])
        for target, items in targets:
            wait_for_restore(target)
            assert multiset(full_scan(target)) == multiset(items)
            in_index = [item for item in items if 'x' in item]
            assert multiset(full_scan(target, IndexName='gsi_x', ConsistentRead=False)) == multiset(in_index)

# Test that a restore with UseLatestRestorableTime has all the data. On DynamoDB
# this is only the data from 5 minutes ago.
def test_restore_to_latest_time(dynamodb, restorable_location):
    with new_pitr_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        with table.batch_writer() as batch:
            for i in range(100):
                batch.put_item({'p': str(i), 'v': i})
        wait_until_restorable(table, time_between_writes(dynamodb))
        with restored_table(dynamodb, table, UseLatestRestorableTime=True) as restored:
            assert multiset(full_scan(restored)) == multiset(full_scan(table))
            # Check that the new table can be used as any other table, and that
            # the two tables are separate.
            restored.put_item(Item={'p': '1', 'v': 'new'})
            restored.delete_item(Key={'p': '2'})
            restored.update_item(Key={'p': '3'}, UpdateExpression='SET v = v + :one', ConditionExpression='v = :three',
                ExpressionAttributeValues={':one': 1, ':three': 3})
            assert restored.get_item(Key={'p': '1'}, ConsistentRead=True)['Item'] == {'p': '1', 'v': 'new'}
            assert 'Item' not in restored.get_item(Key={'p': '2'}, ConsistentRead=True)
            assert restored.get_item(Key={'p': '3'}, ConsistentRead=True)['Item'] == {'p': '3', 'v': 4}
            assert table.get_item(Key={'p': '1'}, ConsistentRead=True)['Item'] == {'p': '1', 'v': 1}

# Test which settings of a table are restored: its keys and indexes are, but its
# tags, TTL, stream, and point-in-time recovery aren't.
def test_restored_settings(dynamodb, dynamodbstreams, restorable_location):
    schema = INDEXED_SCHEMA | {'StreamSpecification': {'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'}}
    with new_pitr_table(dynamodb, **schema) as table:
        client = table.meta.client
        client.tag_resource(ResourceArn=get_table_arn(table), Tags=[{'Key': 'animal', 'Value': 'dog'}])
        client.update_time_to_live(TableName=table.name, TimeToLiveSpecification={'AttributeName': 'expiration', 'Enabled': True})
        items = [{'p': f'p{i % 2}', 'c': f'c{i}', 'x': f'x{i % 3}', 'y': f'y{i % 4}', 'z': i} for i in range(12)]
        with table.batch_writer() as batch:
            for item in items:
                batch.put_item(item)
        t = time_between_writes(dynamodb)
        wait_until_restorable(table, t)
        with restored_table(dynamodb, table, RestoreDateTime=t) as restored:
            old = describe(table)
            new = describe(restored)
            assert new['KeySchema'] == old['KeySchema']
            assert new['BillingModeSummary']['BillingMode'] == old['BillingModeSummary']['BillingMode']
            def by_name(definitions):
                return sorted(definitions, key=lambda d: d['AttributeName'])
            assert by_name(new['AttributeDefinitions']) == by_name(old['AttributeDefinitions'])
            for kind in ['GlobalSecondaryIndexes', 'LocalSecondaryIndexes']:
                def indexes(description):
                    return {i['IndexName']: (i['KeySchema'], i['Projection'], i.get('IndexStatus')) for i in description[kind]}
                assert indexes(new) == indexes(old)
            assert new['TableId'] != old['TableId']
            assert new['CreationDateTime'] > old['CreationDateTime']
            # Check that the indexes have the data.
            def expected(attribute, value):
                return multiset([item for item in items if item[attribute] == value])
            assert multiset(full_scan(restored)) == multiset(items)
            assert multiset(full_query(restored, IndexName='gsi_x', ConsistentRead=False,
                KeyConditions={'x': {'AttributeValueList': ['x1'], 'ComparisonOperator': 'EQ'}})) == expected('x', 'x1')
            assert multiset(full_query(restored, IndexName='gsi_yx', ConsistentRead=False,
                KeyConditions={'y': {'AttributeValueList': ['y1'], 'ComparisonOperator': 'EQ'}})) == expected('y', 'y1')
            assert multiset(full_query(restored, IndexName='lsi_y',
                KeyConditions={'p': {'AttributeValueList': ['p1'], 'ComparisonOperator': 'EQ'},
                               'y': {'AttributeValueList': ['y1'], 'ComparisonOperator': 'EQ'}})) == expected('y', 'y1')
            # Check that new writes also reach the indexes. The LSI allows a
            # consistent read.
            restored.put_item(Item={'p': 'p1', 'c': 'new', 'x': 'x', 'y': 'new'})
            assert full_query(restored, IndexName='lsi_y', KeyConditions={'p': {'AttributeValueList': ['p1'], 'ComparisonOperator': 'EQ'},
                'y': {'AttributeValueList': ['new'], 'ComparisonOperator': 'EQ'}}) == [{'p': 'p1', 'c': 'new', 'x': 'x', 'y': 'new'}]
            # Check the settings that aren't restored.
            tags = client.list_tags_of_resource(ResourceArn=new['TableArn'])['Tags']
            assert [tag for tag in tags if not tag['Key'].startswith('system:')] == []
            assert client.describe_time_to_live(TableName=restored.name)['TimeToLiveDescription'] == {'TimeToLiveStatus': 'DISABLED'}
            assert not new.get('StreamSpecification', {}).get('StreamEnabled')
            assert dynamodbstreams.list_streams(TableName=restored.name)['Streams'] == []
            assert describe_pitr(restored) == {'PointInTimeRecoveryStatus': 'DISABLED'}

# Test that GlobalSecondaryIndexOverride and LocalSecondaryIndexOverride can
# choose which of the indexes to restore, and rename them.
def test_restore_index_overrides(dynamodb, restorable_location):
    item = {'p': 'p', 'c': 'c', 'x': 'x', 'y': 'y'}
    with new_pitr_table(dynamodb, **INDEXED_SCHEMA) as table:
        table.put_item(Item=item)
        wait_until_restorable(table, time_between_writes(dynamodb))
        with new_table_name(dynamodb) as without_indexes, new_table_name(dynamodb) as renamed_index:
            description = restore(table, without_indexes.name, UseLatestRestorableTime=True, GlobalSecondaryIndexOverride=[], LocalSecondaryIndexOverride=[])
            assert {d['AttributeName'] for d in description['AttributeDefinitions']} == {'p', 'c'}
            restore(table, renamed_index.name, UseLatestRestorableTime=True, GlobalSecondaryIndexOverride=[index('other', 'x')])
            description = wait_for_restore(without_indexes)
            assert 'GlobalSecondaryIndexes' not in description and 'LocalSecondaryIndexes' not in description
            assert full_scan(without_indexes) == [item]
            description = wait_for_restore(renamed_index)
            assert [i['IndexName'] for i in description['GlobalSecondaryIndexes']] == ['other']
            assert [i['IndexName'] for i in description['LocalSecondaryIndexes']] == ['lsi_y']
            assert full_scan(renamed_index, IndexName='other', ConsistentRead=False) == [item]
            assert full_scan(renamed_index, IndexName='lsi_y') == [item]

def throughput(read, write):
    return {'ReadCapacityUnits': read, 'WriteCapacityUnits': write}

# Checks the billing mode of a table which has the index gsi_x, and the
# throughput of both. If expected is None, the mode should be PAY_PER_REQUEST.
def check_billing(description, expected, expected_gsi):
    def units(d):
        return throughput(d['ProvisionedThroughput']['ReadCapacityUnits'], d['ProvisionedThroughput']['WriteCapacityUnits'])
    # DynamoDB doesn't always return BillingModeSummary in PROVISIONED mode.
    mode = description.get('BillingModeSummary', {}).get('BillingMode', 'PROVISIONED')
    assert mode == ('PROVISIONED' if expected else 'PAY_PER_REQUEST')
    assert units(description) == (expected or throughput(0, 0))
    [gsi] = description['GlobalSecondaryIndexes']
    assert units(gsi) == (expected_gsi or throughput(0, 0))

BILLING_SCHEMA = {
    'KeySchema': key_schema('p'),
    'AttributeDefinitions': [{'AttributeName': name, 'AttributeType': 'S'} for name in ['p', 'x']],
    'Tags': [{'Key': 'system:initial_tablets', 'Value': '0'}],
}
PROVISIONED_SCHEMA = BILLING_SCHEMA | {
    'BillingMode': 'PROVISIONED',
    'ProvisionedThroughput': throughput(3, 4),
    'GlobalSecondaryIndexes': [index('gsi_x', 'x') | {'ProvisionedThroughput': throughput(5, 6)}],
}
ON_DEMAND_SCHEMA = BILLING_SCHEMA | {
    'BillingMode': 'PAY_PER_REQUEST',
    'GlobalSecondaryIndexes': [index('gsi_x', 'x')],
}

# Test the billing mode and the throughput of a restored table and of its GSI:
# they are the source's, unless the request overrides them.
@pytest.mark.parametrize('schema,overrides,expected,expected_gsi', [
    (PROVISIONED_SCHEMA, {}, throughput(3, 4), throughput(5, 6)),
    (PROVISIONED_SCHEMA, {'ProvisionedThroughputOverride': throughput(1, 2)}, throughput(1, 2), throughput(5, 6)),
    (PROVISIONED_SCHEMA, {'GlobalSecondaryIndexOverride': [index('gsi_x', 'x') | {'ProvisionedThroughput': throughput(1, 2)}]},
        throughput(3, 4), throughput(1, 2)),
    (PROVISIONED_SCHEMA, {'BillingModeOverride': 'PAY_PER_REQUEST'}, None, None),
    (ON_DEMAND_SCHEMA, {}, None, None),
    (ON_DEMAND_SCHEMA, {'BillingModeOverride': 'PROVISIONED', 'ProvisionedThroughputOverride': throughput(1, 2),
        'GlobalSecondaryIndexOverride': [index('gsi_x', 'x') | {'ProvisionedThroughput': throughput(7, 8)}]},
        throughput(1, 2), throughput(7, 8)),
], ids=['provisioned', 'throughput', 'gsi_throughput', 'to_on_demand', 'on_demand', 'to_provisioned'])
def test_restore_billing(dynamodb, restorable_location, schema, overrides, expected, expected_gsi):
    with new_pitr_table(dynamodb, **schema) as table:
        wait_until_restorable(table, time_between_writes(dynamodb))
        with new_table_name(dynamodb) as restored:
            check_billing(restore(table, restored.name, UseLatestRestorableTime=True, **overrides), expected, expected_gsi)
            check_billing(wait_for_restore(restored), expected, expected_gsi)

# Test that billing overrides which CreateTable wouldn't accept are refused.
@pytest.mark.parametrize('schema,bad_overrides', [
    (PROVISIONED_SCHEMA, [
        {'BillingModeOverride': 'dog'},
        {'BillingModeOverride': 'PAY_PER_REQUEST', 'ProvisionedThroughputOverride': throughput(1, 2)},
        {'BillingModeOverride': 'PAY_PER_REQUEST',
            'GlobalSecondaryIndexOverride': [index('gsi_x', 'x') | {'ProvisionedThroughput': throughput(1, 2)}]},
        {'ProvisionedThroughputOverride': throughput(0, 2)},
        # If the mode is overridden, even with the same one, the throughput of
        # the table and of the GSI must be overridden too.
        {'BillingModeOverride': 'PROVISIONED'},
        {'BillingModeOverride': 'PROVISIONED', 'ProvisionedThroughputOverride': throughput(1, 2)},
    ]),
    (ON_DEMAND_SCHEMA, [
        {'BillingModeOverride': 'PROVISIONED'},
        {'ProvisionedThroughputOverride': throughput(1, 2)},
        {'GlobalSecondaryIndexOverride': [index('gsi_x', 'x') | {'ProvisionedThroughput': throughput(1, 2)}]},
        # The throughput of the GSI is missing.
        {'BillingModeOverride': 'PROVISIONED', 'ProvisionedThroughputOverride': throughput(1, 2)},
    ]),
], ids=['provisioned', 'on_demand'])
def test_restore_bad_billing(dynamodb, pitr_location, schema, bad_overrides):
    with new_test_table(dynamodb, **schema) as table, new_table_name(dynamodb) as target:
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        for overrides in bad_overrides:
            with pytest.raises(ClientError, match='ValidationException'):
                restore(table, target.name, UseLatestRestorableTime=True, **overrides)

# Test that the index overrides can't add an index that the source doesn't have,
# or have two indexes with the same name.
def test_restore_bad_index_overrides(dynamodb, pitr_location):
    with new_test_table(dynamodb, **INDEXED_SCHEMA) as table, new_table_name(dynamodb) as target:
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        for override in [{'GlobalSecondaryIndexOverride': [index('gsi_c', 'c')]},
                         {'GlobalSecondaryIndexOverride': [index('gsi_x', 'x', 'y')]},
                         {'LocalSecondaryIndexOverride': [index('lsi_x', 'p', 'x')]},
                         # An LSI isn't a GSI.
                         {'GlobalSecondaryIndexOverride': [index('lsi_y', 'p', 'y')]},
                         {'GlobalSecondaryIndexOverride': [index('same', 'x'), index('same', 'y', 'x')]},
                         {'GlobalSecondaryIndexOverride': [index('lsi_y', 'x')]},
                         {'GlobalSecondaryIndexOverride': [index('bad name!', 'x')]}]:
            with pytest.raises(ClientError, match='ValidationException'):
                restore(table, target.name, UseLatestRestorableTime=True, **override)

# Test the state of a table while it is being restored: DescribeTable and
# ListTables show it, but it can't be used.
def test_table_being_restored(dynamodb, dynamodbstreams, optional_rest_api, restorable_location):
    with new_pitr_table(dynamodb, **INDEXED_SCHEMA) as table, new_table_name(dynamodb) as target:
        client = table.meta.client
        name = target.name
        with paused_restores(dynamodb, optional_rest_api):
            response = restore(table, name, UseLatestRestorableTime=True)
            for description in [response, describe(target)]:
                assert description['TableName'] == name
                assert description['TableStatus'] == 'CREATING'
                assert description['KeySchema'] == INDEXED_SCHEMA['KeySchema']
                assert description['RestoreSummary']['RestoreInProgress']
                assert description['RestoreSummary']['SourceTableArn'] == get_table_arn(table)
                assert abs(description['RestoreSummary']['RestoreDateTime'] - datetime.now(timezone.utc)) < timedelta(minutes=10)
                assert {i['IndexName'] for i in description['GlobalSecondaryIndexes']} == {'gsi_x', 'gsi_yx'}
                assert {i['IndexName'] for i in description['LocalSecondaryIndexes']} == {'lsi_y'}
            assert name in list_tables(dynamodb)
            assert dynamodbstreams.list_streams(TableName=name)['Streams'] == []
            key = {'p': 'p', 'c': 'c'}
            condition = {'KeyConditions': {'p': {'AttributeValueList': ['p'], 'ComparisonOperator': 'EQ'}}}
            for f in [lambda: target.put_item(Item=key),
                      lambda: target.get_item(Key=key),
                      lambda: target.update_item(Key=key),
                      lambda: target.delete_item(Key=key),
                      lambda: target.scan(),
                      lambda: target.scan(IndexName='gsi_x'),
                      lambda: target.query(**condition),
                      lambda: target.query(IndexName='lsi_y', **condition),
                      lambda: client.batch_write_item(RequestItems={name: [{'PutRequest': {'Item': key}}]}),
                      lambda: client.batch_get_item(RequestItems={name: {'Keys': [key]}}),
                      lambda: client.update_table(TableName=name, BillingMode='PAY_PER_REQUEST'),
                      lambda: client.describe_time_to_live(TableName=name),
                      lambda: client.update_time_to_live(TableName=name, TimeToLiveSpecification={'AttributeName': 'e', 'Enabled': True}),
                      lambda: client.list_tags_of_resource(ResourceArn=description['TableArn']),
                      lambda: client.tag_resource(ResourceArn=description['TableArn'], Tags=[{'Key': 'k', 'Value': 'v'}]),
                      lambda: client.untag_resource(ResourceArn=description['TableArn'], TagKeys=['k'])]:
                with pytest.raises(ClientError, match='ResourceNotFoundException'):
                    f()
            for f in [lambda: describe_pitr(target),
                      lambda: client.update_continuous_backups(TableName=name, PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled': True}),
                      lambda: restore(target, unique_table_name(), UseLatestRestorableTime=True)]:
                with pytest.raises(ClientError, match='TableNotFoundException'):
                    f()
            with pytest.raises(ClientError, match='TableInUseException'):
                restore(table, name, UseLatestRestorableTime=True)
            with pytest.raises(ClientError, match='ResourceInUseException'):
                client.create_table(TableName=name, BillingMode='PAY_PER_REQUEST', **HASH_ONLY_SCHEMA)
        assert 'RestoreSummary' not in wait_for_restore(target)
        target.put_item(Item=key)
        assert full_scan(target) == [key]

# Test that the source table can be deleted while a table is restored from it.
def test_delete_source_during_restore(dynamodb, optional_rest_api, restorable_location):
    item = {'p': 'p', 'c': 'c', 'x': 'x', 'y': 'y'}
    with new_table_name(dynamodb) as source, new_table_name(dynamodb) as target:
        dynamodb.create_table(TableName=source.name, BillingMode='PAY_PER_REQUEST', **INDEXED_SCHEMA)
        source.meta.client.get_waiter('table_exists').wait(TableName=source.name)
        update_pitr(source, PointInTimeRecoveryEnabled=True)
        source.put_item(Item=item)
        wait_until_restorable(source, time_between_writes(dynamodb))
        with paused_restores(dynamodb, optional_rest_api):
            restore(source, target.name, UseLatestRestorableTime=True)
            source.meta.client.delete_table(TableName=source.name)
            source.meta.client.get_waiter('table_not_exists').wait(TableName=source.name)
        wait_for_restore(target)
        assert full_scan(target) == [item]
        assert full_scan(target, IndexName='gsi_x', ConsistentRead=False) == [item]

def index_names(table):
    description = describe(table)
    return {i['IndexName'] for kind in ['GlobalSecondaryIndexes', 'LocalSecondaryIndexes'] for i in description.get(kind, [])}

# Waits until the table and all its indexes are ACTIVE, and only these remain.
def wait_for_indexes(table, names):
    deadline = time.monotonic() + (1200 if is_aws(table) else 60)
    while True:
        description = describe(table)
        indexes = {i['IndexName']: i.get('IndexStatus', 'ACTIVE') for kind in ['GlobalSecondaryIndexes', 'LocalSecondaryIndexes'] for i in description.get(kind, [])}
        if description['TableStatus'] == 'ACTIVE' and indexes == dict.fromkeys(names, 'ACTIVE'):
            return
        assert time.monotonic() < deadline
        time.sleep(5 if is_aws(table) else 0.02)

# Test that a table is restored to an old time with the indexes and the billing
# mode that it has now, and not with those that it had at that time.
def test_restore_after_changing_settings(dynamodb, restorable_location):
    throughput = {'ProvisionedThroughput': {'ReadCapacityUnits': 1, 'WriteCapacityUnits': 1}}
    schema = INDEXED_SCHEMA | throughput | {'BillingMode': 'PROVISIONED',
        'GlobalSecondaryIndexes': [gsi | throughput for gsi in INDEXED_SCHEMA['GlobalSecondaryIndexes']]}
    with new_pitr_table(dynamodb, **schema) as table:
        client = table.meta.client
        item = {'p': 'p', 'c': 'c', 'x': 'x', 'y': 'y', 'z': 'z'}
        table.put_item(Item=item)
        t = time_between_writes(dynamodb)
        table.put_item(Item=item | {'c': 'later'})
        client.update_table(TableName=table.name, GlobalSecondaryIndexUpdates=[{'Delete': {'IndexName': 'gsi_yx'}}])
        wait_for_indexes(table, {'gsi_x', 'lsi_y'})
        client.update_table(TableName=table.name, BillingMode='PAY_PER_REQUEST')
        wait_for_indexes(table, {'gsi_x', 'lsi_y'})
        client.update_table(TableName=table.name, AttributeDefinitions=[{'AttributeName': 'z', 'AttributeType': 'S'}],
            GlobalSecondaryIndexUpdates=[{'Create': index('gsi_z', 'z')}])
        wait_for_indexes(table, {'gsi_x', 'gsi_z', 'lsi_y'})
        wait_until_restorable(table, t)
        with restored_table(dynamodb, table, RestoreDateTime=t) as restored:
            assert index_names(restored) == {'gsi_x', 'gsi_z', 'lsi_y'}
            assert describe(restored)['BillingModeSummary']['BillingMode'] == 'PAY_PER_REQUEST'
            assert full_scan(restored) == [item]
            assert full_scan(restored, IndexName='gsi_z', ConsistentRead=False) == [item]

# Test that a table that was deleted can be restored to any time before that,
# also under its own name, and has the indexes that it had just before it was
# deleted. In DynamoDB, RestoreTableToPointInTime fails if the source doesn't
# exist, and a deleted table can only be restored by RestoreTableFromBackup, to
# its state just before it was deleted.
def test_restore_deleted_table(dynamodb, scylla_only, restorable_location):
    with new_table_name(dynamodb) as source, new_table_name(dynamodb) as target:
        client = source.meta.client
        schema = INDEXED_SCHEMA | {'Tags': INDEXED_SCHEMA['Tags'] + [{'Key': 'system:write_isolation', 'Value': 'only_rmw_uses_lwt'}, {'Key': 'animal', 'Value': 'dog'}]}
        dynamodb.create_table(TableName=source.name, BillingMode='PAY_PER_REQUEST', **schema)
        update_pitr(source, PointInTimeRecoveryEnabled=True)
        wait_until_restorable(source)
        items = [{'p': 'p', 'c': str(i), 'x': 'x', 'y': 'y'} for i in range(3)]
        source.put_item(Item=items[0])
        t = time_between_writes(dynamodb)
        source.put_item(Item=items[1])
        client.update_table(TableName=source.name, GlobalSecondaryIndexUpdates=[{'Delete': {'IndexName': 'gsi_yx'}}])
        wait_for_indexes(source, {'gsi_x', 'lsi_y'})
        source.put_item(Item=items[2])
        table_id = describe(source)['TableId']
        source.delete()
        after = time_between_writes(dynamodb)
        with pytest.raises(ClientError, match='TableNotFoundException'):
            describe_pitr(source)
        with pytest.raises(ClientError, match='InvalidRestoreTimeException'):
            restore(source, target.name, RestoreDateTime=after)
        for table, when, expected in [(target, {'RestoreDateTime': t}, items[:1]), (source, {'UseLatestRestorableTime': True}, items)]:
            restore(source, table.name, **when)
            wait_for_restore(table)
            assert index_names(table) == {'gsi_x', 'lsi_y'}
            assert multiset(full_scan(table)) == multiset(expected)
            assert multiset(full_scan(table, IndexName='gsi_x', ConsistentRead=False)) == multiset(expected)
            description = describe(table)
            assert description['TableId'] != table_id
            tags = client.list_tags_of_resource(ResourceArn=description['TableArn'])['Tags']
            assert {tag['Key']: tag['Value'] for tag in tags} == {'system:initial_tablets': '0', 'system:write_isolation': 'only_rmw_uses_lwt'}

# Test that if a table is deleted and another one is created with the same name,
# each of them can be restored, by the requested time.
def test_restore_recreated_table(dynamodb, scylla_only, restorable_location):
    with new_table_name(dynamodb) as source:
        def create(schema, item):
            dynamodb.create_table(TableName=source.name, BillingMode='PAY_PER_REQUEST', **schema)
            update_pitr(source, PointInTimeRecoveryEnabled=True)
            wait_until_restorable(source)
            source.put_item(Item=item)
            return {'RestoreDateTime': time_between_writes(dynamodb)}
        old = {'p': 'p', 'old': 1}
        new = {'p': 'p', 'c': 'c', 'x': 'x', 'y': 'y'}
        first = create(HASH_ONLY_SCHEMA, old)
        source.delete()
        between = {'RestoreDateTime': time_between_writes(dynamodb)}
        # A time that is only a fraction of a second too early is accepted, for
        # clients that don't send the fraction.
        time.sleep(1 - time.time() % 1)
        second = create(INDEXED_SCHEMA, new)
        def check_both():
            for when, expected, names in [(first, old, set()), (second, new, {'gsi_x', 'gsi_yx', 'lsi_y'}), ({'UseLatestRestorableTime': True}, new, {'gsi_x', 'gsi_yx', 'lsi_y'})]:
                with restored_table(dynamodb, source, **when) as restored:
                    assert full_scan(restored) == [expected]
                    assert index_names(restored) == names
            with new_table_name(dynamodb) as target, pytest.raises(ClientError, match='InvalidRestoreTimeException'):
                restore(source, target.name, **between)
        check_both()
        source.delete()
        check_both()

# Test that the tables that can be restored, also those that were deleted, can
# be found in the system table restorable_tables.
def test_restorable_tables(dynamodb, scylla_only, restorable_location):
    def restorable_tables(name):
        return [row for row in full_scan(dynamodb.Table('.scylla.alternator.system.restorable_tables'), ConsistentRead=False) if row['table_name'] == name]
    with new_table_name(dynamodb) as table, new_table_name(dynamodb) as target:
        dynamodb.create_table(TableName=table.name, BillingMode='PAY_PER_REQUEST', **HASH_ONLY_SCHEMA)
        assert restorable_tables(table.name) == []
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        wait_until_restorable(table)
        table.put_item(Item={'p': 'p'})
        table_id = describe(table)['TableId']
        [row] = restorable_tables(table.name)
        assert (row['keyspace_name'], row['table_id'], row.get('dropped')) == (f'alternator_{table.name}', table_id, None)
        table.delete()
        [row] = restorable_tables(table.name)
        assert row['table_id'] == table_id
        assert row['earliest'] < row['latest'] <= row['dropped']
        restore(table, target.name, RestoreDateTime=datetime.fromisoformat(row['latest']).astimezone(timezone.utc))
        wait_for_restore(target)
        assert full_scan(target) == [{'p': 'p'}]

# Test that RestoreDateTime can be a few seconds in the future, because the clock
# of the client may be a little ahead of the server's. DynamoDB doesn't allow
# this, because it can't restore even the last 5 minutes.
def test_restore_date_time_slightly_ahead(dynamodb, restorable_location, scylla_only):
    with new_pitr_table(dynamodb, **HASH_ONLY_SCHEMA) as table, new_table_name(dynamodb) as target:
        table.put_item(Item={'p': 'p'})
        wait_until_restorable(table, time_between_writes(dynamodb))
        with pytest.raises(ClientError, match='InvalidRestoreTimeException'):
            restore(table, target.name, RestoreDateTime=datetime.now(timezone.utc) + timedelta(seconds=20))
        restore(table, target.name, RestoreDateTime=datetime.now(timezone.utc) + timedelta(seconds=8))
        wait_for_restore(target)
        assert full_scan(target) == [{'p': 'p'}]

# Test that a table can be restored to the times that DescribeContinuousBackups
# reports, given as they are or without the fraction of the second, and not to
# times outside this range.
def test_restorable_times(dynamodb, restorable_location):
    with new_pitr_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        table.put_item(Item={'p': 'p'})
        wait_until_restorable(table, time_between_writes(dynamodb))
        pitr = describe_pitr(table)
        earliest = pitr['EarliestRestorableDateTime']
        latest = pitr['LatestRestorableDateTime']
        with new_table_name(dynamodb) as at_earliest, new_table_name(dynamodb) as at_latest, new_table_name(dynamodb) as at_whole_second:
            for bad in [earliest - timedelta(seconds=1), latest + timedelta(hours=1), datetime(1970, 1, 1, tzinfo=timezone.utc)]:
                with pytest.raises(ClientError, match='InvalidRestoreTimeException'):
                    restore(table, at_earliest.name, RestoreDateTime=bad)
            restore(table, at_earliest.name, RestoreDateTime=earliest)
            restore(table, at_latest.name, RestoreDateTime=latest)
            restore(table, at_whole_second.name, RestoreDateTime=latest.replace(microsecond=0))
            wait_for_restore(at_earliest)
            assert full_scan(at_earliest) == []
            wait_for_restore(at_latest)
            assert full_scan(at_latest) == [{'p': 'p'}]
            wait_for_restore(at_whole_second)

# Test the errors of RestoreTableToPointInTime for wrong parameters.
def test_restore_bad_parameters(dynamodb, pitr_location):
    with new_test_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        client = table.meta.client
        now = datetime.now(timezone.utc)
        source = {'SourceTableName': table.name}
        target = {'TargetTableName': unique_table_name()}
        latest = {'UseLatestRestorableTime': True}
        for request, error in [
                (source | latest, 'ValidationException'),
                (target | latest, 'ValidationException'),
                (source | target, 'ValidationException'),
                (source | target | {'UseLatestRestorableTime': False}, 'ValidationException'),
                (source | target | latest | {'RestoreDateTime': now}, 'ValidationException'),
                (source | target | latest | {'SourceTableArn': get_table_arn(table)}, 'ValidationException'),
                (target | latest | {'SourceTableArn': 'dog'}, 'ValidationException'),
                (source | latest | {'TargetTableName': 'a b'}, 'ValidationException'),
                (source | latest | {'TargetTableName': 'a'}, 'ValidationException'),
                (target | latest | {'SourceTableName': unique_table_name()}, 'TableNotFoundException'),
                (source | latest | {'TargetTableName': table.name}, 'TableAlreadyExistsException')]:
            with pytest.raises(ClientError, match=error):
                client.restore_table_to_point_in_time(**request)

# Vector indexes, and VectorIndexOverride, are new in the DynamoDB API.
@pytest.fixture(scope='module')
def need_vector_index_override(dynamodb):
    operation = dynamodb.meta.client.meta.service_model.operation_model('RestoreTableToPointInTime')
    if 'VectorIndexOverride' not in operation.input_shape.members:
        skip_env('this version of botocore does not know VectorIndexOverride')

def vector_index(name, attribute, dimensions, **kwargs):
    return {'IndexName': name, 'VectorAttribute': {'AttributeName': attribute}, 'Dimensions': dimensions,
        'DistanceFunction': 'COSINE', 'Projection': {'ProjectionType': 'KEYS_ONLY'}} | kwargs

VIND = vector_index('vind', 'v', 3)
WIND = vector_index('wind', 'w', 2, DistanceFunction='EUCLIDEAN',
    Projection={'ProjectionType': 'INCLUDE', 'NonKeyAttributes': ['a', 'b']},
    SearchSchema=[{'AttributeName': 'x', 'SearchSchemaElementType': 'INLINE_FILTER'}])
VECTOR_SCHEMA = {
    'KeySchema': key_schema('p'),
    'AttributeDefinitions': [{'AttributeName': name, 'AttributeType': 'S'} for name in ['p', 'x']],
    'VectorIndexes': [VIND, WIND],
    'Tags': [{'Key': 'system:initial_tablets', 'Value': '0'}],
}

# Test what is saved in the object storage about the schema of a table with PITR.
# CQL can't create its indexes, so they are saved as in the DynamoDB API, and not
# as CQL statements. The name of this table is also one that CQL refuses.
def test_saved_schema(dynamodb, rest_api, pitr_s3_location, need_vector_index_override):
    with new_table_name(dynamodb, '.a-b') as table:
        schema = INDEXED_SCHEMA | {'VectorIndexes': [VIND, WIND], 'Tags': INDEXED_SCHEMA['Tags'] + [{'Key': 'animal', 'Value': 'dog'}]}
        with existing_table(table, schema):
            update_pitr(table, PointInTimeRecoveryEnabled=True)
            requests.post(f'{rest_api}/storage_service/continuous_backup/sync').raise_for_status()
            [saved] = [json.load(o.get()['Body']) for o in pitr_s3_location() if f'/schemas/alternator_{table.name}/{table.name}/' in o.key]
            assert saved['table'].startswith(f'CREATE TABLE "alternator_{table.name}"."{table.name}" (')
            assert saved['indexes'] == saved['views'] == []
            assert saved['tags']['animal'] == 'dog'
            indexes = saved['alternator_indexes']
            def by_name(definitions, key='IndexName'):
                return sorted(definitions, key=lambda d: d[key])
            for kind in ['GlobalSecondaryIndexes', 'LocalSecondaryIndexes']:
                assert by_name(indexes[kind]) == by_name(schema[kind])
            # Only the keys of the indexes. The sort key of the table isn't one.
            assert by_name(indexes['AttributeDefinitions'], 'AttributeName') == [{'AttributeName': name, 'AttributeType': 'S'} for name in ['p', 'x', 'y']]
            assert {i['IndexName'] for i in indexes['VectorIndexes']} == {'vind', 'wind'}

# The definitions of the vector indexes in the output of DescribeTable, by name,
# with the same format as in CreateTable.
def vector_indexes(description):
    return {i['IndexName']: {k: i[k] for k in WIND if k in i} for i in description.get('VectorIndexes', [])}

# Test that the vector indexes of a table are restored, and that
# VectorIndexOverride can choose which of them to restore.
# This test only checks the definitions of the indexes, so it doesn't need a
# vector store.
@pytest.mark.parametrize('overrides,expected', [
    ({}, [VIND, WIND]),
    ({'VectorIndexOverride': [WIND]}, [WIND]),
    ({'VectorIndexOverride': []}, []),
], ids=['all', 'one', 'none'])
def test_restore_vector_indexes(dynamodb, need_vector_index_override, restorable_location, overrides, expected):
    expected = {i['IndexName']: i for i in expected}
    with new_pitr_table(dynamodb, **VECTOR_SCHEMA) as table:
        item = {'p': 'p', 'v': [1, 2, 3], 'w': [4, 5], 'x': 'x'}
        table.put_item(Item=item)
        wait_until_restorable(table, time_between_writes(dynamodb))
        with new_table_name(dynamodb) as restored:
            for description in [restore(table, restored.name, UseLatestRestorableTime=True, **overrides), wait_for_restore(restored)]:
                assert vector_indexes(description) == expected
                attributes = {d['AttributeName'] for d in description['AttributeDefinitions']}
                assert attributes == ({'p', 'x'} if any('SearchSchema' in i for i in expected.values()) else {'p'})
            assert full_scan(restored) == [item]

# Test that VectorIndexOverride can't add an index that the source doesn't have,
# or rename one, unlike the overrides of the other indexes, or have two indexes
# with the same name.
def test_restore_bad_vector_index_override(dynamodb, need_vector_index_override, pitr_location):
    with new_test_table(dynamodb, **VECTOR_SCHEMA) as table, new_table_name(dynamodb) as target:
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        for override in [[VIND | {'IndexName': 'other'}],
                         [vector_index('vind', 'other', 3)],
                         [vector_index('vind', 'v', 4)],
                         [VIND | {'DistanceFunction': 'EUCLIDEAN'}],
                         [VIND | {'Projection': {'ProjectionType': 'ALL'}}],
                         [WIND | {'Projection': {'ProjectionType': 'INCLUDE', 'NonKeyAttributes': ['a']}}],
                         [{k: v for k, v in WIND.items() if k != 'SearchSchema'}],
                         [VIND, VIND],
                         [VIND, WIND | {'IndexName': 'vind'}],
                         [VIND | {'IndexName': 'bad name!'}]]:
            with pytest.raises(ClientError, match='ValidationException'):
                restore(table, target.name, UseLatestRestorableTime=True, VectorIndexOverride=override)

# Test that a restored vector index can be searched: it finds both the restored
# items, as they were at the requested time, and items written after the restore.
# Run with "--vs" to have a vector store.
def test_search_restored_vector_index(dynamodb, need_vector_index_override, restorable_location):
    with new_pitr_table(dynamodb, **VECTOR_SCHEMA) as table:
        if not vector_store_configured(table):
            skip_env('Vector Store is not configured (run with --vs)')
        table.put_item(Item={'p': 'old', 'v': [1, 0, 0]})
        t = time_between_writes(dynamodb)
        table.put_item(Item={'p': 'old', 'v': [0, 0, 1]})
        table.put_item(Item={'p': 'later', 'v': [1, 0, 0]})
        wait_until_restorable(table, t)
        with restored_table(dynamodb, table, RestoreDateTime=t) as restored:
            wait_for_vector_index_active(restored, 'vind')
            def search(vector):
                result = restored.meta.client.search_vectors(TableName=restored.name, IndexName='vind', SearchVector=vector, TopK=10)
                return [r['Item']['p'] for r in result['SearchResults']]
            assert search([1, 0, 0]) == ['old']
            restored.put_item(Item={'p': 'new', 'v': [0, 1, 0]})
            deadline = time.monotonic() + 60
            while search([0, 1, 0]) != ['new', 'old']:
                assert time.monotonic() < deadline
                time.sleep(0.1)

# Test that a table that doesn't have PITR can't be restored.
def test_restore_without_pitr(test_table_s):
    with pytest.raises(ClientError, match='PointInTimeRecoveryUnavailableException'):
        restore(test_table_s, unique_table_name(), UseLatestRestorableTime=True)

# Test that after PITR is disabled, the table can't be restored, also to a time
# before that. A CQL table can be.
def test_restore_after_disabling_pitr(dynamodb, restorable_location):
    with new_pitr_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        before = time_between_writes(dynamodb)
        wait_until_restorable(table, before)
        update_pitr(table, PointInTimeRecoveryEnabled=False)
        for time_to_restore in [{'UseLatestRestorableTime': True}, {'RestoreDateTime': before}]:
            with pytest.raises(ClientError, match='PointInTimeRecoveryUnavailableException'):
                restore(table, unique_table_name(), **time_to_restore)

# Test that the source can also be given by its ARN.
def test_restore_source_arn(dynamodb, restorable_location):
    with new_pitr_table(dynamodb, **HASH_ONLY_SCHEMA) as table, new_table_name(dynamodb) as target:
        response = table.meta.client.restore_table_to_point_in_time(SourceTableArn=get_table_arn(table),
            TargetTableName=target.name, UseLatestRestorableTime=True)
        assert response['TableDescription']['TableName'] == target.name
        wait_for_restore(target)

# Test that DeleteTable of a table that is being restored aborts the restore,
# and that the same name can immediately be restored again. DynamoDB doesn't
# allow to delete such a table: the user can only wait.
def test_delete_table_being_restored(dynamodb, scylla_only, cql, rest_api, restorable_location):
    with new_pitr_table(dynamodb, **INDEXED_SCHEMA) as table, new_table_name(dynamodb) as target:
        table.put_item(Item={'p': 'p', 'c': 'c'})
        with scylla_inject_error(rest_api, 'pitr_restore_pause'):
            restore(table, target.name, UseLatestRestorableTime=True)
            response = target.meta.client.delete_table(TableName=target.name)
            assert response['TableDescription']['TableStatus'] == 'DELETING'
            with pytest.raises(ClientError, match='ResourceNotFoundException'):
                describe(target)
            assert not keyspace_exists(cql, target)
            assert wait_until_restore_ends(cql, target).status == 'ABORTED'
            restore(table, target.name, UseLatestRestorableTime=True)
        wait_for_restore(target)
        assert restore_row(cql, target).status == 'DONE'
        assert full_scan(target) == [{'p': 'p', 'c': 'c'}]

# Test that DeleteTable also aborts a restore whose data was already restored, but
# whose indexes are still being built.
def test_delete_table_while_building_indexes(dynamodb, scylla_only, cql, rest_api, restorable_location):
    with new_pitr_table(dynamodb, **INDEXED_SCHEMA) as table, new_table_name(dynamodb) as target:
        table.put_item(Item={'p': 'p', 'c': 'c', 'x': 'x', 'y': 'y'})
        with scylla_inject_error(rest_api, 'view_building_worker_pause_build_range_task'):
            restore(table, target.name, UseLatestRestorableTime=True)
            view = f'"alternator_{target.name}"."{target.name}:gsi_x"'
            # Wait until the views, which are created together, exist. The
            # schema tables have them a bit before they can be used.
            deadline = time.monotonic() + 60
            while True:
                with pytest.raises(InvalidRequest) as e:
                    cql.execute(f'SELECT * FROM {view}')
                if 'does not exist' not in str(e.value):
                    break
                assert time.monotonic() < deadline
                time.sleep(0.02)
            # Check that the indexes can't be used yet either.
            for index_name in ['gsi_x', 'lsi_y']:
                with pytest.raises(ClientError, match='ResourceNotFoundException'):
                    target.scan(IndexName=index_name)
            # CQL also can't use them, or drop one of them, which would let the
            # restore end without it.
            for statement in [f'SELECT * FROM {view}', f"ALTER MATERIALIZED VIEW {view} WITH comment = 'x'", f'DROP MATERIALIZED VIEW {view}']:
                with pytest.raises(InvalidRequest, match='being restored'):
                    cql.execute(statement)
            assert describe(target)['TableStatus'] == 'CREATING'
            target.meta.client.delete_table(TableName=target.name)
            assert wait_until_restore_ends(cql, target).status == 'ABORTED'
            assert not keyspace_exists(cql, target)

# Test that the new table doesn't have PITR, even if the administrator enabled it
# for the whole cluster in CQL.
def test_restored_table_disables_continuous_backups(dynamodb, scylla_only, cql, restorable_location):
    with new_pitr_table(dynamodb, **HASH_ONLY_SCHEMA) as table, cluster_option(cql, 'continuous_backup_enabled', True):
        with restored_table(dynamodb, table, UseLatestRestorableTime=True) as restored:
            assert describe_pitr(restored) == {'PointInTimeRecoveryStatus': 'DISABLED'}

# Test that Scylla's own tags are restored, unlike those of the user: they are
# settings that the table needs in order to work as the old one.
def test_restored_system_tags(dynamodb, scylla_only, restorable_location):
    schema = HASH_ONLY_SCHEMA | {'Tags': HASH_ONLY_SCHEMA['Tags'] + [
        {'Key': 'system:write_isolation', 'Value': 'only_rmw_uses_lwt'}, {'Key': 'animal', 'Value': 'dog'}]}
    with new_pitr_table(dynamodb, **schema) as table:
        with restored_table(dynamodb, table, UseLatestRestorableTime=True) as restored:
            tags = restored.meta.client.list_tags_of_resource(ResourceArn=get_table_arn(restored))['Tags']
            assert {tag['Key']: tag['Value'] for tag in tags} == {'system:initial_tablets': '0', 'system:write_isolation': 'only_rmw_uses_lwt'}

# Test that the REST API /storage_service/tablets/restore can also restore an
# Alternator table, with its indexes. In this API, the table's name includes its
# keyspace.
def test_rest_restore(dynamodb, scylla_only, cql, rest_api, restorable_location):
    def rest_restore(source, target, **params):
        return requests.post(f'{rest_api}/storage_service/tablets/restore', params={'keyspace': f'alternator_{target.name}', 'table': target.name,
            'source_keyspace': f'alternator_{source.name}', 'source_table': source.name, 'point_in_time': 'latest', **params})
    with new_pitr_table(dynamodb, **INDEXED_SCHEMA) as table, new_table_name(dynamodb) as target:
        item = {'p': 'p', 'c': 'c', 'x': 'x', 'y': 'y'}
        table.put_item(Item=item)
        for params in [{'keyspace': 'other'}, {'source_keyspace': 'alternator_other'}, {'point_in_time': '1'}, {'table': table.name, 'keyspace': f'alternator_{table.name}'},
                {'table': '.scylla.alternator.x', 'keyspace': 'alternator_.scylla.alternator.x'}]:
            assert rest_restore(table, target, **params).status_code == 400
        rest_restore(table, target).raise_for_status()
        try:
            description = wait_for_restore(target)
            assert {i['IndexName'] for i in description['GlobalSecondaryIndexes']} == {'gsi_x', 'gsi_yx'}
            assert full_scan(target) == [item]
            assert full_scan(target, IndexName='gsi_x', ConsistentRead=False) == [item]
        finally:
            target.meta.client.delete_table(TableName=target.name)

# Test that the CQL statement RESTORE TABLE refuses Alternator tables. It doesn't
# know what else an Alternator table needs.
def test_cql_restore_of_alternator_table(dynamodb, scylla_only, cql, pitr_location):
    with new_test_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        with pytest.raises(Exception, match='RestoreTableToPointInTime'):
            cql.execute(f'RESTORE TABLE "alternator_{table.name}".x FROM TABLE "alternator_{table.name}"."{table.name}"')

#############################################################################
# Tests for ListBackups, DescribeBackup and RestoreTableFromBackup. When a table
# that has PITR is deleted, it gets a backup of type SYSTEM that can restore it
# to its last state. On-demand backups, of type USER, aren't supported yet.
#############################################################################

# A place for backups, for tests that don't restore them, so they aren't slow on
# AWS.
@pytest.fixture(scope='function')
def backup_location(dynamodb, request):
    if not is_aws(dynamodb):
        request.getfixturevalue('pitr_s3_location')

# The system backups of the tables that had this name, from the oldest.
def system_backups(table, **kwargs):
    request = {'TableName': table.name, 'BackupType': 'SYSTEM'} | kwargs
    summaries = []
    while True:
        response = table.meta.client.list_backups(**request)
        summaries += response['BackupSummaries']
        if 'LastEvaluatedBackupArn' not in response:
            return summaries
        # DynamoDB can have fewer backups than the limit, or none, before the
        # last page.
        assert len(response['BackupSummaries']) <= request.get('Limit', 100)
        request['ExclusiveStartBackupArn'] = response['LastEvaluatedBackupArn']

# Creates a table with PITR that has these items, and deletes it. Returns the
# description of the table, and its backup.
def create_and_delete_table(table, items, schema, recovery_period=None):
    previous = len(system_backups(table))
    with existing_table(table, schema):
        update_pitr(table, PointInTimeRecoveryEnabled=True, **({'RecoveryPeriodInDays': recovery_period} if recovery_period else {}))
        wait_until_restorable(table)
        for item in items:
            table.put_item(Item=item)
        description = describe(table)
    deadline = time.monotonic() + 60
    while len(backups := system_backups(table)) == previous:
        assert time.monotonic() < deadline
        time.sleep(0.1)
    return description, backups[-1]

# Creates a table with this name, and at the end deletes it and waits until the
# name can be used again. On AWS, this takes a few seconds.
@contextmanager
def existing_table(table, schema):
    client = table.meta.client
    client.create_table(TableName=table.name, **({'BillingMode': 'PAY_PER_REQUEST'} | schema))
    client.get_waiter('table_exists').wait(TableName=table.name, WaiterConfig={'Delay': 1, 'MaxAttempts': 300})
    yield
    delete_and_wait(table)

def delete_and_wait(table):
    table.meta.client.delete_table(TableName=table.name)
    table.meta.client.get_waiter('table_not_exists').wait(TableName=table.name, WaiterConfig={'Delay': 1, 'MaxAttempts': 300})

# Test what ListBackups and DescribeBackup return about the backup of a deleted
# table, whose retention is the one that the table had.
def test_describe_system_backup(dynamodb, backup_location):
    with new_table_name(dynamodb) as table:
        client = table.meta.client
        before = datetime.now(timezone.utc)
        description, backup = create_and_delete_table(table, [{'p': 'p'}], HASH_ONLY_SCHEMA, recovery_period=7)
        after = datetime.now(timezone.utc)
        # DynamoDB also returns an approximate size of the backup, and the number
        # of items in the table.
        backup.pop('BackupSizeBytes', None)
        created = backup.pop('BackupCreationDateTime')
        assert before - timedelta(seconds=5) < created < after + timedelta(seconds=5)
        expires = backup.pop('BackupExpiryDateTime')
        assert abs(expires - created - timedelta(days=7)) <= timedelta(seconds=2)
        source = {'TableName': table.name, 'TableId': description['TableId'], 'TableArn': description['TableArn']}
        arn = backup['BackupArn']
        details = {'BackupArn': arn, 'BackupName': f'{table.name}$DeletedTableBackup', 'BackupStatus': 'AVAILABLE', 'BackupType': 'SYSTEM'}
        assert backup == source | details
        assert arn.startswith(description['TableArn'] + '/backup/')
        described = client.describe_backup(BackupArn=arn)['BackupDescription']
        described['BackupDetails'].pop('BackupSizeBytes', None)
        assert abs(described['BackupDetails'].pop('BackupExpiryDateTime') - expires) <= timedelta(seconds=2)
        assert described['BackupDetails'] == details | {'BackupCreationDateTime': created}
        for unknown in ['ItemCount', 'TableSizeBytes']:
            described['SourceTableDetails'].pop(unknown, None)
        assert abs(described['SourceTableDetails'].pop('TableCreationDateTime') - description['CreationDateTime']) < timedelta(seconds=1)
        assert described['SourceTableDetails'] == source | {'KeySchema': HASH_ONLY_SCHEMA['KeySchema'],
            'BillingMode': 'PAY_PER_REQUEST', 'ProvisionedThroughput': {'ReadCapacityUnits': 0, 'WriteCapacityUnits': 0}}
        assert described['SourceTableFeatureDetails'] == {}
        # By default, ListBackups returns only backups of type USER.
        for types, expected in [({}, []), ({'BackupType': 'USER'}, []), ({'BackupType': 'AWS_BACKUP'}, []), ({'BackupType': 'ALL'}, [arn]), ({'BackupType': 'SYSTEM'}, [arn])]:
            assert [b['BackupArn'] for b in client.list_backups(TableName=table.name, **types)['BackupSummaries']] == expected
        # Without a table, it returns the backups of all the tables.
        start = {'TimeRangeLowerBound': created.replace(microsecond=0), 'BackupType': 'SYSTEM'}
        assert arn in {b['BackupArn'] for page in client.get_paginator('list_backups').paginate(**start) for b in page['BackupSummaries']}

# Test that DescribeBackup returns the indexes, the billing mode, the stream and
# the TTL setting that the table had just before it was deleted.
def test_describe_system_backup_features(dynamodb, backup_location):
    def throughput(units):
        return {'ReadCapacityUnits': units, 'WriteCapacityUnits': units + 1}
    schema = INDEXED_SCHEMA | {'BillingMode': 'PROVISIONED', 'ProvisionedThroughput': throughput(1),
        'GlobalSecondaryIndexes': [i | {'ProvisionedThroughput': throughput(2)} for i in INDEXED_SCHEMA['GlobalSecondaryIndexes']]}
    with new_table_name(dynamodb) as table:
        client = table.meta.client
        client.create_table(TableName=table.name, **schema)
        client.get_waiter('table_exists').wait(TableName=table.name)
        update_pitr(table, PointInTimeRecoveryEnabled=True)
        wait_until_restorable(table)
        client.update_table(TableName=table.name, GlobalSecondaryIndexUpdates=[{'Delete': {'IndexName': 'gsi_yx'}}])
        wait_for_indexes(table, {'gsi_x', 'lsi_y'})
        client.update_time_to_live(TableName=table.name, TimeToLiveSpecification={'AttributeName': 'expiration', 'Enabled': True})
        stream = {'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'}
        client.update_table(TableName=table.name, StreamSpecification=stream)
        deadline = time.monotonic() + 60
        while describe(table)['TableStatus'] != 'ACTIVE' or client.describe_time_to_live(TableName=table.name)['TimeToLiveDescription']['TimeToLiveStatus'] != 'ENABLED':
            assert time.monotonic() < deadline
            time.sleep(0.5)
        delete_and_wait(table)
        [backup] = system_backups(table)
        description = client.describe_backup(BackupArn=backup['BackupArn'])['BackupDescription']
        assert description['SourceTableDetails']['BillingMode'] == 'PROVISIONED'
        assert description['SourceTableDetails']['ProvisionedThroughput'] == throughput(1)
        assert description['SourceTableDetails']['KeySchema'] == INDEXED_SCHEMA['KeySchema']
        assert description['SourceTableFeatureDetails'] == {
            'GlobalSecondaryIndexes': [index('gsi_x', 'x') | {'ProvisionedThroughput': throughput(2)}],
            'LocalSecondaryIndexes': INDEXED_SCHEMA['LocalSecondaryIndexes'],
            'StreamDescription': stream,
            'TimeToLiveDescription': {'TimeToLiveStatus': 'ENABLED', 'AttributeName': 'expiration'},
        }

# The same for vector indexes.
def test_describe_system_backup_vector_indexes(dynamodb, need_vector_index_override, backup_location):
    with new_table_name(dynamodb) as table:
        _, backup = create_and_delete_table(table, [], VECTOR_SCHEMA)
        features = table.meta.client.describe_backup(BackupArn=backup['BackupArn'])['BackupDescription']['SourceTableFeatureDetails']
        assert list(features) == ['VectorIndexes']
        assert {i['IndexName']: i for i in features['VectorIndexes']} == {'vind': VIND, 'wind': WIND}

# Test the parameters of ListBackups that choose which backups to return. Each
# time that a table of the same name is deleted there is another backup, and
# backups don't disappear when a new table is created.
def test_list_system_backups(dynamodb, backup_location):
    with new_table_name(dynamodb) as table:
        backups = [create_and_delete_table(table, [], HASH_ONLY_SCHEMA)[1] for _ in range(3)]
        arns = [b['BackupArn'] for b in backups]
        assert len(set(arns)) == 3
        def listed(**kwargs):
            return [b['BackupArn'] for b in system_backups(table, **kwargs)]
        with existing_table(table, HASH_ONLY_SCHEMA):
            assert listed() == arns
        for limit in [1, 2, 3, 100]:
            assert listed(Limit=limit) == arns
        for i, arn in enumerate(arns):
            assert listed(ExclusiveStartBackupArn=arn) == arns[i+1:]
        # Both bounds are inclusive. This needs exact times, like restore().
        def bounded(**bounds):
            return [b['BackupArn'] for b in with_exact_times(table.meta.client, 'ListBackups', {'TableName': table.name, 'BackupType': 'SYSTEM'} | bounds)['BackupSummaries']]
        times = [b['BackupCreationDateTime'] for b in backups]
        for i, t in enumerate(times):
            assert bounded(TimeRangeLowerBound=t) == arns[i:]
            assert bounded(TimeRangeUpperBound=t) == arns[:i+1]
            assert bounded(TimeRangeLowerBound=t, TimeRangeUpperBound=t) == [arns[i]]
        assert bounded(TimeRangeLowerBound=times[2] + timedelta(milliseconds=1)) == []
        assert bounded(TimeRangeUpperBound=times[0] - timedelta(milliseconds=1)) == []
        # Without a table, these backups may be mixed with those of other tables,
        # but they have the same order.
        pages = table.meta.client.get_paginator('list_backups').paginate(BackupType='SYSTEM', Limit=1,
            TimeRangeLowerBound=times[0].replace(microsecond=0))
        assert [b['BackupArn'] for page in pages for b in page['BackupSummaries'] if b['TableName'] == table.name] == arns

# Test that only a table that has PITR when it is deleted gets a backup.
def test_no_system_backup_without_pitr(dynamodb, backup_location):
    with new_table_name(dynamodb) as table:
        with existing_table(table, HASH_ONLY_SCHEMA):
            assert system_backups(table) == []
        assert system_backups(table) == []
        with existing_table(table, HASH_ONLY_SCHEMA):
            update_pitr(table, PointInTimeRecoveryEnabled=True)
            wait_until_restorable(table)
            # There is no such backup before the table is deleted.
            assert system_backups(table) == []
            update_pitr(table, PointInTimeRecoveryEnabled=False)
        assert system_backups(table) == []

# Test the errors of ListBackups, DescribeBackup and RestoreTableFromBackup for
# wrong parameters. They don't need any backup.
def test_backups_bad_parameters(dynamodb, test_table_s):
    client = dynamodb.meta.client
    target = {'TargetTableName': unique_table_name()}
    bad_arn = get_table_arn(test_table_s) + '/backup/'
    no_backup = {'BackupArn': bad_arn + '01798364042406-00000000'}
    for operation, request, error in [
            (client.list_backups, {'BackupType': 'DOG'}, 'ValidationException'),
            (client.list_backups, {'Limit': 0}, 'ValidationException'),
            (client.list_backups, {'Limit': 101}, 'ValidationException'),
            (client.list_backups, {'Limit': 'x'}, 'SerializationException'),
            (client.list_backups, {'TableName': 'a$b'}, 'ValidationException'),
            (client.list_backups, {'TableName': 'a'}, 'ValidationException'),
            (client.list_backups, {'TimeRangeLowerBound': 1700000001, 'TimeRangeUpperBound': 1700000000}, 'ValidationException'),
            (client.list_backups, {'ExclusiveStartBackupArn': 'dog'}, 'ValidationException'),
            (client.list_backups, {'ExclusiveStartBackupArn': bad_arn + 'dog'}, 'ValidationException'),
            (client.describe_backup, no_backup, 'BackupNotFoundException'),
            (client.restore_table_from_backup, target | no_backup, 'BackupNotFoundException'),
            (client.restore_table_from_backup, no_backup, 'ValidationException'),
            (client.restore_table_from_backup, no_backup | {'TargetTableName': 'a$b'}, 'ValidationException')]:
        with pytest.raises(ClientError, match=error):
            operation(**request)
    for arn in ['', 'dog', get_table_arn(test_table_s), bad_arn, bad_arn + 'dog', bad_arn + '01798364042406', bad_arn + '1798364042406-00000000',
                bad_arn + '01798364042406-0000', get_table_arn(test_table_s) + 'x' * 70000 + '/backup/01798364042406-00000000']:
        for operation, request in [(client.describe_backup, {}), (client.restore_table_from_backup, target)]:
            with pytest.raises(ClientError, match='ValidationException'):
                operation(BackupArn=arn, **request)
    # A table that doesn't exist, and never did, has no backups.
    assert client.list_backups(TableName=unique_table_name(), BackupType='SYSTEM')['BackupSummaries'] == []

# Scylla's ARN of a backup has the microsecond when the table was deleted. Test
# that each backup has only one ARN: others that mean the same are refused.
def test_backup_arn_is_unique(dynamodb, scylla_only, pitr_location):
    with new_table_name(dynamodb) as table:
        arn = create_and_delete_table(table, [], HASH_ONLY_SCHEMA)[1]['BackupArn']
        client = table.meta.client
        assert client.describe_backup(BackupArn=arn)
        prefix, milliseconds, microseconds = re.fullmatch('(.*/)([0-9]{14})-([0-9]{8})', arn).groups()
        for other in [f'{prefix}{int(milliseconds) - 1:014}-{int(microseconds) + 1000:08}', arn.replace(':alternator_', ':alternator_x', 1)]:
            with pytest.raises(ClientError, match='ValidationException'):
                client.describe_backup(BackupArn=other)

# Test that a deleted table can be restored from its system backup, also under
# its own name, but not when a new table has this name. The new table has the
# items and the indexes that the table had when it was deleted, but not its tags.
# As in RestoreTableToPointInTime, the indexes and the billing mode can be
# changed.
def test_restore_table_from_backup(dynamodb, optional_rest_api, restorable_location):
    items = [{'p': 'p', 'c': str(i), 'x': 'x', 'y': 'y'} for i in range(3)]
    with new_table_name(dynamodb) as table, new_table_name(dynamodb) as target:
        client = table.meta.client
        description, backup = create_and_delete_table(table, items, INDEXED_SCHEMA | {'Tags': INDEXED_SCHEMA['Tags'] + [{'Key': 'animal', 'Value': 'dog'}]})
        arn = backup['BackupArn']
        def restore_from_backup(name, **kwargs):
            return client.restore_table_from_backup(BackupArn=arn, TargetTableName=name, **kwargs)['TableDescription']
        with existing_table(table, HASH_ONLY_SCHEMA):
            with pytest.raises(ClientError, match='TableAlreadyExistsException'):
                restore_from_backup(table.name)
        for restored, overrides, expected in [
                (table, {}, {'gsi_x', 'gsi_yx', 'lsi_y'}),
                (target, {'GlobalSecondaryIndexOverride': [index('gsi_z', 'x')], 'LocalSecondaryIndexOverride': [], 'BillingModeOverride': 'PAY_PER_REQUEST'}, {'gsi_z'})]:
            with paused_restores(dynamodb, optional_rest_api):
                for d in [restore_from_backup(restored.name, **overrides), describe(restored)]:
                    assert d['TableStatus'] == 'CREATING'
                    assert d['RestoreSummary'] == {'SourceBackupArn': arn, 'SourceTableArn': description['TableArn'],
                        'RestoreDateTime': backup['BackupCreationDateTime'], 'RestoreInProgress': True}
                with pytest.raises(ClientError, match='TableInUseException'):
                    restore_from_backup(restored.name)
            new_description = wait_for_restore(restored)
            assert 'RestoreSummary' not in new_description
            assert new_description['TableId'] != description['TableId']
            assert index_names(restored) == expected
            assert multiset(full_scan(restored)) == multiset(items)
            for name in expected - {'lsi_y'}:
                assert multiset(full_scan(restored, IndexName=name, ConsistentRead=False)) == multiset(items)
            tags = client.list_tags_of_resource(ResourceArn=new_description['TableArn'])['Tags']
            assert 'animal' not in {tag['Key'] for tag in tags}
            assert describe_pitr(restored)['PointInTimeRecoveryStatus'] == 'DISABLED'
            # The backup can be used again.
            assert arn in {b['BackupArn'] for b in system_backups(table)}

# The names of tables and indexes can have the characters '.' and '-', which CQL
# refuses. Test that such a table can be restored with such indexes, both while
# it exists and after it was deleted. Check that the indexes have the data, and
# follow writes to the new table: a new item, changes of the indexed attributes of
# items that were restored, and a deletion.
def test_restore_names_with_special_characters(dynamodb, restorable_location):
    schema = INDEXED_SCHEMA | {
        'GlobalSecondaryIndexes': [index('by-x', 'x'), index('by.c-y', 'c', 'y')],
        'LocalSecondaryIndexes': [index('by-p.y', 'p', 'y')],
    }
    items = [{'p': 'p', 'c': str(i), 'x': f'x{i % 2}', 'y': f'y{i}', 'z': i} for i in range(4)]
    with new_table_name(dynamodb, '.a-b') as source, new_table_name(dynamodb, '-c.d') as target:
        client = source.meta.client
        def check(restored):
            wait_for_restore(restored)
            assert index_names(restored) == {'by-x', 'by.c-y', 'by-p.y'}
            # Each index, with its keys.
            indexes = {'by-x': ['x'], 'by.c-y': ['c', 'y'], 'by-p.y': ['p', 'y']}
            expected = {item['c']: dict(item) for item in items}
            # Scans and queries each index, also for values that were replaced.
            def check_indexes():
                assert multiset(full_scan(restored)) == multiset(list(expected.values()))
                for name, keys in indexes.items():
                    consistent = name == 'by-p.y'
                    in_index = [item for item in expected.values() if all(key in item for key in keys)]
                    # A GSI is updated a moment after the table.
                    deadline = time.monotonic() + 60
                    while (found := multiset(full_scan(restored, IndexName=name, ConsistentRead=consistent))) != multiset(in_index):
                        assert not consistent and time.monotonic() < deadline, (name, found)
                        time.sleep(0.05)
                    for values in {tuple(item[key] for key in keys) for item in items + in_index}:
                        conditions = {key: {'AttributeValueList': [value], 'ComparisonOperator': 'EQ'} for key, value in zip(keys, values)}
                        assert multiset(full_query(restored, IndexName=name, ConsistentRead=consistent, KeyConditions=conditions)) == \
                            multiset([item for item in in_index if tuple(item[key] for key in keys) == values])
            check_indexes()
            expected['new'] = {'p': 'p', 'c': 'new', 'x': 'x1', 'y': 'new'}
            restored.put_item(Item=expected['new'])
            check_indexes()
            expected['0'] |= {'x': 'x1', 'y': 'changed'}
            restored.update_item(Key={'p': 'p', 'c': '0'}, UpdateExpression='SET x = :x, y = :y', ExpressionAttributeValues={':x': 'x1', ':y': 'changed'})
            check_indexes()
            # Without this attribute, the item isn't in two of the indexes.
            del expected['1']['y']
            restored.update_item(Key={'p': 'p', 'c': '1'}, UpdateExpression='REMOVE y')
            check_indexes()
            del expected['2']
            restored.delete_item(Key={'p': 'p', 'c': '2'})
            check_indexes()
        with existing_table(source, schema):
            update_pitr(source, PointInTimeRecoveryEnabled=True)
            wait_until_restorable(source)
            for item in items:
                source.put_item(Item=item)
            t = time_between_writes(dynamodb)
            wait_until_restorable(source, t)
            restore(source, target.name, RestoreDateTime=t)
            check(target)
        deadline = time.monotonic() + 60
        while not (backups := system_backups(source)):
            assert time.monotonic() < deadline
            time.sleep(0.1)
        client.restore_table_from_backup(BackupArn=backups[0]['BackupArn'], TargetTableName=source.name)
        check(source)

# Test that if several tables with the same name were deleted, each one can be
# restored from its own backup, also when there is another table with this name.
def test_restore_from_backup_recreated_table(dynamodb, restorable_location):
    with new_table_name(dynamodb) as table:
        backups = [create_and_delete_table(table, [item], schema)[1] for item, schema in [
            ({'p': 'p', 'old': 1}, HASH_ONLY_SCHEMA), ({'p': 'p', 'c': 'c', 'x': 'x', 'y': 'y'}, INDEXED_SCHEMA)]]
        with existing_table(table, HASH_ONLY_SCHEMA):
            update_pitr(table, PointInTimeRecoveryEnabled=True)
            wait_until_restorable(table)
            table.put_item(Item={'p': 'p', 'new': 1})
            for backup, expected in zip(backups, [{'p': 'p', 'old': 1}, {'p': 'p', 'c': 'c', 'x': 'x', 'y': 'y'}]):
                with new_table_name(dynamodb) as target:
                    table.meta.client.restore_table_from_backup(BackupArn=backup['BackupArn'], TargetTableName=target.name)
                    wait_for_restore(target)
                    assert full_scan(target) == [expected]
