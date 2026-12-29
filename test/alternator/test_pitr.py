# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for point-in-time recovery (PITR) of a table, which the DynamoDB API also
# calls continuous backups.

import json
import os
import time
import uuid
from contextlib import contextmanager

import boto3
import pytest
import requests
from botocore.exceptions import ClientError

from test.pylib.skip_types import skip_env
from .util import is_aws, new_test_table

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
# the range of times it can be restored to.
@pytest.mark.xfail(reason='Restorable times not reported yet - issue #5063')
def test_describe_continuous_backups_restorable_times(dynamodb, pitr_location):
    with new_test_table(dynamodb, **HASH_ONLY_SCHEMA) as table:
        update_pitr(table, PointInTimeRecoveryEnabled=True)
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
