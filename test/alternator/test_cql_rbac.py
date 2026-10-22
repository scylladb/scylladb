# Copyright 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for how CQL's Role-Based Access Control (RBAC) commands - CREATE ROLE,
# GRANT, REVOKE, etc., can be used on Alternator for authentication and for
# authorization. For example if the low-level name of an Alternator table "x"
# is alternator_x.x, and a certain user is not granted permission to "modify"
# keyspace alternator_x, Alternator write requests (PutItem, UpdateItem,
# DeleteItem, BatchWriteItem) by that user will be denied.
#
# Because this file is all about testing the Scylla-only CQL-based RBAC,
# all tests in this file are skipped when running against Amazon DynamoDB.

import pytest
import boto3
from botocore.exceptions import ClientError
import time
from contextlib import contextmanager

import re

from test.pylib.skip_types import skip_env
from .util import new_role, new_dynamodb, unique_table_name, random_string, new_test_table, get_cert, get_table_arn, scylla_inject_error
from .test_gsi_updatetable import wait_for_gsi, wait_for_gsi_gone
from .test_gsi import assert_index_query
from .test_streams import wait_for_active_stream
from test.alternator.test_vector import needs_vector_store, wait_for_vector_index_active, table_vs, vector_store_configured, VECTOR_STORE_TIMEOUT, need_vector_search_in_botocore, need_tablets_for_vector_search
from .test_export import unknown_export_id

@contextmanager
def new_dynamodb_streams(dynamodb, role, key):
    if get_cert(dynamodb):
        skip_env("new_dynamodb_streams() authenticates using SigV4 role/key pairs, which are not supported under mTLS")
    url = dynamodb.meta.client._endpoint.host
    config = dynamodb.meta.client._client_config
    region_name = dynamodb.meta.client.meta.region_name
    verify = not url.startswith('https')
    ret = boto3.client('dynamodbstreams', endpoint_url=url, verify=verify,
        aws_access_key_id=role, aws_secret_access_key=key,
        region_name=region_name, config=config)
    try:
        yield ret
    finally:
        ret.close()

# A basic test for creating a new role. The ListTables operation is allowed
# to any role, so it should work in the new role when given the right password
# and fail with the wrong password.
def test_new_role(dynamodb, cql):
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            # ListTables should not fail (we don't care what is the result)
            d.meta.client.list_tables()
        # Trying to use the wrong key for the new role should fail to perform
        # any request. The new_dynamodb() function can't detect the error,
        # it is detected when attempting to perform a request with it.
        with new_dynamodb(dynamodb, role, 'wrongkey') as d:
            with pytest.raises(ClientError, match='UnrecognizedClientException'):
                d.meta.client.list_tables()

# A role without "login" permissions cannot be used to authenticate requests.
# Reproduces #19735.
def test_login_false(dynamodb, cql):
    with new_role(cql, login=False) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            with pytest.raises(ClientError, match='UnrecognizedClientException.*login=false'):
                d.meta.client.list_tables()

# Quote an identifier if it needs to be double-quoted in CQL. Quoting is
# *not* needed if the identifier matches [a-z][a-z0-9_]*, otherwise it does.
# double-quotes ('"') in the string are doubled.
def maybe_quote(identifier):
    if re.match('^[a-z][a-z0-9_]*$', identifier):
        return identifier
    return '"' + identifier.replace('"', '""') + '"'

# Currently, some time may pass after calling GRANT or REVOKE until this
# change actually takes affect: There can be group0 delays as well as caching
# of the permissions up to permissions_validity_in_ms milliseconds.
# This is why we need authorized() and unauthorized() in tests below - these
# functions will retry the operation until it's authorized or not authorized.
# To make tests fast, the permissions_validity_in_ms parameter should
# be configured (e.g. test/cqlpy/run.py) to be as low as possible.
# But these tests should handle any configured value, as authorized() and
# unauthorized() use exponential backoff until a long timeout.
#
# However, note that the long timeout means that a *failing* test will take
# a long time. This is a big problem for xfailing tests, so those should
# explicitly set a low timeout.
def authorized(fun, timeout=10):
    deadline = time.time() + timeout
    sleep = 0.001
    while time.time() < deadline:
        try:
            return fun()
        except ClientError as e:
            if e.response['Error']['Code'] != 'AccessDeniedException':
                raise
            time.sleep(sleep)
            sleep *= 1.5
    return fun()

def unauthorized(fun, timeout=10):
    deadline = time.time() + timeout
    sleep = 0.001
    while time.time() < deadline:
        try:
            fun()
            time.sleep(sleep)
            sleep *= 1.5
        except ClientError as e:
            if e.response['Error']['Code'] == 'AccessDeniedException':
                return
            raise
    try:
        fun()
        pytest.fail(f'No AccessDeniedException until timeout of {timeout}')
    except ClientError as e:
        if e.response['Error']['Code'] == 'AccessDeniedException':
            return
        raise

# Convenience context manager for temporarily GRANTing some permission and
# then revoking it.
@contextmanager
def temporary_grant(cql, permission, resource, role):
    role = maybe_quote(role)
    cql.execute(f"GRANT {permission} ON {resource} TO {role}")
    try:
        yield
    finally:
        cql.execute(f"REVOKE {permission} ON {resource} FROM {role}")

@contextmanager
def temporary_grant_role(cql, role_src, role_dst):
    role_src = maybe_quote(role_src)
    role_dst = maybe_quote(role_dst)
    cql.execute(f"GRANT {role_src} TO {role_dst}")
    try:
        yield
    finally:
        cql.execute(f"REVOKE {role_src} FROM {role_dst}")

# Convenience function for getting the full CQL table name (ksname.cfname)
# for the given Alternator table. This uses our insider knowledge that
# table named "x" is stored in keyspace called "alternator_x", and if we
# ever change this we'll need to change this function too.
def cql_table_name(tab):
    return maybe_quote('alternator_' + tab.name) + '.' + maybe_quote(tab.name)

def cql_gsi_name(tab, gsi):
    return maybe_quote('alternator_' + tab.name) + '.' + maybe_quote(tab.name + ":" + gsi)

def cql_cdclog_name(tab):
    return maybe_quote('alternator_' + tab.name) + '.' + maybe_quote(tab.name + "_scylla_cdc_log")

def cql_keyspace_name(tab):
    return maybe_quote('alternator_' + tab.name)

# Test GetItem's support of permissions.
# A fresh new role has no permissions to read a table, and we can allow it
# by granting a "SELECT" permission on the specific table, keyspace, or all
# keyspaces, or by assigning another role with these permissions to the given
# role.
# Because the GetItem test is the first, we check in this case all these
# cases like role inheritence. Once we know role inheritence works, the
# following tests for other DynamoDB API operations will not need to repeat
# them again and again.
def test_rbac_getitem(dynamodb, cql, test_table_s):
    p = random_string()
    v = random_string()
    item = {'p': p, 'v': v}
    test_table_s.put_item(Item=item)
    # Sanity check: we can read the item we just wrote using the superuser
    # role.
    assert item == test_table_s.get_item(Key={'p': p}, ConsistentRead=True)['Item']
    # If we now create a fresh new role, it can't read the item:
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table_s.name)
            unauthorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True))
            # If we now add the permissions to read this table, GetItem
            # will work:
            with temporary_grant(cql, 'SELECT', cql_table_name(tab), role):
                assert item == authorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True)['Item'])
            # After revoking the temporary permission grant, we get access
            # denied again:
            unauthorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True))
            # Check that granting permissions to the entire keyspace also works:
            with temporary_grant(cql, 'SELECT', 'KEYSPACE ' + cql_keyspace_name(tab), role):
                assert item == authorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True)['Item'])
            unauthorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True))
            # check that granting permissions to all keyspaces also works:
            with temporary_grant(cql, 'SELECT', 'ALL KEYSPACES', role):
                assert item == authorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True)['Item'])
            unauthorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True))
            # Test an inherited role: Create a second role, give that
            # second role permission to read this table, give the first
            # role the permissions of the second role - and see that the
            # first role can read the table.
            with new_role(cql, login=False) as (role2, _):
                with temporary_grant(cql, 'SELECT', cql_table_name(tab), role2):
                    with temporary_grant_role(cql, role2, role):
                        assert item == authorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True)['Item'])
            unauthorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True))

# Test PutItem's support of permissions.
# PutItem, and other data-modifying operations (DeleteItem, UpdateItem, etc.)
# usually only write, and require the "MODIFY" permission to do that.
# But these operations can also be asked to read old values from the table
# by using ReturnValues=ALL_OLD, so we have a separate test for this case
# (checking which permissions it requires) below.
def test_rbac_putitem_write(dynamodb, cql, test_table_s):
    p = random_string()
    # In a new role without permissions, we can't write an item:
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table_s.name)
            v = random_string()
            unauthorized(lambda: tab.put_item(Item={'p': p, 'v': v}))
            # If we now add the permissions to MODIFY this table, PutItem
            # will work:
            with temporary_grant(cql, 'MODIFY', cql_table_name(tab), role):
                v = random_string()
                authorized(lambda: tab.put_item(Item={'p': p, 'v': v}))
                # Let's verify that put_item not only didn't fail, it actually
                # did the right thing. This check is quite redundant - we
                # already know from many other tests that if we have
                # permission to do PutItem, it works correctly. So let's
                # check it just once here but not do it again in other
                # tests for other operations below.
                # We don't yet have permissions to read the item back:
                unauthorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True))
                # Let's also add SELECT permissions to read the item back:
                with temporary_grant(cql, 'SELECT', cql_table_name(tab), role):
                    assert {'p': p, 'v': v} == authorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True)['Item'])
            # After revoking the temporary permission grant of MODIFY, we get
            # access denied again on PutItem:
            unauthorized(lambda: tab.put_item(Item={'p': p, 'v': v}))

# As explained above, this test confirms that even when PutItem *reads*
# an item (by using ReturnValues=ALL_OLD), it still requires only the MODIFY
# permission and not SELECT.
def test_rbac_putitem_read(dynamodb, cql, test_table_s):
    p = random_string()
    v1 = random_string()
    test_table_s.put_item(Item={'p': p, 'v': v1})
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table_s.name)
            v2 = random_string()
            unauthorized(lambda: tab.put_item(Item={'p': p, 'v': v2}))
            # With just the MODIFY permission, not SELECT permission, we
            # can PutItem with ReturnValues=ALL_OLD and read the item:
            with temporary_grant(cql, 'MODIFY', cql_table_name(tab), role):
                ret = authorized(lambda: tab.put_item(Item={'p': p, 'v': v2}, ReturnValues='ALL_OLD'))
                assert ret['Attributes'] == {'p': p, 'v': v1}
    assert {'p': p, 'v': v2} == authorized(lambda: test_table_s.get_item(Key={'p': p}, ConsistentRead=True)['Item'])

# Test DeleteItem's support of permissions.
# As PutItem above, DeleteItem requires the "MODIFY" permission, both for
# its usual write-only operation and also for ReturnValues=ALL_OLD
def test_rbac_deleteitem_write(dynamodb, cql, test_table_s):
    p = random_string()
    v = random_string()
    test_table_s.put_item(Item={'p': p, 'v': v})
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table_s.name)
            unauthorized(lambda: tab.delete_item(Key={'p': p}))
            with temporary_grant(cql, 'MODIFY', cql_table_name(tab), role):
                authorized(lambda: tab.delete_item(Key={'p': p}))
    assert not 'Item' in test_table_s.get_item(Key={'p': p}, ConsistentRead=True)

def test_rbac_deleteitem_read(dynamodb, cql, test_table_s):
    p = random_string()
    v = random_string()
    test_table_s.put_item(Item={'p': p, 'v': v})
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table_s.name)
            unauthorized(lambda: tab.delete_item(Key={'p': p}))
            # With just the MODIFY permission, not SELECT permission, we
            # can DeleteItem with ReturnValues=ALL_OLD and read the item:
            with temporary_grant(cql, 'MODIFY', cql_table_name(tab), role):
                ret = authorized(lambda: tab.delete_item(Key={'p': p}, ReturnValues='ALL_OLD'))
                assert ret['Attributes'] == {'p': p, 'v': v}
    assert not 'Item' in test_table_s.get_item(Key={'p': p}, ConsistentRead=True)

# Test UpdateItem's support of permissions.
# As PutItem above, UpdateItem requires the "MODIFY" permission, both for
# its usual write-only operation and also read-modify-write and even for
# ReturnValues=ALL_OLD.
def test_rbac_updateitem_write(dynamodb, cql, test_table_s):
    p = random_string()
    v = random_string()
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table_s.name)
            unauthorized(lambda: tab.update_item(Key={'p': p},
                UpdateExpression='SET v = :val',
                ExpressionAttributeValues={':val': v}))
            with temporary_grant(cql, 'MODIFY', cql_table_name(tab), role):
                authorized(lambda: tab.update_item(Key={'p': p},
                    UpdateExpression='SET v = :val',
                    ExpressionAttributeValues={':val': v}))
    assert {'p': p, 'v': v} == test_table_s.get_item(Key={'p': p}, ConsistentRead=True)['Item']

def test_rbac_updateitem_read(dynamodb, cql, test_table_s):
    p = random_string()
    v1 = random_string()
    test_table_s.put_item(Item={'p': p, 'v': v1})
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table_s.name)
            v2 = 42
            unauthorized(lambda: tab.update_item(Key={'p': p},
                UpdateExpression='SET v = :val',
                ExpressionAttributeValues={':val': v2},
                ReturnValues='ALL_OLD'))
            # With just the MODIFY permission, not SELECT permission, we
            # can UpdateItem with ReturnValues=ALL_OLD and read the item:
            with temporary_grant(cql, 'MODIFY', cql_table_name(tab), role):
                ret = authorized(lambda: tab.update_item(Key={'p': p},
                    UpdateExpression='SET v = :val',
                    ExpressionAttributeValues={':val': v2},
                    ReturnValues='ALL_OLD'))
                assert ret['Attributes'] == {'p': p, 'v': v1}
                # Just MODIFY permission, not SELECT permission, also allows
                # us to do a read-modify-write expression:
                authorized(lambda: tab.update_item(Key={'p': p},
                    UpdateExpression='SET v =  v + :val',
                    ExpressionAttributeValues={':val': 1}))
    assert {'p': p, 'v': v2 + 1} == test_table_s.get_item(Key={'p': p}, ConsistentRead=True)['Item']

# Test Query's support of permissions - the "SELECT" permission is needed.
def test_rbac_query(dynamodb, cql, test_table):
    p = random_string()
    c = random_string()
    item = {'p': p, 'c': c}
    test_table.put_item(Item=item)
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table.name)
            # Without SELECT permissions, the Query will fail:
            unauthorized(lambda: tab.query(ConsistentRead=True,
                KeyConditions={'p': {'AttributeValueList': [p], 'ComparisonOperator': 'EQ'}}))
            # Adding SELECT permissions, the Query will succeed:
            with temporary_grant(cql, 'SELECT', cql_table_name(tab), role):
                assert [item] == authorized(lambda: tab.query(ConsistentRead=True,
                        KeyConditions={'p': {'AttributeValueList': [p], 'ComparisonOperator': 'EQ'}})['Items'])

# When reading with Query (or Scan), the IndexName option can ask to read
# from a view (GSI or LSI) instead of from the base table. We decided that
# the base table and each individual view can have *separate* permissions,
# so granting SELECT permission on the base table does not allow reading
# a view, and vice versa. This test verifies this.
# Note that if a table is created *by* a role, the auto-grant feature
# (tested below) ensures that this role can read the base and all views.
# So here the table is not created by the role - but rather by the superuser,
# and the permissions are granted explicitly to the role on a specific table.
def test_rbac_query_separate_index_permissions(dynamodb, cql):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [
                    { 'AttributeName': 'p', 'AttributeType': 'S' },
                    { 'AttributeName': 'x', 'AttributeType': 'S' } ],
        'GlobalSecondaryIndexes': [
            {   'IndexName': 'hello',
                'KeySchema': [
                    { 'AttributeName': 'x', 'KeyType': 'HASH' },
                ],
                'Projection': { 'ProjectionType': 'ALL' }
            } ]
    }
    with new_test_table(dynamodb, **schema) as table:
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                tab = d.Table(table.name)
                # Without extra permissions, the new role can read neither
                # the base table nore the view:
                unauthorized(lambda: tab.query(KeyConditions={'p': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))
                unauthorized(lambda: tab.query(IndexName='hello', KeyConditions={'x': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))
                # Granting permissions on the base table we can read the
                # base table but NOT the view:
                with temporary_grant(cql, 'SELECT', cql_table_name(tab), role):
                    authorized(lambda: tab.query(KeyConditions={'p': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))
                    unauthorized(lambda: tab.query(IndexName='hello', KeyConditions={'x': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))
                # Granting permissions on the GSI we can read the GSI but not
                # the base table:
                with temporary_grant(cql, 'SELECT', cql_gsi_name(tab, 'hello'), role):
                    unauthorized(lambda: tab.query(KeyConditions={'p': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))
                    authorized(lambda: tab.query(IndexName='hello', KeyConditions={'x': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))

# Test Scan's support of permissions - the "SELECT" permission is needed.
def test_rbac_scan(dynamodb, cql, test_table):
    # We will Scan an existing (empty or not empty) table with Limit=1
    # just to check if Scan is`allowed or not - we won't check the results'
    # correctness - there are plenty of other tests for that.
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table.name)
            # Without SELECT permissions, the Scan will fail:
            unauthorized(lambda: tab.scan(ConsistentRead=True, Limit=1))
            # Adding SELECT permissions, the Scan will succeed:
            with temporary_grant(cql, 'SELECT', cql_table_name(tab), role):
                authorized(lambda: tab.scan(ConsistentRead=True, Limit=1))

# Test DeleteTable's permissions checks. The DeleteTable operation requires
# a DROP permission on the specific table (or on something which contains it -
# the keyspace or ALL KEYSPACES).
def test_rbac_deletetable(dynamodb, cql):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [ { 'AttributeName': 'p', 'AttributeType': 'S' }]
    }
    with new_test_table(dynamodb, **schema) as table:
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                tab = d.Table(table.name)
                # Without DROP permissions, DeleteTable won't work:
                unauthorized(lambda: tab.delete())
                # Adding the DROP permissions on this specific table, it
                # can be deleted. We could also add the permissions on the
                # keyspace, on ALL KEYSPACES, or on an inherited role, but
                # we already have other tests above for this kind of
                # inheritence so don't need to test it again for DeleteTable.
                with temporary_grant(cql, 'DROP', cql_table_name(tab), role):
                    tabname = tab.name
                    authorized(lambda: tab.delete())
                    # officially, the DynamoDB API requires waiting for
                    # delete to be done, although it's not currently
                    # necessary in Alternator.
                    tab.meta.client.get_waiter('table_not_exists').wait(TableName=tabname)
                    # When we'll go out of scope on temporary_grant() and
                    # new_test_table(), they expect the table to exist and
                    # complain that it doesn't. So let's recreate the table,
                    # using our original, super-user, role.
                    table = dynamodb.create_table(TableName=tabname,
                        BillingMode='PAY_PER_REQUEST', **schema)
                    table.meta.client.get_waiter('table_exists').wait(TableName=tabname)

@contextmanager
def new_named_table(dynamodb, tabname, **kwargs):
    table = authorized(lambda: dynamodb.create_table(TableName=tabname,
                BillingMode='PAY_PER_REQUEST', **kwargs))
    table.meta.client.get_waiter('table_exists').wait(TableName=tabname)
    try:
        yield table
    finally:
        table.delete()

def new_named_table_unauthorized(dynamodb, tabname, **kwargs):
    try:
        unauthorized(lambda: dynamodb.create_table(TableName=tabname,
                BillingMode='PAY_PER_REQUEST', **kwargs))
    except:
        # Oops, if the table creation *was* authorized, delete the
        # table 
        dynamodb.meta.client.get_waiter('table_exists').wait(TableName=tabname)
        dynamodb.meta.client.delete_table(TableName=tabname)
        raise


# When a role is allowed to CreateTable, the role is automatically granted
# permissions to use the new table (and all its materialized views), and
# to eventually delete them. However, when the table and views are finally
# deleted, we need to remove those grants - we don't want them to stay in the
# permissions table and if later a _second_ role creates a table with
# the same name, the first role will still have access to it!
# The following test creates this scenario with two roles, and confirms that
# DeleteTable revokes the permissions from the table.
def test_rbac_deletetable_autorevoke(dynamodb, cql):
    # An example table schema, with a GSI to allow us to also test the
    # permissions on the view.
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [
                    { 'AttributeName': 'p', 'AttributeType': 'S' },
                    { 'AttributeName': 'x', 'AttributeType': 'S' } ],
        'GlobalSecondaryIndexes': [
            {   'IndexName': 'hello',
                'KeySchema': [
                    { 'AttributeName': 'x', 'KeyType': 'HASH' },
                ],
                'Projection': { 'ProjectionType': 'ALL' }
            } ]
    }
    # Table name to use throughout the test below (role1 will create it,
    # delete it, and then role2 will re-create it).
    table_name = unique_table_name()
    # Create two roles and two DynamoDB sessions for them (d1, d2):
    with new_role(cql) as (role1, key1), new_role(cql) as (role2, key2):
        with new_dynamodb(dynamodb, role1, key1) as d1, new_dynamodb(dynamodb, role2, key2) as d2:
            # Allow role1 to create a table, create it and immediately
            # delete it:
            with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role1):
                with new_named_table(d1, table_name, **schema) as tab:
                    pass
            # Allow role2 to re-create a table with the same name that
            # role1 just deleted, and create it:
            with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role2):
                with new_named_table(d2, table_name, **schema) as tab:
                    # At this point, role2 should have permissions to use
                    # this table, but role1 should not!
                    authorized(lambda: d2.Table(table_name).get_item(Key={'p': 'dog'}, ConsistentRead=True))
                    unauthorized(lambda: d1.Table(table_name).get_item(Key={'p': 'dog'}, ConsistentRead=True))
                    # Same for the view - it should be usable by role2,
                    # but not by role1!
                    authorized(lambda: d2.Table(table_name).query(IndexName='hello',
                        Select='ALL_PROJECTED_ATTRIBUTES',
                        KeyConditions={'x': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))
                    unauthorized(lambda: d1.Table(table_name).query(IndexName='hello',
                        Select='ALL_PROJECTED_ATTRIBUTES',
                        KeyConditions={'x': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))

# Test CreateTable's support for permissions. Because a CreateTable operation
# creates a keyspace and a table, it requires the "CREATE" permission on
# "ALL KEYSPACES" - nothing less is enough.
# Test that additionally, CreateTable's has an "autogrant" feature: If a role
# is allowed to create a table, this role is automatically given full (SELECT
# and MODIFY) permissions to the newly-created table.
def test_rbac_createtable(dynamodb, cql):
    # An example table schema, with a GSI to make the example even more
    # interesting (it needs to create a table and a view)
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [
                    { 'AttributeName': 'p', 'AttributeType': 'S' },
                    { 'AttributeName': 'x', 'AttributeType': 'S' } ],
        'GlobalSecondaryIndexes': [
            {   'IndexName': 'hello',
                'KeySchema': [
                    { 'AttributeName': 'x', 'KeyType': 'HASH' },
                ],
                'Projection': { 'ProjectionType': 'ALL' }
            } ]
    }
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            # Without CREATE permissions, CreateTable won't work:
            table_name = unique_table_name()
            new_named_table_unauthorized(d, table_name, **schema)
            # Adding CREATE permissions, it should work
            with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role):
                with new_named_table(d, table_name, **schema) as tab:
                    # After being allowed to create the table, this role
                    # is automatically granted permissions to SELECT or MODIFY
                    # it (and also its GSI).
                    p = random_string()
                    x = random_string()
                    v = random_string()
                    authorized(lambda: tab.put_item(Item={'p': p, 'x': x, 'v': v}))
                    assert {'p': p, 'x': x, 'v': v} == authorized(lambda: tab.get_item(Key={'p': p}, ConsistentRead=True)['Item'])
                    # Check this role can also read from the view. We don't
                    # check the data itself (maybe the view wasn't yet updated)
                    # just that we have permissions.
                    authorized(lambda: tab.query(IndexName='hello',
                        Select='ALL_PROJECTED_ATTRIBUTES',
                        KeyConditions={'x': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))
                    # Check that ALTER permissions were auto-granted too.
                    # The UpdateTable below doesn't actually change anything
                    # (it just sets BillingMode to what it was), but the
                    # access check is done even if there's nothing to do.
                    authorized(lambda: tab.meta.client.update_table(TableName=tab.name,
                        BillingMode='PAY_PER_REQUEST'))
                    # Note that when we now go out of scope, the new table
                    # will be deleted under the new role, so this test also
                    # verifies that the role was correctly auto-granted the
                    # DROP permission.

# CreateTable checks the CREATE permission before validating the rest of the
# request, so a role without it gets AccessDeniedException even for an
# invalid request.
def test_rbac_createtable_invalid_request(dynamodb, cql):
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            # Missing AttributeDefinitions makes this request invalid.
            with pytest.raises(ClientError, match='AccessDeniedException'):
                d.meta.client.create_table(TableName=unique_table_name(),
                    BillingMode='PAY_PER_REQUEST',
                    KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}])

# Test UpdateTable's support for permissions. It requires the "ALTER"
# permission permission on the given table (or, as usual, something
# containing it - like a keyspace, all keyspaces, or another role).
def test_rbac_updatetable(dynamodb, cql):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [ { 'AttributeName': 'p', 'AttributeType': 'S' }]
    }
    with new_test_table(dynamodb, **schema) as table:
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                tab = d.Table(table.name)
                # Without ALTER permissions, UpdateTable won't work.
                # The "update" doesn't actually change anything (it just
                # sets BillingMode to what it was), but the access check is
                # done even if there's nothing to do
                unauthorized(lambda: tab.meta.client.update_table(TableName=tab.name,
                    BillingMode='PAY_PER_REQUEST'))
                # With ALTER permissions, it works.
                with temporary_grant(cql, 'ALTER', cql_table_name(tab), role):
                    authorized(lambda: tab.meta.client.update_table(TableName=tab.name,
                        BillingMode='PAY_PER_REQUEST'))

# Above in test_rbac_updatetable() we checked UpdateTable's operation to
# change BillingMode, and that it requires the ALTER permissions. But
# UpdateTable has a more interesting ability - to *create*, *update* and
# *delete* a GSI of the base table. In this test we verify that this ability
# too requires ALTER permissions on the affected table - i.e., any UpdateTable
# invocation requires ALTER permissions. For a GSI Update, this is also what
# CQL requires for ALTER MATERIALIZED VIEW: ALTER on the base table, not on
# the view.
# This observation can be surprising - why doesn't creating a GSI require
# CREATE permissions and dropping a GSI require DROP permissions? It turns
# out that requiring ALTER permissions makes sense if you consider the
# existence of the GSI to be a feature of the base table - it affects the
# capabilities and performance of the base table. In other words, adding a
# GSI really modifies the behavior of the base table and should require an
# ALTER permission on that table - it's not the same as permitting a user
# to create a completely separate and independent table.
# Below we also have two additional tests for auto-grant when creating a GSI,
# and auto-revoke when deleting it.
def test_rbac_updatetable_gsi(dynamodb, cql):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [ { 'AttributeName': 'p', 'AttributeType': 'S' }]
    }
    create_gsi = {
        'AttributeDefinitions': [{ 'AttributeName': 'x', 'AttributeType': 'S' }],
        'GlobalSecondaryIndexUpdates': [
            {  'Create':
                {  'IndexName': 'hello',
                    'KeySchema': [{ 'AttributeName': 'x', 'KeyType': 'HASH' }],
                    'Projection': { 'ProjectionType': 'ALL' }
                }
            }
        ]}
    update_gsi = {
        'GlobalSecondaryIndexUpdates': [
            {  'Update': { 'IndexName': 'hello',
                'WarmThroughput': { 'ReadUnitsPerSecond': 13000, 'WriteUnitsPerSecond': 5000 } } }
        ]}
    delete_gsi = {
        'GlobalSecondaryIndexUpdates': [
            {  'Delete': { 'IndexName': 'hello' } }
        ]}
    with new_test_table(dynamodb, **schema) as table:
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                tab = d.Table(table.name)
                # Without ALTER permissions, UpdateTable GSI Create won't work.
                unauthorized(lambda: tab.meta.client.update_table(TableName=tab.name,
                    **create_gsi))
                # With ALTER permissions, it works.
                with temporary_grant(cql, 'ALTER', cql_table_name(tab), role):
                    authorized(lambda: tab.meta.client.update_table(TableName=tab.name,
                        **create_gsi))
                wait_for_gsi(tab, 'hello')
                # Without ALTER permissions on the table, UpdateTable GSI
                # Update won't work - although the role has ALTER on the GSI
                # itself, auto-granted when it created the GSI. An Update can
                # be repeated, so unlike the Delete below it needs no special
                # care for permissions which are still cached.
                unauthorized(lambda: tab.meta.client.update_table(TableName=tab.name,
                    **update_gsi))
                # With ALTER permissions on the table, it works.
                with temporary_grant(cql, 'ALTER', cql_table_name(tab), role):
                    authorized(lambda: tab.meta.client.update_table(TableName=tab.name,
                        **update_gsi))
                # Without ALTER permissions, UpdateTable GSI Delete won't work.
                # Note that the GSI Delete operation checks for the existence
                # of the GSI before checking the permissions, so we needed to
                # test deletion on a GSI that actually exists.
                # However, there's an extra complication here: We can't just
                # use unauthorized(). That retries the operation several times
                # until it's unauthorized. But if the first deletion was
                # authorized (because the permissions were still cached) the
                # GSI will be gone and the second attempt will fail on
                # ResourceNotFoundException instead of unauthorized. So we
                # try a different UpdateTable operation (a silly BillingMode
                # setting) first, wait until what's unauthorized, and then
                # verify the actual deletion is unauthorized.
                unauthorized(lambda: tab.meta.client.update_table(TableName=tab.name,
                    BillingMode='PAY_PER_REQUEST'))
                with pytest.raises(ClientError, match='AccessDeniedException'):
                    tab.meta.client.update_table(TableName=tab.name, **delete_gsi)
                # With ALTER permissions, it works.
                with temporary_grant(cql, 'ALTER', cql_table_name(tab), role):
                    authorized(lambda: tab.meta.client.update_table(TableName=tab.name,
                        **delete_gsi))
                wait_for_gsi_gone(tab, 'hello')

# Test the "autogrant" feature of UpdateTable's GSI Create feature: If a role
# is allowed to create a GSI, this role is automatically given full (SELECT)
# permissions to the newly-created GSI.
def test_rbac_updatetable_gsi_autogrant(dynamodb, cql):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [ { 'AttributeName': 'p', 'AttributeType': 'S' }]
    }
    create_gsi = {
        'AttributeDefinitions': [{ 'AttributeName': 'x', 'AttributeType': 'S' }],
        'GlobalSecondaryIndexUpdates': [
            {  'Create':
                {  'IndexName': 'hello',
                    'KeySchema': [{ 'AttributeName': 'x', 'KeyType': 'HASH' }],
                    'Projection': { 'ProjectionType': 'ALL' }
                }
            }
        ]
    }
    with new_test_table(dynamodb, **schema) as table:
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                tab = d.Table(table.name)
                # Without ALTER permissions, UpdateTable GSI Create won't work:
                unauthorized(lambda: tab.meta.client.update_table(
                    TableName=tab.name, **create_gsi))
                # Adding ALTER permissions, it should work
                with temporary_grant(cql, 'ALTER', cql_table_name(tab), role):
                    authorized(lambda: tab.meta.client.update_table(
                        TableName=tab.name, **create_gsi))
                # Check that after being allowed to create the GSI, this role
                # is automatically granted permissions to SELECT from this
                # GSI.
                # To make the read test more realistic, let's add some data
                # to the table (we need to write the data through "table",
                # the superuser role, because "tab" lacks the permissions)
                p = random_string()
                x = random_string()
                v = random_string()
                item = {'p': p, 'x': x, 'v': v}
                table.put_item(Item=item)
                authorized(lambda: assert_index_query(tab, 'hello', [item],
                    KeyConditions={'x': {'AttributeValueList': [x], 'ComparisonOperator': 'EQ'}}))

# Test the "autorevoke" feature of UpdateTable's GSI Delete feature: If a role
# had SELECT permissions on some GSI, and this GSI is deleted, the permissions
# on the deleted GSI are revoked. If we forgot to do this revocation, it is
# possible for role1 to create a GSI, delete it, and then role2 creates a
# different GSI with the same name and role1 might be able to read it.
def test_rbac_updatetable_gsi_autorevoke(dynamodb, cql):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [
            { 'AttributeName': 'p', 'AttributeType': 'S' },
            { 'AttributeName': 'x', 'AttributeType': 'S' }
        ],
        'GlobalSecondaryIndexes': [
            { 'IndexName': 'hello',
              'KeySchema': [{ 'AttributeName': 'x', 'KeyType': 'HASH' }],
              'Projection': { 'ProjectionType': 'ALL' }
            }
        ]
    }
    delete_gsi = {
        'GlobalSecondaryIndexUpdates': [
            {  'Delete': { 'IndexName': 'hello' } }
        ]
    }
    create_gsi = {
        'AttributeDefinitions': [{ 'AttributeName': 'x', 'AttributeType': 'S' }],
        'GlobalSecondaryIndexUpdates': [
            {  'Create':
                {  'IndexName': 'hello',
                    'KeySchema': [{ 'AttributeName': 'x', 'KeyType': 'HASH' }],
                    'Projection': { 'ProjectionType': 'ALL' }
                }
            }
        ]
    }
    with new_test_table(dynamodb, **schema) as table:
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                tab = d.Table(table.name)
                with temporary_grant(cql, 'SELECT', cql_gsi_name(table, 'hello'), role):
                    # role was given permission to SELECT this index
                    # so a query on tab's index "hello" should work.
                    authorized(lambda: tab.query(IndexName='hello', KeyConditions={'x': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))
                    # Now, delete the GSI (using the superuser connection
                    # "dynamodb").
                    dynamodb.meta.client.update_table(
                        TableName=table.name, **delete_gsi)
                    # Now, the superuser create a GSI with the same name
                    # again, *without* giving "role" any permissions.
                    # Check that role really can't read the new GSI.
                    dynamodb.meta.client.update_table(
                        TableName=table.name, **create_gsi)
                    unauthorized(lambda: tab.query(IndexName='hello', KeyConditions={'x': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}}))
                    # (the superuser can read the new GSI, of course)
                    table.query(IndexName='hello', KeyConditions={'x': {'AttributeValueList': ['hi'], 'ComparisonOperator': 'EQ'}})

# A test for API operations that do not require any permissions, so can be
# performed on a new role with no grants. This currently includes
# ListTables, DescribeTable, DescribeEndpoints, ListTagsOfResource,
# DescribeTimeToLive, DescribeContinuousBackups
def test_no_permissions_needed(dynamodb, cql, test_table):
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            # Try the various operations that don't need any permissions,
            # and check that they don't fail (we don't check what is the
            # result).
            d.meta.client.list_tables()
            d.meta.client.describe_endpoints()
            r = d.meta.client.describe_table(TableName=test_table.name)
            arn = r['Table']['TableArn']
            d.meta.client.list_tags_of_resource(ResourceArn=arn)
            d.meta.client.describe_time_to_live(TableName=test_table.name)
            d.meta.client.describe_continuous_backups(TableName=test_table.name)

# A test for permission checks in BatchWriteItem. BatchWriteItem needs the
# "MODIFY" permission, but one BatchWriteItem may write to several tables
# so needs MODIFY permissions on all of them, not just one. If any of the
# operations in the batch are not permitted, we want the entire batch to
# fail and not do anything (there is no API to return a separate error
# for each item in the batch).
def test_rbac_batchwriteitem(dynamodb, cql, test_table, test_table_s):
    p = random_string()
    c = random_string()
    v = random_string()
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            # Without MODIFY permission to *both* tables, the BatchWriteItem
            # operation will fail (and we can check through the superuser
            # role neither item was written). Only after we grant MODIFY on
            # both tables, it will work.
            batch = {
                test_table.name: [{'PutRequest': {'Item': {'p': p, 'c': c, 'v': v}}}],
                test_table_s.name: [{'PutRequest': {'Item': {'p': p, 'c': c, 'v': v}}}],
            }
            unauthorized(lambda: d.meta.client.batch_write_item(RequestItems = batch))
            with temporary_grant(cql, 'MODIFY', cql_table_name(test_table), role):
                unauthorized(lambda: d.meta.client.batch_write_item(RequestItems = batch))
                # Verify through the superuser role that until now, neither
                # item was written.
                assert not 'Item' in test_table.get_item(Key={'p': p, 'c': c}, ConsistentRead=True)
                assert not 'Item' in test_table_s.get_item(Key={'p': p}, ConsistentRead=True)
                with temporary_grant(cql, 'MODIFY', cql_table_name(test_table_s), role):
                    # Finally, with both grants, the write should work:
                    authorized(lambda: d.meta.client.batch_write_item(RequestItems = batch))
                    assert 'Item' in test_table.get_item(Key={'p': p, 'c': c}, ConsistentRead=True)
                    assert 'Item' in test_table_s.get_item(Key={'p': p}, ConsistentRead=True)

# A test for permission checks in BatchGetItem. BatchGetItem needs the
# "SELECT" permission, but one BatchGetItem may read from several tables
# so needs SELECT permissions on all of them, not just one. If any of the
# operations in the batch are not permitted, we want the entire batch to
# fail and not do anything (there is no API to return a separate error
# for each item in the batch).
def test_rbac_batchgetitem(dynamodb, cql, test_table, test_table_s):
    p = random_string()
    c = random_string()
    v = random_string()
    test_table.put_item(Item={'p': p, 'c': c, 'v': v})
    test_table_s.put_item(Item={'p': p, 'v': v})
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            # Without SELECT permission on *both* tables, the BatchGetItem
            # operation will fail. Only after we grant SELECT to both tables,
            # it will work.
            batch = {
                test_table.name: {'Keys': [{'p': p, 'c': c}], 'ConsistentRead': True},
                test_table_s.name: {'Keys': [{'p': p}], 'ConsistentRead': True}
            }
            unauthorized(lambda: d.meta.client.batch_get_item(RequestItems = batch))
            with temporary_grant(cql, 'SELECT', cql_table_name(test_table), role):
                unauthorized(lambda: d.meta.client.batch_get_item(RequestItems = batch))
                with temporary_grant(cql, 'SELECT', cql_table_name(test_table_s), role):
                    # Finally, with both grants, the read should work:
                    r = authorized(lambda: d.meta.client.batch_get_item(RequestItems = batch)['Responses'])
                    assert r[test_table.name] == [{'p': p, 'c': c, 'v': v}]
                    assert r[test_table_s.name] == [{'p': p, 'v': v}]

# A test for permission checks in TagResource and UntagResource. We
# consider this a variant of UpdateTable, because one of its uses is to
# modify non-standard parameters of the table (such as its write isolation
# policy), so require the ALTER permission on both.
def test_rbac_tagresource(dynamodb, cql):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [ { 'AttributeName': 'p', 'AttributeType': 'S' }]
    }
    with new_test_table(dynamodb, **schema) as table:
        arn = table.meta.client.describe_table(TableName=table.name)['Table']['TableArn']
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                # Without ALTER permission, TagResource and UntagResource
                # are refused
                tags = [{'Key': 'hello', 'Value': 'dog'},
                        {'Key': 'hi', 'Value': '42'}]
                unauthorized(lambda: d.meta.client.tag_resource(ResourceArn=arn, Tags=tags))
                unauthorized(lambda: d.meta.client.untag_resource(ResourceArn=arn, TagKeys=['hello']))
                # With granting ALTER permissions, it works:
                with temporary_grant(cql, 'ALTER', cql_table_name(table), role):
                    authorized(lambda: d.meta.client.tag_resource(ResourceArn=arn, Tags=tags))
                    authorized(lambda: d.meta.client.untag_resource(ResourceArn=arn, TagKeys=['hello']))

# Test that UpdateTimeToLive requires the ALTER permissions, similar to
# UpdateTable.
def test_rbac_updatetimetolive(dynamodb, cql):
    with new_test_table(dynamodb,
        KeySchema=[ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        AttributeDefinitions=[ { 'AttributeName': 'p', 'AttributeType': 'S' }]
    ) as table:
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                # Without ALTER permissions, UpdateTimeToLive will fail with
                # AccessDeniedException. With the ALTER permissions, it will
                # succeed.
                unauthorized(lambda: d.meta.client.update_time_to_live(TableName=table.name,
                    TimeToLiveSpecification={'AttributeName': 'dog', 'Enabled': True}))
                with temporary_grant(cql, 'ALTER', cql_table_name(table), role):
                    authorized(lambda: d.meta.client.update_time_to_live(TableName=table.name,
                        TimeToLiveSpecification={'AttributeName': 'dog', 'Enabled': True}))

# Test that ExportTableToPointInTime needs both the SELECT permission on the
# table and the MODIFY permission on ALL OBJECT STORAGE.
def test_rbac_export_table_to_point_in_time(dynamodb, cql, test_table_s):
    table_arn = get_table_arn(test_table_s)
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table_s.name)
            export = lambda: d.meta.client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket='my-bucket')
            with temporary_grant(cql, 'MODIFY', 'ALL OBJECT STORAGE', role):
                with temporary_grant(cql, 'SELECT', cql_table_name(tab), role):
                    authorized(export)
                # MODIFY on ALL OBJECT STORAGE alone is not enough.
                unauthorized(export)
            # Neither is SELECT on the table alone. GetItem shows that the
            # grant has taken effect.
            with temporary_grant(cql, 'SELECT', cql_table_name(tab), role):
                authorized(lambda: tab.get_item(Key={'p': random_string()}))
                unauthorized(export)

# DescribeExport of an export of the table which does not exist, so that a
# role which is allowed to describe it gets ExportNotFoundException.
def describe_unknown_export(client, table_arn):
    export_arn = f'{table_arn}/export/{unknown_export_id()}'
    try:
        client.describe_export(ExportArn=export_arn)
        pytest.fail(f'DescribeExport found {export_arn}')
    except ClientError as e:
        if e.response['Error']['Code'] != 'ExportNotFoundException':
            raise

# Test that DescribeExport and ListExports, with or without a TableArn, need
# just the SELECT permission on ALL OBJECT STORAGE, and none on the table.
# MODIFY on ALL OBJECT STORAGE, which allows exporting, does not allow them.
@pytest.mark.parametrize('call', [describe_unknown_export,
        lambda client, table_arn: client.list_exports(TableArn=table_arn),
        lambda client, table_arn: client.list_exports()],
    ids=['DescribeExport', 'ListExports_TableArn', 'ListExports'])
def test_rbac_exports(dynamodb, cql, test_table_s, call):
    table_arn = get_table_arn(test_table_s)
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            unauthorized(lambda: call(d.meta.client, table_arn))
            with temporary_grant(cql, 'SELECT', 'ALL OBJECT STORAGE', role):
                authorized(lambda: call(d.meta.client, table_arn))
            with temporary_grant(cql, 'MODIFY', 'ALL OBJECT STORAGE', role):
                with temporary_grant(cql, 'SELECT', 'ALL OBJECT STORAGE', role):
                    authorized(lambda: call(d.meta.client, table_arn))
                unauthorized(lambda: call(d.meta.client, table_arn))

# Test that the creator of a table, which CreateTable grants all the
# permissions on the table, may not export it without the MODIFY permission
# on ALL OBJECT STORAGE. Once the creator deletes the table, which revokes
# the permissions on it, the SELECT permission on ALL OBJECT STORAGE still
# allows describing and listing the exports of the table.
def test_rbac_exports_table_creator(dynamodb, cql):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [ { 'AttributeName': 'p', 'AttributeType': 'S' }]
    }
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            client = d.meta.client
            with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role):
                with new_named_table(d, unique_table_name(), **schema) as tab:
                    table_arn = get_table_arn(tab)
                    export = lambda: client.export_table_to_point_in_time(TableArn=table_arn, S3Bucket='my-bucket')
                    authorized(lambda: tab.get_item(Key={'p': random_string()}))
                    unauthorized(export)
                    with temporary_grant(cql, 'MODIFY', 'ALL OBJECT STORAGE', role):
                        authorized(export)
            with temporary_grant(cql, 'SELECT', 'ALL OBJECT STORAGE', role):
                authorized(lambda: describe_unknown_export(client, table_arn))
                authorized(lambda: client.list_exports(TableArn=table_arn))

@pytest.fixture(scope="module")
def dot_table(dynamodb):
    name = "." + unique_table_name() + ".hello"
    table = dynamodb.create_table(TableName=name, BillingMode='PAY_PER_REQUEST',
        KeySchema=[{ 'AttributeName': 'p', 'KeyType': 'HASH' }],
        AttributeDefinitions=[{ 'AttributeName': 'p', 'AttributeType': 'S' }])
    table.meta.client.get_waiter('table_exists').wait(TableName=name)
    yield table
    table.delete()

# The rules on Alternator table names are not identical to CQL table names.
# In particular, an Alternator table's name may contain a dot and the
# resulting name is not a valid CQL table (the fixture "dot_table" creates
# a table with such a name). We want to be able to pass such names to GRANT
# commands.
def test_rbac_table_name_with_dot(dynamodb, cql, dot_table):
    p = random_string()
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(dot_table.name)
            # Before granting MODIFY permissions, PutItem fails
            unauthorized(lambda: tab.put_item(Item={'p': p}))
            # Check that grant works despite the illegal (CQL-wise) table name
            with temporary_grant(cql, 'MODIFY', cql_table_name(tab), role):
                authorized(lambda: tab.put_item(Item={'p': p}))

# A "superuser" role should be able to do any operation. We'll just test
# this on PutItem, but assuming the permission-checking code uses the same
# logic for all operations, it should apply to all operations
def test_rbac_superuser(dynamodb, cql, test_table_s):
    p = random_string()
    # A non-super role can't write to a pre-existing table:
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table_s.name)
            unauthorized(lambda: tab.put_item(Item={'p': p}))
    # But a superuser role, can:
    with new_role(cql, superuser=True) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tab = d.Table(test_table_s.name)
            authorized(lambda: tab.put_item(Item={'p': p}))

# In the Streams API, the functions ListStreams, DescribeStream and
# GetShardIterator don't read data and are similar in spirit to DescribeTable
# and don't require any permissions. But GetRecords actually reads data, so
# we require the SELECT permissions. The following test checks all that.
# The test does not intend to test correctness of Alternator Streams, just
# the permissions, so it uses an empty table with no data.
def test_rbac_streams(dynamodb, cql):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [ { 'AttributeName': 'p', 'AttributeType': 'S' }],
        'StreamSpecification': {'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'},
    }
    with new_test_table(dynamodb, **schema) as table:
        with new_role(cql) as (role, key):
            with new_dynamodb_streams(dynamodb, role, key) as ds:
                # Check that we can use ListStreams, DescribeStream and
                # GetShardIterator without being granted permissions.
                # only for GetRecords we'll need permissions below.
                streams = ds.list_streams(TableName=table.name)
                arn = streams['Streams'][0]['StreamArn']
                desc = ds.describe_stream(StreamArn=arn)
                shard_id = desc['StreamDescription']['Shards'][0]['ShardId']
                iter = ds.get_shard_iterator(StreamArn=arn, ShardId=shard_id, ShardIteratorType='LATEST')['ShardIterator']
                unauthorized(lambda: ds.get_records(ShardIterator=iter))
                # GetRecords checks the SELECT permissions on the CDC table,
                # not the base table, so a grant on the base table doesn't
                # help:
                with temporary_grant(cql, 'SELECT', cql_table_name(table), role):
                    unauthorized(lambda: ds.get_records(ShardIterator=iter))
                # Only a grant on the CDC log table helps:
                with temporary_grant(cql, 'SELECT', cql_cdclog_name(table), role):
                    authorized(lambda: ds.get_records(ShardIterator=iter))

# Wait until the stream of the given table is enabled and has shards, and
# return its ARN and the ID of its first shard. With tablets, a stream enabled
# by UpdateTable becomes active asynchronously, and may briefly be reported as
# ENABLED before it has any shards (SCYLLADB-6446).
def wait_for_stream_shard(dynamodbstreams, table, timeout=60):
    arn, _ = wait_for_active_stream(dynamodbstreams, table, timeout)
    deadline = time.time() + timeout
    while not (shards := dynamodbstreams.describe_stream(StreamArn=arn)['StreamDescription']['Shards']):
        if time.time() > deadline:
            pytest.fail(f'Stream of table {table.name} has no shards after {timeout} seconds')
        time.sleep(0.05)
    return arn, shards[0]['ShardId']

# In the test above (test_rbac_streams), the superuser creates a table and
# a stream, and grants a role the ability to read them. In this test, the role
# itself creates the table and the stream, and we need to check that the
# role receives permissions to read the stream it just created (auto-grant).
# We have two tests for the two ways to create a CDC log: creating a table
# with streams enabled up-front during creation - and enabling the stream
# later in an already existing table.
# Reproduces issue #19798 - which was fixed only for CQL - and SCYLLADB-5248
# (the same missing auto-grant in Alternator).
@pytest.mark.parametrize("during_creation", [True, False])
def test_rbac_streams_autogrant(dynamodb, cql, during_creation):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [ { 'AttributeName': 'p', 'AttributeType': 'S' }],
    }
    enable_stream = {'StreamSpecification': {'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'}}
    if during_creation:
        schema.update(enable_stream)
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d, new_dynamodb_streams(dynamodb, role, key) as ds:
            # Allow the new role to create a table. The table created in the
            # new role should permission to work on it - in particular to
            # use the stream (GetRecords).
            with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role):
                table_name = unique_table_name()
                with new_named_table(d, table_name, **schema) as table:
                    if not during_creation:
                        authorized(lambda: table.update(**enable_stream))
                    arn, shard_id = wait_for_stream_shard(ds, table)
                    iter = ds.get_shard_iterator(StreamArn=arn, ShardId=shard_id, ShardIteratorType='LATEST')['ShardIterator']
                    authorized(lambda: ds.get_records(ShardIterator=iter))

# In test_rbac_streams_autogrant above, the role which enables the stream can
# also read the table. But a role which has only the ALTER permission on the
# table - enough to enable a stream - must not be able to use the stream to
# read the table's data, which it isn't allowed to read. The role should get
# on the stream only the ALTER permission that it has on the table.
def test_rbac_streams_autogrant_with_only_alter(dynamodb, cql):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}]) as table:
        with new_role(cql) as (role, key), new_dynamodb(dynamodb, role, key) as d, \
                new_dynamodb_streams(dynamodb, role, key) as ds:
            tab = d.Table(table.name)
            with temporary_grant(cql, 'ALTER', cql_table_name(table), role):
                authorized(lambda: tab.update(StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'}))
            arn, shard_id = wait_for_stream_shard(ds, table)
            iter = ds.get_shard_iterator(StreamArn=arn, ShardId=shard_id, ShardIteratorType='LATEST')['ShardIterator']
            unauthorized(lambda: ds.get_records(ShardIterator=iter))
            permissions = cql.execute(f'LIST ALL PERMISSIONS ON {cql_cdclog_name(table)} OF {maybe_quote(role)} NORECURSIVE')
            # For example, SELECT and AUTHORIZE were not added.
            assert {'ALTER'} == {p.permission for p in permissions}
            # Check that an administrator can still allow the role to read
            # the stream.
            with temporary_grant(cql, 'SELECT', cql_cdclog_name(table), role):
                authorized(lambda: ds.get_records(ShardIterator=iter))

# Check that a role which can read and alter a table, and enables a stream on it,
# gets on the stream only these permissions. In particular, not MODIFY, which
# would allow it to write to the stream's CDC log with CQL or to truncate it,
# and not AUTHORIZE, which would allow it to let other roles read the stream.
def test_rbac_streams_autogrant_same_permissions(dynamodb, cql):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}]) as table:
        with new_role(cql) as (role, key), new_dynamodb(dynamodb, role, key) as d, \
                new_dynamodb_streams(dynamodb, role, key) as ds:
            with temporary_grant(cql, 'SELECT', cql_table_name(table), role), \
                    temporary_grant(cql, 'ALTER', cql_table_name(table), role):
                authorized(lambda: d.Table(table.name).update(StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'}))
            arn, shard_id = wait_for_stream_shard(ds, table)
            iter = ds.get_shard_iterator(StreamArn=arn, ShardId=shard_id, ShardIteratorType='LATEST')['ShardIterator']
            authorized(lambda: ds.get_records(ShardIterator=iter))
            permissions = cql.execute(f'LIST ALL PERMISSIONS ON {cql_cdclog_name(table)} OF {maybe_quote(role)} NORECURSIVE')
            assert {'ALTER', 'SELECT'} == {p.permission for p in permissions}

# In test_rbac_streams_autogrant above, the role which created a table with
# a stream can read it. Check that this remains true after the stream is
# disabled - a disabled stream remains readable (for 24 hours), so its
# permissions shouldn't be revoked - and after the stream is enabled again,
# which replaces the stream's CDC log table by a new one with the same name.
# A second role, given SELECT on the stream by an administrator, checks that
# enabling the stream again doesn't revoke permissions - the creating role
# would get them back from the auto-grant anyway.
# Reproduces SCYLLADB-5248.
def test_rbac_streams_autogrant_disable_and_reenable(dynamodb, cql):
    schema = {
        'KeySchema': [{'AttributeName': 'p', 'KeyType': 'HASH'}],
        'AttributeDefinitions': [{'AttributeName': 'p', 'AttributeType': 'S'}],
        'StreamSpecification': {'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'},
    }
    with new_role(cql) as (role, key), new_role(cql) as (reader, reader_key):
        with new_dynamodb(dynamodb, role, key) as d, new_dynamodb_streams(dynamodb, role, key) as ds, \
                new_dynamodb_streams(dynamodb, reader, reader_key) as reader_ds:
            with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role):
                with new_named_table(d, unique_table_name(), **schema) as table, \
                        temporary_grant(cql, 'SELECT', cql_cdclog_name(table), reader):
                    def check_readable(arn, shard_id):
                        iter = ds.get_shard_iterator(StreamArn=arn, ShardId=shard_id, ShardIteratorType='LATEST')['ShardIterator']
                        authorized(lambda: ds.get_records(ShardIterator=iter))
                        authorized(lambda: reader_ds.get_records(ShardIterator=iter))
                    arn, shard_id = wait_for_stream_shard(ds, table)
                    check_readable(arn, shard_id)
                    authorized(lambda: table.update(StreamSpecification={'StreamEnabled': False}))
                    # The disabled stream, still with the same ARN and shard,
                    # remains readable.
                    check_readable(arn, shard_id)
                    authorized(lambda: table.update(StreamSpecification=schema['StreamSpecification']))
                    check_readable(*wait_for_stream_shard(ds, table))

# Once autogrant works (tested in the above test, test_rbac_streams_autogrant)
# we also need auto-revoke - i.e., when a table is deleted, the permissions on
# its stream should be deleted too - otherwise if role1 creates a table with a
# stream, deletes the table, and later role2 creates a table with the same
# name, role1 might be able to read the new table's stream! Note that this
# auto-revoke happens only when the whole table is deleted: Disabling the
# stream doesn't revoke its permissions, because a disabled stream remains
# readable (see test_rbac_streams_autogrant_disable_and_reenable).
# As in test_rbac_streams_autogrant, role1 enables the stream either when
# creating the table or later with UpdateTable.
@pytest.mark.parametrize('during_creation', [True, False])
def test_rbac_streams_autorevoke(dynamodb, cql, during_creation):
    schema = {
        'KeySchema': [ { 'AttributeName': 'p', 'KeyType': 'HASH' } ],
        'AttributeDefinitions': [ { 'AttributeName': 'p', 'AttributeType': 'S' }],
        'StreamSpecification': {'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'},
    }
    role1_schema = schema if during_creation else {k: v for k, v in schema.items() if k != 'StreamSpecification'}
    table_name = unique_table_name()
    with new_role(cql) as (role1, key1), new_role(cql) as (role2, key2):
        with new_dynamodb(dynamodb, role1, key1) as d1, new_dynamodb(dynamodb, role2, key2) as d2, new_dynamodb_streams(dynamodb, role1, key1) as ds1:
            with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role1):
                with new_named_table(d1, table_name, **role1_schema) as table:
                    if not during_creation:
                        authorized(lambda: table.update(StreamSpecification=schema['StreamSpecification']))
                    # role1 created table_name, so the auto-grant gave it
                    # permissions to read the CDC log. Check this, so that
                    # the check below shows that DeleteTable revoked them.
                    arn, shard_id = wait_for_stream_shard(ds1, table)
                    iter = ds1.get_shard_iterator(StreamArn=arn, ShardId=shard_id, ShardIteratorType='LATEST')['ShardIterator']
                    authorized(lambda: ds1.get_records(ShardIterator=iter))
                # After role1 deleted the table table_name, let's have
                # role2 create a table with the same name:
                with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role2):
                    with new_named_table(d2, table_name, **schema) as table:
                        # At this point, the new table and its stream should
                        # be readable to role2 but NOT to role1. Let's check
                        # its indeed not reable to role1 (get_records will
                        # fail) - so auto-revoke worked:
                        arn, shard_id = wait_for_stream_shard(ds1, table)
                        iter = ds1.get_shard_iterator(StreamArn=arn, ShardId=shard_id, ShardIteratorType='LATEST')['ShardIterator']
                        unauthorized(lambda: ds1.get_records(ShardIterator=iter))

# With tablets, UpdateTable gives the role permissions on the stream's CDC
# log table when it requests the stream, before the CDC log table exists. If
# the table is deleted in this state, DeleteTable must still revoke these
# permissions, otherwise the role can read the stream of a table re-created
# later with the same name by another role. This test needs tablets, because
# only with tablets is the stream created asynchronously.
def test_rbac_streams_autorevoke_before_stream_is_active(dynamodb, cql, rest_api):
    schema = {
        'KeySchema': [{'AttributeName': 'p', 'KeyType': 'HASH'}],
        'AttributeDefinitions': [{'AttributeName': 'p', 'AttributeType': 'S'}],
        'Tags': [{'Key': 'system:initial_tablets', 'Value': '0'}],
    }
    stream = {'StreamEnabled': True, 'StreamViewType': 'KEYS_ONLY'}
    table_name = unique_table_name()
    with new_role(cql) as (role1, key1), new_role(cql) as (role2, key2):
        with new_dynamodb(dynamodb, role1, key1) as d1, new_dynamodb(dynamodb, role2, key2) as d2, new_dynamodb_streams(dynamodb, role1, key1) as ds1:
            with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role1):
                # Keep the stream in the ENABLING state until the table is
                # deleted.
                with scylla_inject_error(rest_api, 'delay_cdc_stream_finalization'):
                    with new_named_table(d1, table_name, **schema) as table:
                        authorized(lambda: table.update(StreamSpecification=stream))
                        assert 'LatestStreamArn' not in table.meta.client.describe_table(TableName=table_name)['Table']
            with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role2):
                with new_named_table(d2, table_name, StreamSpecification=stream, **schema) as table:
                    arn, shard_id = wait_for_stream_shard(ds1, table)
                    iter = ds1.get_shard_iterator(StreamArn=arn, ShardId=shard_id, ShardIteratorType='LATEST')['ShardIterator']
                    unauthorized(lambda: ds1.get_records(ShardIterator=iter))

# Test that the ability to read from *any* system table through Alternator
# requires permissions for this specific table. This is different from the
# logic in CQL where a table like system_schema.tables is readable to any
# user (see test/cqlpy/test_permissions.py::test_select_system_table).
# Allowing unprivileged users to read from arbitrary system tables could
# have opened many risks, the most serious of which being the ability to
# read system.roles which contains the secret key of other, possibly more
# privileged, users.
def test_rbac_system_table_read(dynamodb, cql):
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            client = d.meta.client
            internal_prefix = '.scylla.alternator.'
            tbl1 = 'system_schema.tables'
            # Without SELECT permissions, reading from the system table will
            # fail:
            unauthorized(lambda: client.scan(TableName=internal_prefix+tbl1))
            # Adding SELECT permissions on this specific system table, the
            # read will succeed:
            with temporary_grant(cql, 'SELECT', tbl1, role):
                authorized(lambda: client.scan(TableName=internal_prefix+tbl1))

# Test that the permissions checks for writing to system tables (as requested
# in issue #12348) are stricter than reading: It's not enough that the user
# has write permissions on the specific system table, the user must also be a
# "superuser". The reason for this extra restriction is issue #23218 -
# without this restriction a user given write permissions to ALL KEYSPACES
# is able to turn itself into a superuser (by writing into the roles table)
# and gain all other permissions.
def test_rbac_system_table_write(dynamodb, cql, test_table_s):
    config_table = dynamodb.Table('.scylla.alternator.system.config')
    # We use the 'query_tombstone_page_limit' configuration option as
    # something we can harmlessly write to (if we write the same value as we
    # read). If in the future this configuration parameter is dropped, this
    # test should be changed to use a different option.
    parameter = 'query_tombstone_page_limit'
    old_val = config_table.query(
        KeyConditionExpression='#key=:val',
        ExpressionAttributeNames={'#key': 'name'},
        ExpressionAttributeValues={':val': parameter}
        )['Items'][0]['value']
    # Try to write to the system table using the superuser role "cql",
    # to skip the test if alternator_allow_system_table_write is false.
    try:
        config_table.update_item(Key={'name': parameter},
            UpdateExpression='SET #val = :val',
            ExpressionAttributeNames={'#val': 'value'},
            ExpressionAttributeValues={':val': old_val})
    except Exception as e:
        if 'alternator_allow_system_table_write' in str(e):
            skip_env('need alternator_allow_system_table_write=true')
        else:
            raise
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            tbl1 = d.Table('.scylla.alternator.system.config')
            # Without special permissions, writing the system table will
            # fail:
            unauthorized(lambda: tbl1.update_item(Key={'name': parameter},
                UpdateExpression='SET #val = :val',
                ExpressionAttributeNames={'#val': 'value'},
                ExpressionAttributeValues={':val': old_val}))
            # Adding MODIFY permissions on all keyspaces, the read write should
            # still fail because the user is not a superuser.
            # Because it takes time for the permission modification to take
            # effect, a write failure might not prove the permission check is
            # correct but just that the new permissions have not yet taken
            # effect. So we need to wait until a write to another table
            # succeds, which proves the permission change took effect, and
            # only then we can check that the write on the system table fails.
            tbl2 = d.Table(test_table_s.name)
            p = random_string()
            unauthorized(lambda: tbl2.update_item(Key={'p': p},
                UpdateExpression='SET #val = :val',
                ExpressionAttributeNames={'#val': 'value'},
                ExpressionAttributeValues={':val': old_val}))
            with temporary_grant(cql, 'MODIFY', 'ALL KEYSPACES', role):
                authorized(lambda: tbl2.update_item(Key={'p': p},
                    UpdateExpression='SET #val = :val',
                    ExpressionAttributeNames={'#val': 'value'},
                    ExpressionAttributeValues={':val': old_val}))
                unauthorized(lambda: tbl1.update_item(Key={'name': parameter},
                    UpdateExpression='SET #val = :val',
                    ExpressionAttributeNames={'#val': 'value'},
                    ExpressionAttributeValues={':val': old_val}))
            # Finally, if we make the role a superuser, the write to the
            # system table will succeed.
            cql.execute(f'ALTER ROLE "{role}" WITH SUPERUSER = true')
            authorized(lambda: tbl1.update_item(Key={'name': parameter},
                UpdateExpression='SET #val = :val',
                ExpressionAttributeNames={'#val': 'value'},
                ExpressionAttributeValues={':val': old_val}))

#############################################################################
# Tests for RBAC on vector search operations - SearchVectors, CreateTable with
# VectorIndexes, and UpdateTable with VectorIndexUpdates.
# The tests verify that the permissions required for these operations
# are as expected, but also that the external vector store is really able to
# read the base-table data to perform its indexing.
#
# Note that unlike GSI/LSI where the index is a separate table (a materialized
# view) with its own permissions, the vector index is *not* a CQL table so
# it doesn't have its own permissions. Instead, the permission to do a
# Query requires SELECT permissions on the *base* table. Having permissions
# on the base table is also important to allow Select='ALL_ATTRIBUTES'.

# Like authorized(), but also accepts a "Vector Store is disabled" error:
# permissions are checked before the vector store is accessed, so this
# error still means the operation was authorized. Using this function instead
# of authorized() will allow us to test permissions on SearchVectors even if
# the vector store is not configured.
def authorized_vs(fn):
    try:
        return authorized(fn)
    except ClientError as e:
        if 'Vector Store is disabled' not in e.response['Error']['Message']:
            raise

# Test that a SearchVectors request requires SELECT permission on the table,
# just like an ordinary Query does (but unlike a Query on a GSI or LSI, which
# checks permissions on the separate index table).
def test_rbac_searchvectors(need_vector_search_in_botocore, dynamodb, cql, table_vs):
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            # Sanity check: the original superuser (dynamodb) who created the
            # shared table_vs can perform a vector search on it. If the
            # vector store is not configured we get "Vector Store is disabled"
            # which still means it was authorized (see authorized_vs() above).
            authorized_vs(lambda: table_vs.meta.client.search_vectors(
                TableName=table_vs.name, IndexName='vind',
                SearchVector=[1, 0, 0], TopK=1))
            # But in the new role's connection d, without SELECT permissions,
            # is not allowed to perform the search:
            tab = d.Table(table_vs.name)
            unauthorized(lambda: tab.meta.client.search_vectors(
                TableName=tab.name, IndexName='vind',
                SearchVector=[1, 0, 0], TopK=1))
            # Adding SELECT permission to the table, vector search must succeed:
            with temporary_grant(cql, 'SELECT', cql_table_name(tab), role):
                authorized_vs(lambda: tab.meta.client.search_vectors(
                    TableName=tab.name, IndexName='vind',
                    SearchVector=[1, 0, 0], TopK=1))
                # Select=ALL_ATTRIBUTES is also allowed
                # ("SELECT" not yet implemented in this vector search API)
                #authorized_vs(lambda: tab.meta.client.search_vectors(
                #    TableName=tab.name, IndexName='vind',
                #    SearchVector=[1, 0, 0], TopK=1,
                #    Select='ALL_ATTRIBUTES'))

# Test that creating a table with a VectorIndexes parameter requires the
# same CREATE permission as creating a regular table without VectorIndexes.
def test_rbac_createtable_vectorindexes(need_vector_search_in_botocore, need_tablets_for_vector_search, dynamodb, cql):
    schema = {
        'KeySchema': [{'AttributeName': 'p', 'KeyType': 'HASH'}],
        'AttributeDefinitions': [{'AttributeName': 'p', 'AttributeType': 'S'}],
        'VectorIndexes': [{'IndexName': 'vind',
                           'VectorAttribute': {'AttributeName': 'v'},
                           'Dimensions': 3,
                           'DistanceFunction': 'COSINE',
                           'Projection': {'ProjectionType': 'KEYS_ONLY'}}],
    }
    with new_role(cql) as (role, key):
        with new_dynamodb(dynamodb, role, key) as d:
            table_name = unique_table_name()
            # Without CREATE permissions, CreateTable with VectorIndexes fails:
            new_named_table_unauthorized(d, table_name, **schema)
            # With CREATE permissions, CreateTable with VectorIndexes succeeds:
            with temporary_grant(cql, 'CREATE', 'ALL KEYSPACES', role):
                with new_named_table(d, table_name, **schema):
                    pass

# Test that adding or deleting a vector index via UpdateTable requires
# ALTER permission on the table, just as adding or deleting a GSI does.
# The vector index is treated as a feature of the base table (like a GSI),
# so modifying it requires ALTER rather than CREATE/DROP.
def test_rbac_updatetable_vectorindex(need_vector_search_in_botocore, need_tablets_for_vector_search, dynamodb, cql):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}]) as table:
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                tab = d.Table(table.name)
                create_vi = {'VectorIndexUpdates': [{'Create': {
                    'IndexName': 'vind',
                    'VectorAttribute': {'AttributeName': 'v'},
                    'Dimensions': 3,
                    'DistanceFunction': 'COSINE',
                    'Projection': {'ProjectionType': 'KEYS_ONLY'},
                }}]}
                delete_vi = {'VectorIndexUpdates': [{'Delete': {'IndexName': 'vind'}}]}
                # Without ALTER permissions, adding a vector index is denied:
                unauthorized(lambda: tab.meta.client.update_table(
                    TableName=tab.name, **create_vi))
                # With ALTER permissions, adding a vector index is allowed:
                with temporary_grant(cql, 'ALTER', cql_table_name(tab), role):
                    authorized(lambda: tab.meta.client.update_table(
                        TableName=tab.name, **create_vi))
                # Wait for the vector index to actually exist before we try
                # to delete it. Use the admin connection (table), which has
                # full permissions, rather than the restricted role's tab.
                if vector_store_configured(table):
                    wait_for_vector_index_active(table, 'vind')
                # Without ALTER permissions, deleting the vector index is denied.
                # Use a harmless UpdateTable first to wait until the permission
                # revocation has taken effect, same technique as in
                # test_rbac_updatetable_gsi above.
                unauthorized(lambda: tab.meta.client.update_table(
                    TableName=tab.name, BillingMode='PAY_PER_REQUEST'))
                with pytest.raises(ClientError, match='AccessDeniedException'):
                    tab.meta.client.update_table(TableName=tab.name, **delete_vi)
                # With ALTER permissions, deleting the vector index is allowed:
                with temporary_grant(cql, 'ALTER', cql_table_name(tab), role):
                    authorized(lambda: tab.meta.client.update_table(
                        TableName=tab.name, **delete_vi))

# The previous tests checked which permissions are required to create and
# query a vector index, but didn't check that the vector store really had
# the permissions to read the base table, and could successfully index the
# data. For example, we can create a base table that the user has permissions
# to ALTER and MODIFY but not SELECT, so the user can create a vector index,
# write to the table, but not be able to SearchVectors on it - but the vector
# store will still be able to index the data, and this index can be read by
# another user who has permissions to SELECT the table.
# This test is needs_vector_store, i.e., it will be skipped if the vector
# store is not configured.
def test_rbac_vectorstore_indexing(need_vector_search_in_botocore, dynamodb, needs_vector_store, cql):
    with new_test_table(dynamodb,
            KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}]) as table:
        with new_role(cql) as (role, key):
            with new_dynamodb(dynamodb, role, key) as d:
                tab = d.Table(table.name)
                # Grant ALTER and MODIFY to the role, but *not* SELECT.
                with temporary_grant(cql, 'ALTER', cql_table_name(table), role):
                    with temporary_grant(cql, 'MODIFY', cql_table_name(table), role):
                        p1 = random_string()
                        # The role is allowed to insert an item (we haven't
                        # created an index yet, we'll expect this item to be
                        # visible in prefill).
                        authorized(lambda: tab.put_item(Item={'p': p1, 'v': [1, 0, 0]}))
                        # Create the vector index - ALTER permission allows this.
                        authorized(lambda: tab.meta.client.update_table(
                            TableName=tab.name, VectorIndexUpdates=[{'Create': {
                                'IndexName': 'vind',
                                'VectorAttribute': {'AttributeName': 'v'},
                                'Dimensions': 3,
                                'DistanceFunction': 'COSINE',
                                'Projection': {'ProjectionType': 'KEYS_ONLY'}
                            }}]))
                        # Without SELECT permissions, the role cannot SearchVectors
                        # the vector index.
                        unauthorized(lambda: tab.meta.client.search_vectors(
                            TableName=tab.name, IndexName='vind',
                            SearchVector=[1, 0, 0], TopK=1))
                        # Wait for the backfill to complete. We can call
                        # wait_for_vector_index_active() even on tab, without
                        # SELECT permissions, because it uses DescribeTable to
                        # check, not a SearchVectors.
                        wait_for_vector_index_active(table, 'vind')
                        # The superuser can search and find the prefilled item.
                        result = table.meta.client.search_vectors(
                            TableName=table.name, IndexName='vind',
                            SearchVector=[1, 0, 0], TopK=1)
                        assert result.get('SearchResults') and result['SearchResults'][0]['Item']['p'] == p1
                        # Also test the CDC path: the role writes a new item after
                        # the index is ACTIVE and the vector store should pick it up
                        # via the CDC log, even though the role lacks SELECT.
                        p2 = random_string()
                        authorized(lambda: tab.put_item(Item={'p': p2, 'v': [0, 1, 0]}))
                        # The superuser ("table") can see the new data:
                        deadline = time.monotonic() + VECTOR_STORE_TIMEOUT
                        while True:
                            result = table.meta.client.search_vectors(
                                TableName=table.name, IndexName='vind',
                                SearchVector=[0, 1, 0], TopK=1)
                            if result.get('SearchResults') and result['SearchResults'][0]['Item']['p'] == p2:
                                break
                            if time.monotonic() > deadline:
                                pytest.fail('Timed out waiting for vector store to index the item via CDC')
                            time.sleep(0.1)
                        # If we now grant SELECT permissions to the role, it should
                        # be able to search and find both items:
                        with temporary_grant(cql, 'SELECT', cql_table_name(table), role):
                            result = authorized(lambda: tab.meta.client.search_vectors(
                                TableName=tab.name, IndexName='vind',
                                SearchVector=[1, 0, 0], TopK=2))
                            assert {item['Item']['p'] for item in result['SearchResults']} == {p1, p2}
