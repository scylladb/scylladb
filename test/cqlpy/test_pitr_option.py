# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for the cluster config options of point-in-time recovery (PITR), also
# called continuous backup: continuous_backup_enabled and
# continuous_backup_retention_seconds, set at TABLE, KEYSPACE or CLUSTER scope,
# and continuous_backup_location, set at CLUSTER scope.
# See docs/dev/point-in-time-recovery.md.
#
# These options are Scylla extensions, so all tests are scylla_only.
#############################################################################

import re
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import pytest
from cassandra.protocol import ConfigurationException, InvalidRequest, SyntaxException, Unauthorized

from .test_permissions import eventually_authorized, grant
from .util import config_value_context, new_materialized_view, new_session, new_test_keyspace, new_test_table, new_user, unique_name


@pytest.fixture(scope='module', autouse=True)
def all_tests_are_scylla_only(scylla_only):
    pass


ENDPOINT = 'pitr_test_endpoint'
# These tests don't check what is uploaded, so they need no server, and use a
# gs endpoint because it needs no credentials either. Connecting to this address
# always fails, because it is missing the name of a network interface. This error
# is immediate and isn't retried, unlike when a server doesn't answer.
ENDPOINTS = f'[{{"name":"{ENDPOINT}","type":"gs","uri":"http://[fe80::1]:1","credentials_file":"none"}}]'
LOCATION = f'{{"endpoint":"{ENDPOINT}","bucket":"pitr-test-bucket"}}'


# The cluster-scope options that the tests set, each after the ones it needs.
CLUSTER_OPTIONS = ['object_storage_endpoints', 'continuous_backup_location',
                   'continuous_backup_enabled', 'continuous_backup_retention_seconds']


# The cluster-scope options are global state of the shared test server. Run
# the block with all of them unset, and then restore their previous values.
@contextmanager
def cluster_options_unset(cql):
    def unset_all():
        # Each ALTER CLUSTER takes a few milliseconds.
        configs = cluster_configs(cql)
        for option in reversed(CLUSTER_OPTIONS):
            if option in configs:
                cql.execute(f'ALTER CLUSTER WITH {option} = null')
    previous = cluster_configs(cql)
    try:
        unset_all()
        yield
    finally:
        unset_all()
        for option in CLUSTER_OPTIONS:
            if option in previous:
                cql.execute(f'ALTER CLUSTER WITH {option} = %s', [previous[option]])


# A usable continuous_backup_location: an endpoint and a location that names it.
@pytest.fixture(scope='function')
def location(cql):
    with cluster_options_unset(cql):
        cql.execute(f"ALTER CLUSTER WITH object_storage_endpoints = '{ENDPOINTS}'")
        cql.execute(f"ALTER CLUSTER WITH continuous_backup_location = '{LOCATION}'")
        yield


@contextmanager
def new_tablets_keyspace(cql, extra=''):
    with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                           "AND tablets = {'enabled': true}" + extra) as ks:
        yield ks


def table_configs(cql, ks, table):
    rows = list(cql.execute(f"SELECT configs FROM system_schema.scylla_tables WHERE keyspace_name = '{ks}' AND table_name = '{table}'"))
    return dict(rows[0].configs or {}) if rows else {}


def keyspace_configs(cql, ks):
    rows = list(cql.execute(f"SELECT configs FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'"))
    return dict(rows[0].configs or {}) if rows else {}


def cluster_configs(cql):
    rows = list(cql.execute("SELECT configs FROM system_schema.scylla_clusters WHERE cluster_name = 'cluster'"))
    return dict(rows[0].configs or {}) if rows else {}


def warnings_of(result):
    return result.response_future.warnings or []


# Check that continuous_backup_enabled = true is refused at every scope while
# continuous_backup_location is unset, and that false is accepted.
def test_enabling_needs_location(cql):
    with cluster_options_unset(cql), new_tablets_keyspace(cql) as ks:
        with new_test_table(cql, ks, 'p int PRIMARY KEY') as table:
            with pytest.raises(ConfigurationException, match='continuous_backup_location'):
                cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')
            with pytest.raises(ConfigurationException, match='continuous_backup_location'):
                cql.execute(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = true')
            with pytest.raises(ConfigurationException, match='continuous_backup_location'):
                cql.execute('ALTER CLUSTER WITH continuous_backup_enabled = true')
            with pytest.raises(ConfigurationException, match='continuous_backup_location'):
                cql.execute(f'CREATE TABLE {ks}.t2 (p int PRIMARY KEY) WITH continuous_backup_enabled = true')
            # Disabling needs no location.
            cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = false')
            assert table_configs(cql, ks, table.split('.')[1]).get('continuous_backup_enabled') == 'false'
            assert cluster_configs(cql).get('continuous_backup_enabled') is None


# Check that continuous_backup_location is refused when it names an endpoint
# that is not in object_storage_endpoints, and that the previous value stays.
def test_location_needs_known_endpoint(cql):
    with cluster_options_unset(cql):
        # Check that the endpoint must be defined before the location.
        with pytest.raises(InvalidRequest, match=ENDPOINT):
            cql.execute(f"ALTER CLUSTER WITH continuous_backup_location = '{LOCATION}'")
        assert cluster_configs(cql).get('continuous_backup_location') is None
        cql.execute(f"ALTER CLUSTER WITH object_storage_endpoints = '{ENDPOINTS}'")
        cql.execute(f"ALTER CLUSTER WITH continuous_backup_location = '{LOCATION}'")
        # Check that a location that is already set can't be changed to an
        # unknown endpoint.
        with pytest.raises(InvalidRequest, match='no_such_endpoint'):
            cql.execute('ALTER CLUSTER WITH continuous_backup_location = \'{"endpoint":"no_such_endpoint","bucket":"b"}\'')
        assert cluster_configs(cql)['continuous_backup_location'] == LOCATION


# Check that the endpoint that continuous_backup_location names can't be
# removed from object_storage_endpoints while the location is set.
def test_location_endpoint_cannot_be_removed(cql, location):
    other = ENDPOINTS.replace(ENDPOINT, 'other_endpoint')
    with pytest.raises(InvalidRequest, match=f"continuous_backup_location.*'{ENDPOINT}'"):
        cql.execute(f"ALTER CLUSTER WITH object_storage_endpoints = '{other}'")
    with pytest.raises(InvalidRequest, match=f"continuous_backup_location.*'{ENDPOINT}'"):
        cql.execute('ALTER CLUSTER WITH object_storage_endpoints = null')
    # Check that a list that still has the endpoint is accepted.
    both = ENDPOINTS[:-1] + ',' + other[1:]
    cql.execute(f"ALTER CLUSTER WITH object_storage_endpoints = '{both}'")
    # Check that the endpoint can be removed once the location is.
    cql.execute('ALTER CLUSTER WITH continuous_backup_location = null')
    cql.execute(f"ALTER CLUSTER WITH object_storage_endpoints = '{other}'")


# Check that continuous_backup_location can't be changed or removed while
# continuous_backup_enabled is true at any scope, because the backups would be
# split between two places.
def test_location_cannot_change_while_enabled(cql, location):
    other = LOCATION.replace('pitr-test-bucket', 'other-bucket')
    def check_refused(where):
        for value in [other, None]:
            with pytest.raises(InvalidRequest, match=f'continuous_backup_location.*continuous_backup_enabled.*{where}'):
                cql.execute('ALTER CLUSTER WITH continuous_backup_location = %s', [value])
        assert cluster_configs(cql)['continuous_backup_location'] == LOCATION
        # Setting the same location again changes nothing, so it is allowed.
        cql.execute('ALTER CLUSTER WITH continuous_backup_location = %s', [LOCATION])
    with new_tablets_keyspace(cql) as ks, new_test_table(cql, ks, 'p int PRIMARY KEY') as table:
        cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')
        check_refused(f'table {table}')
        cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = false')
        cql.execute(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = true')
        check_refused(f'keyspace {ks}')
        cql.execute(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = null')
        cql.execute('ALTER CLUSTER WITH continuous_backup_enabled = true')
        check_refused('the cluster')
        # Check that it can be changed once continuous backup is disabled.
        cql.execute('ALTER CLUSTER WITH continuous_backup_enabled = false')
        cql.execute('ALTER CLUSTER WITH continuous_backup_location = %s', [other])
        assert cluster_configs(cql)['continuous_backup_location'] == other


# Check that ALTER KEYSPACE can't set durable_writes = false while a table of
# the keyspace has PITR, because PITR needs the commitlog.
def test_durable_writes_cannot_be_disabled(cql, location):
    with new_tablets_keyspace(cql) as ks, new_test_table(cql, ks, 'p int PRIMARY KEY') as table:
        def durable_writes():
            return cql.execute(f"SELECT durable_writes FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'").one().durable_writes
        alter = f'ALTER KEYSPACE {ks} WITH durable_writes = false'
        # PITR of the table may be set at any scope.
        cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')
        with pytest.raises(InvalidRequest, match=f'{table}.*durable_writes'):
            cql.execute(alter)
        cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = null')
        cql.execute('ALTER CLUSTER WITH continuous_backup_enabled = true')
        with pytest.raises(InvalidRequest, match=f'{table}.*durable_writes'):
            cql.execute(alter)
        assert durable_writes()
        # Check that it is allowed when the same statement disables PITR.
        cql.execute(f'{alter} AND continuous_backup_enabled = false')
        assert not durable_writes()


# Check that each scope stores continuous_backup_enabled and
# continuous_backup_retention_seconds once a location is set, and that
# "= null" removes them again.
def test_options_at_each_scope(cql, location):
    with new_tablets_keyspace(cql) as ks:
        with new_test_table(cql, ks, 'p int PRIMARY KEY') as table:
            name = table.split('.')[1]
            cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true AND continuous_backup_retention_seconds = 86400')
            assert table_configs(cql, ks, name) == {'continuous_backup_enabled': 'true', 'continuous_backup_retention_seconds': '86400'}
            cql.execute(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = true AND continuous_backup_retention_seconds = 7200')
            assert keyspace_configs(cql, ks) == {'continuous_backup_enabled': 'true', 'continuous_backup_retention_seconds': '7200'}
            cql.execute('ALTER CLUSTER WITH continuous_backup_enabled = true')
            cql.execute('ALTER CLUSTER WITH continuous_backup_retention_seconds = 3600')
            configs = cluster_configs(cql)
            assert configs['continuous_backup_enabled'] == 'true'
            assert configs['continuous_backup_retention_seconds'] == '3600'

            cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = null AND continuous_backup_retention_seconds = null')
            assert table_configs(cql, ks, name) == {}
        with new_test_table(cql, ks, 'p int PRIMARY KEY', 'WITH continuous_backup_enabled = true') as table:
            assert table_configs(cql, ks, table.split('.')[1]) == {'continuous_backup_enabled': 'true'}


# Check that continuous_backup_retention_seconds must be positive and at most
# ten years.
def test_retention_range(cql):
    with new_tablets_keyspace(cql) as ks:
        with new_test_table(cql, ks, 'p int PRIMARY KEY') as table:
            for bad in ['0', '-1', '315360001']:
                with pytest.raises((ConfigurationException, InvalidRequest), match='continuous_backup_retention_seconds'):
                    cql.execute(f'ALTER TABLE {table} WITH continuous_backup_retention_seconds = {bad}')
            for good in ['1', '315360000']:
                cql.execute(f'ALTER TABLE {table} WITH continuous_backup_retention_seconds = {good}')


# Check that a keyspace or a table can be given a longer retention than the
# cluster's, but with a warning, because it has no effect.
def test_retention_longer_than_cluster(cql):
    with cluster_options_unset(cql), new_tablets_keyspace(cql) as ks, new_test_table(cql, ks, 'p int PRIMARY KEY') as table:
        cql.execute('ALTER CLUSTER WITH continuous_backup_retention_seconds = 86400')
        for statement in [f'ALTER TABLE {table}', f'ALTER KEYSPACE {ks}', f'CREATE TABLE {ks}.%s (p int PRIMARY KEY)']:
            statement += ' WITH continuous_backup_retention_seconds = '
            assert warnings_of(cql.execute(statement.replace('%s', unique_name()) + '86400')) == []
            [warning] = warnings_of(cql.execute(statement.replace('%s', unique_name()) + '86401'))
            assert 'continuous_backup_retention_seconds is 86400 for the whole cluster' in warning
        assert table_configs(cql, ks, table.split('.')[1])['continuous_backup_retention_seconds'] == '86401'


# Check that the directory of this cluster in continuous_backup_location is
# chosen when the location is first set, and never changes, and that users can't
# set it or see it in DESCRIBE, whose output may be replayed in another cluster.
def test_backup_directory(cql, location):
    name = cql.execute('SELECT cluster_name FROM system.local').one().cluster_name
    directory = cluster_configs(cql)['continuous_backup_directory']
    name = re.sub('[^A-Za-z0-9_-]', '_', name[:64])
    created = re.fullmatch(f'{name}-([0-9-]{{10}}T[0-9]{{4}})Z-[0-9a-f]{{8}}', directory).group(1)
    created = datetime.strptime(created, '%Y-%m-%dT%H%M').replace(tzinfo=timezone.utc)
    assert timedelta(0) <= datetime.now(timezone.utc) - created < timedelta(days=1)
    for value in ["'x'", 'null']:
        with pytest.raises(InvalidRequest, match="Unknown cluster config option 'continuous_backup_directory'"):
            cql.execute(f'ALTER CLUSTER WITH continuous_backup_directory = {value}')
    description = ''.join(row.create_statement for row in cql.execute('DESC SCHEMA WITH INTERNALS'))
    assert 'continuous_backup_location' in description
    assert 'continuous_backup_directory' not in description
    cql.execute('ALTER CLUSTER WITH continuous_backup_location = null')
    cql.execute(f"ALTER CLUSTER WITH continuous_backup_location = '{LOCATION}'")
    assert cluster_configs(cql)['continuous_backup_directory'] == directory


# Check that continuous_backup_location must be a JSON object with a
# non-empty endpoint and bucket, an optional prefix, and nothing else; and
# that it is stored in a canonical form, without an empty prefix.
def test_location_validation(cql):
    with cluster_options_unset(cql):
        for bad in ['not json', '[]', '{}', '{"endpoint":"e"}', '{"bucket":"b"}',
                    '{"endpoint":"","bucket":"b"}', '{"endpoint":"e","bucket":""}',
                    '{"endpoint":"e","bucket":"b","region":"r"}', '{"endpoint":"e","bucket":7}',
                    '{"endpoint":"e","bucket":"b","bucket":"c"}']:
            with pytest.raises(InvalidRequest, match='continuous_backup_location'):
                cql.execute(f"ALTER CLUSTER WITH continuous_backup_location = '{bad}'")
        cql.execute(f"ALTER CLUSTER WITH object_storage_endpoints = '{ENDPOINTS}'")
        cql.execute(f'ALTER CLUSTER WITH continuous_backup_location = \'{{ "bucket": "b", "prefix": "", "endpoint": "{ENDPOINT}" }}\'')
        assert cluster_configs(cql)['continuous_backup_location'] == f'{{"endpoint":"{ENDPOINT}","bucket":"b"}}'
        cql.execute(f'ALTER CLUSTER WITH continuous_backup_location = \'{{"prefix":"p/q","bucket":"b","endpoint":"{ENDPOINT}"}}\'')
        assert cluster_configs(cql)['continuous_backup_location'] == f'{{"endpoint":"{ENDPOINT}","bucket":"b","prefix":"p/q"}}'


# Check that continuous_backup_location is CLUSTER-scope only.
def test_location_is_cluster_scope_only(cql):
    with new_tablets_keyspace(cql) as ks:
        with pytest.raises((ConfigurationException, InvalidRequest, SyntaxException)):
            cql.execute(f"ALTER KEYSPACE {ks} WITH continuous_backup_location = '{LOCATION}'")


# Check that an explicit continuous_backup_enabled = true at TABLE scope is
# refused for each kind of table that can't have PITR.
def test_unsupported_tables_refused(cql, location):
    # A keyspace that doesn't use tablets.
    with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                           "AND tablets = {'enabled': false}") as ks:
        with new_test_table(cql, ks, 'p int PRIMARY KEY') as table:
            with pytest.raises(ConfigurationException, match='tablets'):
                cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')
        with pytest.raises(ConfigurationException, match='tablets'):
            cql.execute(f'CREATE TABLE {ks}.t2 (p int PRIMARY KEY) WITH continuous_backup_enabled = true')
    # A keyspace whose writes skip the commitlog.
    with new_tablets_keyspace(cql, ' AND durable_writes = false') as ks:
        with new_test_table(cql, ks, 'p int PRIMARY KEY') as table:
            with pytest.raises(ConfigurationException, match='durable_writes'):
                cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')
    # A keyspace whose sstables are in object storage. By default it can't be
    # created while other tests have keyspaces in local storage.
    with config_value_context(cql, 'restrict_mixed_storage_clusters', 'false'):
        with new_tablets_keyspace(cql, f" AND storage = {{'type': 'GS', 'bucket': 'b', 'endpoint': '{ENDPOINT}'}}") as ks:
            with pytest.raises(ConfigurationException, match='object storage'):
                cql.execute(f'CREATE TABLE {ks}.t (p int PRIMARY KEY) WITH continuous_backup_enabled = true')
    with new_tablets_keyspace(cql) as ks:
        # A counter table.
        with new_test_table(cql, ks, 'p int PRIMARY KEY, c counter') as table:
            with pytest.raises(ConfigurationException, match='counter'):
                cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')
        # A table with the logstor storage engine.
        with new_test_table(cql, ks, 'p int PRIMARY KEY, v int', "WITH storage_engine = 'logstor'") as table:
            with pytest.raises(ConfigurationException, match='logstor'):
                cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')
        # A materialized view: views refuse every cluster config option.
        with new_test_table(cql, ks, 'p int PRIMARY KEY, v int') as table:
            with new_materialized_view(cql, table, '*', 'v, p', 'v IS NOT NULL AND p IS NOT NULL') as mv:
                with pytest.raises((ConfigurationException, InvalidRequest)):
                    cql.execute(f'ALTER MATERIALIZED VIEW {mv} WITH continuous_backup_enabled = true')
        # A CDC log table. Its base table is not affected.
        with new_test_table(cql, ks, 'p int PRIMARY KEY, v int', "WITH cdc = {'enabled': true}") as table:
            with pytest.raises(ConfigurationException, match='CDC log'):
                cql.execute(f'ALTER TABLE {table}_scylla_cdc_log WITH continuous_backup_enabled = true')
            cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')


# The same, for a table of a strongly consistent keyspace.
def test_strongly_consistent_table_refused(cql, location, sc_keyspace):
    with new_test_table(cql, sc_keyspace, 'p int PRIMARY KEY, v int') as table:
        with pytest.raises(ConfigurationException, match='strongly consistent'):
            cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')


# Check that continuous_backup_enabled = true at KEYSPACE or CLUSTER scope is
# accepted even where some tables can't have PITR.
def test_unsupported_tables_skipped(cql, location):
    with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                           "AND tablets = {'enabled': false}") as ks:
        cql.execute(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = true')
        assert keyspace_configs(cql, ks) == {'continuous_backup_enabled': 'true'}
    with new_tablets_keyspace(cql) as ks:
        with new_test_table(cql, ks, 'p int PRIMARY KEY, c counter'):
            cql.execute(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = true')
            assert keyspace_configs(cql, ks) == {'continuous_backup_enabled': 'true'}
            cql.execute('ALTER CLUSTER WITH continuous_backup_enabled = true')
            assert cluster_configs(cql)['continuous_backup_enabled'] == 'true'


# Check the warning when continuous backup begins for a table whose encryption key
# is in a local file, which other nodes may not have: any statement that enables
# it for this table, or changes the key while it's enabled, returns the warning.
# test/cluster/test_pitr_encryption.py tests that it also says which nodes have
# different keys.
def test_local_encryption_key_warning(cql, location, tmp_path):
    def encryption(name):
        return f"scylla_encryption_options = {{'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{tmp_path}/{name}'}}"

    def warned_about(statement):
        """Which tables the warning mentions, or None if there is no warning"""
        found = [w for w in warnings_of(cql.execute(statement)) if 'LocalFileSystemKeyProviderFactory' in w]
        assert len(found) <= 1
        if not found:
            return None
        # This is the only node.
        assert "don't have the same key" not in found[0] and 'could not be checked' not in found[0]
        return [table for table in (encrypted, plain, new) if table in found[0]]

    with new_tablets_keyspace(cql) as ks:
        encrypted, plain, new = (f'{ks}.{name}' for name in ('encrypted', 'plain', 'new'))
        on, off = 'continuous_backup_enabled = true', 'continuous_backup_enabled = false'
        assert warned_about(f'CREATE TABLE {plain} (p int PRIMARY KEY) WITH {on}') is None
        assert warned_about(f'CREATE TABLE {encrypted} (p int PRIMARY KEY) WITH {encryption("key1")}') is None
        assert warned_about(f'ALTER TABLE {encrypted} WITH {on}') == [encrypted]
        assert warned_about(f"ALTER TABLE {encrypted} WITH comment = 'x'") is None
        assert warned_about(f'ALTER TABLE {encrypted} WITH {encryption("key2")}') == [encrypted]
        assert warned_about(f'ALTER TABLE {encrypted} WITH {off}') is None
        assert warned_about(f'ALTER TABLE {encrypted} WITH {encryption("key1")}') is None
        assert warned_about(f'ALTER TABLE {encrypted} WITH {encryption("key2")} AND {on}') == [encrypted]
        assert warned_about(f'CREATE TABLE {new} (p int PRIMARY KEY) WITH {encryption("key1")} AND {on}') == [new]
        cql.execute(f'DROP TABLE {new}')
        # The same when the option is set for the whole keyspace or cluster.
        for scope in (f'KEYSPACE {ks}', 'CLUSTER'):
            assert warned_about(f'ALTER {scope} WITH {on}') == [encrypted]
            assert warned_about(f'CREATE TABLE {new} (p int PRIMARY KEY) WITH {encryption("key1")}') == [new]
            cql.execute(f'DROP TABLE {new}')
            assert warned_about(f'CREATE TABLE {new} (p int PRIMARY KEY) WITH {encryption("key1")} AND {off}') is None
            cql.execute(f'DROP TABLE {new}')
            assert warned_about(f'CREATE TABLE {new} (p int PRIMARY KEY)') is None
            cql.execute(f'DROP TABLE {new}')
            assert warned_about(f'ALTER {scope} WITH continuous_backup_enabled = null') is None


# Check that continuous_backup_enabled = true at KEYSPACE or CLUSTER scope
# returns a warning that names the tables that can't have PITR, except the
# tables that Scylla created to serve another table.
def test_unsupported_tables_warning(cql, location):
    with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                           "AND tablets = {'enabled': false}") as ks:
        warnings = warnings_of(cql.execute(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = true'))
        assert any('tablets' in w and ks in w for w in warnings)
        new_ks = unique_name()
        try:
            warnings = warnings_of(cql.execute(f"CREATE KEYSPACE {new_ks} WITH replication = "
                "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'enabled': false} AND continuous_backup_enabled = true"))
            assert any('tablets' in w and new_ks in w for w in warnings)
        finally:
            cql.execute(f'DROP KEYSPACE IF EXISTS {new_ks}')
    with new_tablets_keyspace(cql) as ks:
        with new_test_table(cql, ks, 'p int PRIMARY KEY, c counter') as counters, \
                new_test_table(cql, ks, 'p int PRIMARY KEY', "WITH cdc = {'enabled': true}") as table:
            # A lightweight transaction creates the table that holds its state.
            cql.execute(f'INSERT INTO {table} (p) VALUES (1) IF NOT EXISTS')
            name = table.split('.')[1]
            tables = {row.table_name for row in cql.execute(f"SELECT table_name FROM system_schema.tables WHERE keyspace_name = '{ks}'")}
            assert {name, f'{name}_scylla_cdc_log', f'{name}$paxos'} <= tables
            warnings = warnings_of(cql.execute(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = true'))
            assert any(counters in w and 'counter' in w for w in warnings)
            assert not any(table in w for w in warnings)
            # The cluster may have other unsupported tables, and only the first
            # ones are listed, so counters might not be.
            warnings = warnings_of(cql.execute('ALTER CLUSTER WITH continuous_backup_enabled = true'))
            assert any("table(s) that don't support it" in w for w in warnings)
            assert not any(table in w for w in warnings)
        # Check that the warning is about the keyspace as the statement leaves
        # it, when the same statement changes what its tables support.
        cql.execute('ALTER CLUSTER WITH continuous_backup_enabled = null')
        cql.execute(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = null')
        with new_test_table(cql, ks, 'p int PRIMARY KEY'):
            warnings = warnings_of(cql.execute(f'ALTER KEYSPACE {ks} WITH durable_writes = false AND continuous_backup_enabled = true'))
            assert any('durable_writes' in w and ks in w for w in warnings)
            warnings = warnings_of(cql.execute(f'ALTER KEYSPACE {ks} WITH durable_writes = true AND continuous_backup_enabled = true'))
            assert not any('ontinuous backup' in w for w in warnings)


# Check that enabling continuous backup, or setting its retention, for a table
# or a keyspace needs the MODIFY permission on ALL OBJECT STORAGE in addition
# to the permission to create or alter the table or keyspace, and that
# disabling it or removing the options doesn't.
def test_permissions(cql, location):
    replication = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}"
    with new_tablets_keyspace(cql) as ks, new_test_table(cql, ks, 'p int PRIMARY KEY') as table:
        new_ks = unique_name()
        with new_user(cql) as user, new_session(cql, user) as session:
            grant(cql, 'CREATE', 'ALL KEYSPACES', user)
            grant(cql, 'ALTER', 'ALL KEYSPACES', user)
            allowed = [
                f'ALTER TABLE {table} WITH continuous_backup_enabled = false',
                f'ALTER TABLE {table} WITH continuous_backup_enabled = null AND continuous_backup_retention_seconds = null',
                f"ALTER TABLE {table} WITH comment = 'hello'",
                f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = false',
                f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = null AND continuous_backup_retention_seconds = null',
                f'CREATE TABLE {ks}.disabled (p int PRIMARY KEY) WITH continuous_backup_enabled = false',
            ]
            refused = [
                f'ALTER TABLE {table} WITH continuous_backup_enabled = true',
                f"ALTER TABLE {table} WITH continuous_backup_enabled = 'TRUE'",
                f'ALTER TABLE {table} WITH continuous_backup_retention_seconds = 86400',
                f'ALTER TABLE {table} WITH continuous_backup_enabled = false AND continuous_backup_retention_seconds = 86400',
                f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = true',
                f'ALTER KEYSPACE {ks} WITH continuous_backup_retention_seconds = 86400',
                f'CREATE TABLE {ks}.enabled (p int PRIMARY KEY) WITH continuous_backup_enabled = true',
                f'CREATE KEYSPACE {new_ks} {replication} AND continuous_backup_enabled = true',
            ]
            try:
                # Check what is allowed without the permission. This also shows
                # that the grants above have taken effect, so the statements
                # after it are refused for lack of the other permission.
                for statement in allowed:
                    eventually_authorized(lambda: session.execute(statement))
                for statement in refused:
                    with pytest.raises(Unauthorized, match='MODIFY.*object storage'):
                        session.execute(statement)
                # Check that the same statements are allowed with it.
                grant(cql, 'MODIFY', 'ALL OBJECT STORAGE', user)
                for statement in refused:
                    eventually_authorized(lambda: session.execute(statement))
            finally:
                cql.execute(f'DROP KEYSPACE IF EXISTS {new_ks}')


# Check that DESCRIBE SCHEMA output can be replayed: each of the options
# object_storage_endpoints, continuous_backup_location and
# continuous_backup_enabled needs the previous one, so they must be printed in
# this order.
def test_describe_schema_can_be_replayed(cql, location):
    cql.execute('ALTER CLUSTER WITH continuous_backup_enabled = true')
    stored = cluster_configs(cql)
    for query in ['DESCRIBE SCHEMA', 'DESCRIBE SCHEMA WITH INTERNALS']:
        # A comment at the end of a statement must be followed by a newline.
        statements = [line + '\n' for row in cql.execute(query) if row.type in ('cluster_config', 'schema_prerequisite')
                      for line in row.create_statement.splitlines()]
        for option in ['continuous_backup_enabled', 'continuous_backup_location', 'object_storage_endpoints']:
            assert any(f'WITH {option} = ' in s for s in statements), (query, option)
            cql.execute(f'ALTER CLUSTER WITH {option} = null')
        for statement in statements:
            cql.execute(statement)
        assert cluster_configs(cql) == stored, query
