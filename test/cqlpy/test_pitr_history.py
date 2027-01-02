# Copyright 2027-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for the history of the tables that have continuous backup
# (point-in-time recovery, PITR): their schemas, and when each of them was
# backed up. Scylla keeps it in system tables, and also saves it in the object
# storage, next to the data. See docs/dev/point-in-time-recovery.md.
#
# Tests that read the object storage need an S3 server. test.py starts one, and
# test/cqlpy/run does it only with "--mock-s3"; without it these tests are
# skipped.
#
# This is a Scylla extension, so all tests are scylla_only.
#############################################################################

import json

import pytest
import requests

from .nodetool import rest_api_url
from .test_pitr_option import location, new_tablets_keyspace
from .test_pitr_restore import PITR, backup_periods, new_s3_location, new_source_table, s3_location, wait_for_snapshot
from .util import ScyllaMetrics, new_type, unique_name


@pytest.fixture(scope='module', autouse=True)
def all_tests_are_scylla_only(scylla_only):
    pass


# Check that each command that changes the history of a table also changes
# last_change_writetime in its last row of system.continuous_backup_periods, so
# reading this small table is enough to find what changed. Other commands
# should not change it.
def test_last_change(cql, location):
    with new_tablets_keyspace(cql) as ks, new_type(cql, ks, '(a int)') as type_name:
        with new_source_table(cql, ks, f'p int PRIMARY KEY, t frozen<{type_name}>', PITR) as table, \
                new_source_table(cql, ks, 'p int PRIMARY KEY', PITR) as other:
            def last_change(table):
                return backup_periods(cql, table)[-1].last_change_writetime

            other_change = last_change(other)
            assert last_change(table) == backup_periods(cql, table)[-1].start_writetime
            index = unique_name()
            view = f'{ks}.{unique_name()}'
            for command in [f'ALTER TABLE {table} ADD x int',
                            f"ALTER TABLE {table} WITH comment = 'hello'",
                            f'ALTER TYPE {type_name} ADD b int',
                            f'CREATE INDEX {index} ON {table} (x)',
                            f'DROP INDEX {ks}.{index}',
                            f'CREATE MATERIALIZED VIEW {view} AS SELECT * FROM {table} WHERE p IS NOT NULL AND x IS NOT NULL PRIMARY KEY (x, p)',
                            f"ALTER MATERIALIZED VIEW {view} WITH comment = 'hello'",
                            f'DROP MATERIALIZED VIEW {view}',
                            f'TRUNCATE {table}',
                            # This changes both the schema and the period.
                            f"ALTER TABLE {table} WITH comment = 'bye' AND continuous_backup_enabled = false",
                            f"ALTER TABLE {table} WITH comment = 'again' AND continuous_backup_enabled = true"]:
                before = last_change(table)
                cql.execute(command)
                assert last_change(table) > before, command
            for command in [f'INSERT INTO {table} (p) VALUES (1)', f'CREATE TABLE {ks}.{unique_name()} (p int PRIMARY KEY)']:
                before = last_change(table)
                cql.execute(command)
                assert last_change(table) == before, command
            # Nothing above is about the other table.
            assert last_change(other) == other_change
            # The period ended, so its row must expire as a whole, also if the
            # same command changed the schema.
            cql.execute(f"ALTER TABLE {table} WITH comment = 'end' AND continuous_backup_enabled = false")
            ended = backup_periods(cql, table)[-1]
            name = table.split('.')[1]
            ttl = cql.execute('SELECT TTL(table_id) AS a, TTL(last_change_writetime) AS b FROM system.continuous_backup_periods '
                f"WHERE keyspace_name = '{ks}' AND table_name = '{name}' AND start_writetime = {ended.start_writetime}").one()
            assert ttl.a and ttl.b
            # The schema of a table that isn't backed up doesn't matter.
            cql.execute(f"ALTER TABLE {table} WITH comment = 'later'")
            assert last_change(table) == ended.last_change_writetime
            # Dropping it does.
            cql.execute(f'DROP TABLE {table}')
            assert last_change(table) > ended.last_change_writetime


# The sum of a metric of point-in-time recovery over the shards.
def metric(cql, name):
    return ScyllaMetrics.query(cql).get(f'scylla_pitr_{name}')


# The names of the objects in this location, after the given prefix.
def object_names(s3_server, location, prefix):
    prefix = f'{location}/{prefix}'
    bucket = s3_server.get_resource().Bucket(s3_server.bucket_name)
    return sorted(o.key.removeprefix(prefix) for o in bucket.objects.filter(Prefix=prefix))


# The contents of an object, which must have the version of its format.
def read_object(s3_server, location, name):
    contents = json.loads(s3_server.get_resource().Object(s3_server.bucket_name, f'{location}/{name}').get()['Body'].read())
    assert contents['version'] == 1
    return contents


# What is saved about the last table with this name: its periods.
def saved_periods(s3_server, location, table):
    prefix = 'tables/' + table.replace('.', '/') + '/'
    last = max(object_names(s3_server, location, prefix), key=lambda name: name.split('_')[1])
    return read_object(s3_server, location, prefix + last)['periods']


# The saved definitions of the last table with this name, from the oldest.
def saved_definitions(s3_server, location, table, table_id):
    prefix = 'schemas/' + table.replace('.', '/') + f'/{table_id}/'
    return [read_object(s3_server, location, prefix + name) for name in object_names(s3_server, location, prefix)]


# Saves everything now, instead of waiting for the next time, which may be after
# 30 seconds. Returns the last row about the table in
# system.continuous_backup_periods.
def save(cql, table):
    requests.post(f'{rest_api_url(cql)}/storage_service/continuous_backup/sync').raise_for_status()
    return backup_periods(cql, table)[-1]


# Check that the object storage gets each definition that a table had, as CQL
# statements, and since when, and that an old one isn't changed or written
# again.
def test_saved_definitions(cql, s3_server, s3_location):
    with new_tablets_keyspace(cql) as ks, new_type(cql, ks, '(a int)') as type_name:
        with new_source_table(cql, ks, f'p int PRIMARY KEY, t frozen<{type_name}>', PITR) as table:
            def check(count):
                last = save(cql, table)
                definitions = saved_definitions(s3_server, s3_location, table, last.table_id)
                assert len(definitions) == count
                assert all(d['keyspace_name'] == ks and f"{ks}.{d['table_name']}" == table and d['table_id'] == str(last.table_id) for d in definitions)
                return last, definitions

            period, [first] = check(1)
            assert first['since_writetime'] == period.start_writetime
            assert first['types'] == [f'CREATE TYPE {type_name} (\n    a int\n);']
            assert first['table'].startswith(f'CREATE TABLE {table} (')
            assert str(period.table_id) in first['table']
            assert first['indexes'] == first['views'] == []
            cql.execute(f'ALTER TABLE {table} ADD x int')
            last, [same, second] = check(2)
            assert same == first
            assert second['since_writetime'] == last.last_change_writetime
            assert 'x int' in second['table'] and 'x int' not in first['table']
            cql.execute(f'ALTER TYPE {type_name} ADD b int')
            _, [*same, third] = check(3)
            assert same == [first, second]
            assert 'b int' in third['types'][0]
            index = unique_name()
            cql.execute(f'CREATE INDEX {index} ON {table} (x)')
            assert check(4)[1][-1]['indexes'][0].startswith(f'CREATE INDEX {index} ON {table}')
            view = f'{ks}.{unique_name()}'
            cql.execute(f'CREATE MATERIALIZED VIEW {view} AS SELECT * FROM {table} WHERE p IS NOT NULL AND x IS NOT NULL PRIMARY KEY (x, p)')
            assert check(5)[1][-1]['views'][0].startswith(f'CREATE MATERIALIZED VIEW {view} AS')
            # These don't change the definition.
            cql.execute(f'TRUNCATE {table}')
            check(5)
            # Without continuous backup, the changes are not saved. When it is
            # enabled again, the definition is.
            cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = false')
            cql.execute(f'DROP MATERIALIZED VIEW {view}')
            check(5)
            cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')
            last, [*_, sixth] = check(6)
            assert sixth['since_writetime'] == last.start_writetime
            assert sixth['views'] == []


# Check that the object storage also gets definitions that were already replaced
# when they were saved, because several changes were made quickly.
def test_saved_definitions_quick_changes(cql, s3_server, s3_location):
    with new_tablets_keyspace(cql) as ks, new_source_table(cql, ks, 'p int PRIMARY KEY', PITR) as table:
        times = [backup_periods(cql, table)[-1].last_change_writetime]
        for i in range(10):
            cql.execute(f'ALTER TABLE {table} ADD x{i} int')
            times.append(backup_periods(cql, table)[-1].last_change_writetime)
        cql.execute(f'DROP TABLE {table}')
        table_id = save(cql, table).table_id
        definitions = saved_definitions(s3_server, s3_location, table, table_id)
        assert [d['since_writetime'] for d in definitions] == times
        for n, d in enumerate(definitions):
            assert [f'x{i} int' in d['table'] for i in range(10)] == [i < n for i in range(10)]


# Check that the object storage has the same periods of each table as
# system.continuous_backup_periods, after each command that changes them, and
# only the last version of them.
def test_saved_periods(cql, s3_server, s3_location):
    def check():
        save(cql, table)
        rows = backup_periods(cql, table)
        saved = saved_periods(s3_server, s3_location, table)
        for row, period in zip(rows, saved, strict=True):
            # Periods that ended are forgotten after the retention period.
            assert ('forget_after_ms' in period) == (row.end_writetime is not None)
            period.pop('forget_after_ms', None)
            assert period == {name: value for name, value in row._asdict().items() if value is not None and name not in
                              ['keyspace_name', 'table_name', 'table_id', 'location', 'last_base_writetime', 'last_change_writetime']}
        # The older versions were deleted.
        assert len(object_names(s3_server, s3_location, 'tables/' + table.replace('.', '/') + '/')) == 1

    with new_tablets_keyspace(cql) as ks, new_source_table(cql, ks, 'p int PRIMARY KEY') as table:
        cql.execute(f'INSERT INTO {table} (p) VALUES (1)')
        cql.execute(f'ALTER TABLE {table} {PITR}')
        check()
        # The table can be restored only from here.
        wait_for_snapshot(cql, table)
        check()
        assert 'first_base_writetime' in saved_periods(s3_server, s3_location, table)[0]
        for command in [f'TRUNCATE {table}', f'ALTER TABLE {table} WITH continuous_backup_enabled = false', f'ALTER TABLE {table} {PITR}', f'DROP TABLE {table}']:
            cql.execute(command)
            check()
        assert 'drop_writetime' in saved_periods(s3_server, s3_location, table)[-1]


# Check that a table without continuous backup isn't saved, and neither is its
# keyspace.
def test_only_tables_with_backup_are_saved(cql, s3_server, s3_location):
    with new_tablets_keyspace(cql) as ks, new_tablets_keyspace(cql) as other_ks:
        with new_source_table(cql, other_ks, 'p int PRIMARY KEY'), new_source_table(cql, ks, 'p int PRIMARY KEY'), \
                new_source_table(cql, ks, 'p int PRIMARY KEY', PITR) as table:
            save(cql, table)
            assert [name.rsplit('/', 1)[0] for name in object_names(s3_server, s3_location, 'tables/')] == [table.replace('.', '/')]
            assert [name.rsplit('/', 2)[0] for name in object_names(s3_server, s3_location, 'schemas/')] == [table.replace('.', '/')]
            assert [name.rsplit('_', 1)[0] for name in object_names(s3_server, s3_location, 'keyspaces/')] == [ks]


# Check that the object storage has the last definition of a keyspace, also after
# it returned to an older one.
def test_saved_keyspace(cql, s3_server, s3_location):
    with new_tablets_keyspace(cql) as ks, new_source_table(cql, ks, 'p int PRIMARY KEY', PITR) as table:
        def check():
            save(cql, table)
            [name] = object_names(s3_server, s3_location, 'keyspaces/')
            statement = read_object(s3_server, s3_location, f'keyspaces/{name}')['keyspace']
            assert statement == cql.execute(f'DESC KEYSPACE {ks}').one().create_statement
            return name, statement

        dc = cql.execute('SELECT data_center FROM system.local').one().data_center
        alter = f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', '{dc}': %d}}"
        check()
        cql.execute(alter % 0)
        without_replicas = check()
        cql.execute(alter % 1)
        with_replica = check()
        assert with_replica != without_replicas
        cql.execute(alter % 0)
        assert check() == without_replicas


# Check that if the object storage has a problem, all the changes that were made
# meanwhile, also of a table that was dropped, are saved when it is solved. Here,
# the bucket doesn't exist yet.
def test_saved_after_failure(cql, s3_server):
    bucket = unique_name().replace('_', '-')
    with new_tablets_keyspace(cql) as ks, new_s3_location(cql, s3_server, bucket) as location:
        with new_source_table(cql, ks, 'p int PRIMARY KEY', PITR) as table:
            cql.execute(f'ALTER TABLE {table} ADD x int')
            errors = metric(cql, 'saved_history_errors')
            with pytest.raises(requests.HTTPError):
                save(cql, table)
            assert metric(cql, 'saved_history_errors') > errors
            assert metric(cql, 'saved_history_age_seconds') > 0
            cql.execute(f'DROP TABLE {table}')
            s3_server.get_resource().create_bucket(Bucket=bucket)
            table_id = save(cql, table).table_id
            bucket_objects = s3_server.get_resource().Bucket(bucket).objects
            path = table.replace('.', '/')
            assert len(list(bucket_objects.filter(Prefix=f'{location}/schemas/{path}/{table_id}/'))) == 2
            [periods] = bucket_objects.filter(Prefix=f'{location}/tables/{path}/')
            assert 'drop_writetime' in json.loads(periods.get()['Body'].read())['periods'][0]
            bucket_objects.delete()
            s3_server.get_resource().Bucket(bucket).delete()


# Check that when continuous_backup_location is changed, what wasn't uploaded yet
# is uploaded to the old location: the last writes of a table whose continuous
# backup was just disabled, and the change of its history. Nothing about this
# table is written to the new location.
def test_last_upload_to_old_location(cql, s3_server):
    with new_tablets_keyspace(cql) as ks, new_s3_location(cql, s3_server) as old_location:
        with new_source_table(cql, ks, 'p int PRIMARY KEY', PITR) as table:
            save(cql, table)
            assert object_names(s3_server, old_location, 'commitlog/') == []
            cql.execute(f'INSERT INTO {table} (p) VALUES (1)')
            cql.execute(f'ALTER TABLE {table} WITH continuous_backup_enabled = false')
            with new_s3_location(cql, s3_server) as new_location:
                assert len(object_names(s3_server, old_location, 'commitlog/')) == 1
                assert 'end_writetime' in saved_periods(s3_server, old_location, table)[0]
                save(cql, table)
                for prefix in ['commitlog/', 'keyspaces/', 'schemas/', 'tables/']:
                    assert object_names(s3_server, new_location, prefix) == []
