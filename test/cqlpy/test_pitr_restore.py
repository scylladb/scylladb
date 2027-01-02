# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for the RESTORE TABLE statement, which restores a table that has
# continuous backup (point-in-time recovery, PITR) into a new table.
# See docs/dev/point-in-time-recovery.md.
#
# Tests that restore data need an S3 server for the backup. test.py starts one,
# and test/cqlpy/run does it only with "--mock-s3"; without it these tests are
# skipped. To see a table while it is being restored, tests use the error
# injection pitr_restore_pause.
#
# The statement is a Scylla extension, so all tests are scylla_only.
#############################################################################

import json
import random
import re
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import pytest
import requests
from cassandra import AlreadyExists, Unauthorized
from cassandra.protocol import ConfigurationException, InvalidRequest, SyntaxException
from cassandra.query import BatchStatement, BatchType

from test.pylib.skip_types import skip_env

from . import nodetool, rest_api
from .test_permissions import ensure_updated_permissions, eventually_authorized, grant
from .test_pitr_option import cluster_configs, cluster_options_unset, location, new_tablets_keyspace, table_configs
from .util import config_value_context, eventually, new_cql, new_function, new_materialized_view, new_session, new_test_keyspace, new_test_table, new_type, new_user, sleep_till_whole_second, unique_name


@pytest.fixture(scope='module', autouse=True)
def all_tests_are_scylla_only(scylla_only):
    pass


PITR = 'WITH continuous_backup_enabled = true'


@pytest.fixture(scope='module')
def keyspace(cql):
    with new_tablets_keyspace(cql) as ks:
        yield ks


# Sets continuous_backup_location to a new place in the S3 server, so that data
# can really be backed up and restored. Yields the prefix of everything that is
# written there: the location's prefix and the directory of this cluster.
@contextmanager
def new_s3_location(cql, s3_server, bucket=None):
    prefix = unique_name()
    location = {'endpoint': s3_server.address, 'bucket': bucket or s3_server.bucket_name, 'prefix': prefix}
    with cluster_options_unset(cql):
        cql.execute(f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location)}'")
        yield f"{prefix}/{cluster_configs(cql)['continuous_backup_directory']}"


@pytest.fixture(scope='function')
def s3_location(cql, s3_server):
    with new_s3_location(cql, s3_server) as prefix:
        yield prefix


# The name of a new table, which is dropped at the end if it exists.
@contextmanager
def new_name(cql, ks):
    name = f'{ks}.{unique_name()}'
    try:
        yield name
    finally:
        cql.execute(f'DROP TABLE IF EXISTS {name}')


# Like new_test_table(), but no other table had this name before.
# new_test_table() uses the names of dropped tables again, and these tables can
# be restored too. The test may drop the table itself.
@contextmanager
def new_source_table(cql, ks, schema, extra=''):
    with new_name(cql, ks) as table:
        cql.execute(f'CREATE TABLE {table} ({schema}) {extra}')
        yield table


def restore_row(cql, table):
    ks, cf = table.split('.')
    return cql.execute(f"SELECT * FROM system.table_restores WHERE keyspace_name = '{ks}' AND table_name = '{cf}'").one()


# The rows of system.continuous_backup_periods about tables with this name.
def backup_periods(cql, table):
    ks, cf = table.split('.')
    return list(cql.execute(f"SELECT * FROM system.continuous_backup_periods WHERE keyspace_name = '{ks}' AND table_name = '{cf}'"))


def restorable_tables(cql, table):
    ks, cf = table.split('.')
    return list(cql.execute(f"SELECT * FROM system.restorable_tables WHERE keyspace_name = '{ks}' AND table_name = '{cf}'"))


# The columns of the table, with their types.
def columns(cql, table):
    ks, cf = table.split('.')
    return {row.column_name: row.type for row in cql.execute(f"SELECT column_name, type FROM system_schema.columns WHERE keyspace_name = '{ks}' AND table_name = '{cf}'")}


# Waits until a snapshot of the table, from its current period, can be used.
def wait_for_snapshot(cql, table):
    deadline = time.monotonic() + 60
    while backup_periods(cql, table)[-1].last_base_writetime is None:
        assert time.monotonic() < deadline
        time.sleep(0.01)


def table_exists(cql, table):
    ks, cf = table.split('.')
    return bool(list(cql.execute(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{cf}'")))


def wait_until_ended(cql, table):
    deadline = time.monotonic() + 60
    while (row := restore_row(cql, table)).status == 'RESTORING':
        assert time.monotonic() < deadline
        time.sleep(0.01)
    return row


# If more_warnings is False, all the warnings should be known from the start, so
# they should also be warnings of the statement.
def restore_and_wait(cql, target, source, time='', more_warnings=False):
    known = cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}{time}').response_future.warnings or []
    row = wait_until_ended(cql, target)
    assert row.status == 'DONE', row.error
    warnings = (row.warnings or '').splitlines()
    assert (warnings[:len(known)] if more_warnings else warnings) == known
    return row


def contents(cql, table, columns='*'):
    return sorted(cql.execute(f'SELECT {columns} FROM {table}'), key=repr)


# The time as a write timestamp, in microseconds since the epoch.
def to_micros(time):
    return (time - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)


# A write timestamp as the driver returns times: in UTC, without a time zone.
def to_datetime(micros):
    return datetime(1970, 1, 1) + timedelta(microseconds=micros)


# The present as a write timestamp. Tests that restore to an exact time write
# with the timestamps after it: now_micros() + 1, + 2, and so on.
def now_micros():
    return to_micros(datetime.now(timezone.utc))


# Check that a restore_timestamp that isn't a time in the past, and options that
# don't exist, are refused, and that nothing is created.
def test_restore_table_syntax(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        restore = f'RESTORE TABLE {target} FROM TABLE {source}'
        for bad in [f'RESTORE TABLE {target}', f'RESTORE {target} FROM TABLE {source}', restore + ' WITH',
                    f'RESTORE TABLE {target} FROM {source}',
                    restore + " WITH no_such_option = 'x'",
                    restore + " WITH restore_timestamp = {'a': 'b'}",
                    restore + " WITH restore_timestamp = '2026-01-01' AND restore_timestamp = '2026-01-02'"]:
            with pytest.raises(SyntaxException):
                cql.execute(bad)
        with pytest.raises(InvalidRequest, match='Invalid restore_timestamp'):
            cql.execute(restore + " WITH restore_timestamp = 'yesterday'")
        with pytest.raises(InvalidRequest, match='Invalid restore_timestamp'):
            cql.execute(restore + " WITH restore_timestamp = ''")
        with pytest.raises(InvalidRequest, match='restore_timestamp.*null'):
            cql.execute(restore + ' WITH restore_timestamp = null')
        tomorrow = (datetime.now() + timedelta(days=1)).strftime('%Y-%m-%d %H:%M:%S+0000')
        with pytest.raises(InvalidRequest, match='future'):
            cql.execute(restore + f" WITH restore_timestamp = '{tomorrow}'")
        with pytest.raises(InvalidRequest, match='not a valid table name'):
            cql.execute(f'RESTORE TABLE {keyspace}."a-b" FROM TABLE {source}')
        assert restore_row(cql, target) is None
        assert not table_exists(cql, target)


# Check the two ways to give the time to restore to: restore_timestamp with a
# date, and USING TIMESTAMP with a number of microseconds, which is exact. Check
# that a number isn't allowed in restore_timestamp, where it could be mistaken
# for microseconds.
def test_restore_time(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        restore = f'RESTORE TABLE {target} FROM TABLE {source}'
        # A time in the past, in whole milliseconds, when the table existed.
        time.sleep(0.002)
        now = datetime.now(timezone.utc)
        now -= timedelta(microseconds=now.microsecond % 1000)
        micros = to_micros(now)
        millis = f'{now.microsecond // 1000:03}'
        israel = now + timedelta(hours=2)
        for when, expected in [(f" WITH restore_timestamp = '{now:%Y-%m-%dT%H:%M:%S}.{millis}Z'", micros),
                               (f" WITH restore_timestamp = '{israel:%Y-%m-%d %H:%M:%S}.{millis}+0200'", micros),
                               (f' USING TIMESTAMP {micros - 123}', micros - 123)]:
            cql.execute(restore + when)
            assert restore_row(cql, target).restore_writetime == expected
            cql.execute(f'DROP TABLE {target}')
        # Without a time, it is the present.
        before = now_micros()
        cql.execute(restore)
        assert before <= restore_row(cql, target).restore_writetime <= now_micros()
        cql.execute(f'DROP TABLE {target}')
        # A client whose clock is a few seconds ahead may also mean the present.
        before = now_micros()
        cql.execute(restore + f' USING TIMESTAMP {before + 9_000_000}')
        assert before <= restore_row(cql, target).restore_writetime <= now_micros()
        cql.execute(f'DROP TABLE {target}')
        for number in [micros, micros // 1000, -1]:
            for value in [f'{number}', f"'{number}'"]:
                with pytest.raises(InvalidRequest, match='restore_timestamp.*number.*USING TIMESTAMP.*microseconds'):
                    cql.execute(restore + f' WITH restore_timestamp = {value}')
        with pytest.raises(InvalidRequest, match='Invalid restore_timestamp'):
            cql.execute(restore + " WITH restore_timestamp = '2026-01-02T03:04:05.678000Z'")
        for ahead in [timedelta(seconds=20), timedelta(days=1)]:
            with pytest.raises(InvalidRequest, match='future'):
                cql.execute(restore + f' USING TIMESTAMP {to_micros(datetime.now(timezone.utc) + ahead)}')
        with pytest.raises(InvalidRequest, match='Invalid USING TIMESTAMP'):
            cql.execute(restore + ' USING TIMESTAMP 99999999999999999999')
        with pytest.raises(InvalidRequest, match='both'):
            cql.execute(restore + f" USING TIMESTAMP {micros} WITH restore_timestamp = '2026-01-02'")
        for bad in [" USING TIMESTAMP '2026-01-02'", ' USING TIMESTAMP', f' USING TTL {micros}', ' USING TIMESTAMP ?']:
            with pytest.raises(SyntaxException):
                cql.execute(restore + bad)


# Check restores after the clock of a node was an hour ahead and was corrected.
# From then on, and for an hour, the timestamps of schema changes are later than
# those of the users' writes, because they never go back. So the backup of a
# table seems to begin in the future, but it can be restored to a time before
# that, when it really existed.
def test_restore_after_clock_was_ahead(cql, s3_location, clock):
    def now():
        time.sleep(0.002)
        return now_micros() - 3600_000_000

    def write(table, p, timestamp):
        cql.execute(f'INSERT INTO {table} (p) VALUES ({p}) USING TIMESTAMP {timestamp}')

    def check(source, timestamp, expected):
        with new_name(cql, ks) as target:
            row = restore_and_wait(cql, target, source, f' USING TIMESTAMP {timestamp}' if timestamp else '')
            assert contents(cql, target) == [(p,) for p in expected]
            return row.warnings or ''

    with new_tablets_keyspace(cql) as ks, new_source_table(cql, ks, 'p int PRIMARY KEY', PITR) as before, new_name(cql, ks) as after:
        write(before, 0, now_micros())
        # The present time is the wrong one.
        clock.jump(-3600)
        cql.execute(f'CREATE TABLE {after} (p int PRIMARY KEY) {PITR}')

        def corrected():
            assert backup_periods(cql, before)[-1].real_start_writetime
        eventually(corrected)
        for table in [before, after]:
            [period] = backup_periods(cql, table)
            assert now() - 60_000_000 < period.real_start_writetime < now() < period.start_writetime
            write(table, 1, now())
            middle = now()
            write(table, 2, now())
            for timestamp, expected in [(middle, [1]), (now(), [1, 2]), (None, [1, 2])]:
                assert 'the clock of some node was ahead' in check(table, timestamp, expected)
            with pytest.raises(InvalidRequest, match='earliest time'):
                check(table, period.real_start_writetime - 1, [])
        # This table had data before, so restoring it needs a snapshot, which is
        # also earlier than the start of the period.
        with new_source_table(cql, ks, 'p int PRIMARY KEY') as existing:
            write(existing, 1, now())
            cql.execute(f'ALTER TABLE {existing} {PITR}')
            wait_for_snapshot(cql, existing)
            after_snapshot = now()
            write(existing, 2, now())
            check(existing, after_snapshot, [1])
            check(existing, now(), [1, 2])
        # Two periods, and then two tables with the same name.
        before_truncate = now()
        cql.execute(f'TRUNCATE {after}')
        write(after, 3, now())
        check(after, now(), [3])
        check(after, before_truncate, [1, 2])
        before_drop = now()
        cql.execute(f'DROP TABLE {after}')
        cql.execute(f'CREATE TABLE {after} (p int PRIMARY KEY) {PITR}')
        write(after, 4, now())
        check(after, now(), [4])
        check(after, before_drop, [3])
        # Two tables with the same ID too.
        before_drop = now()
        table_id = backup_periods(cql, after)[-1].table_id
        cql.execute(f'DROP TABLE {after}')
        cql.execute(f'CREATE TABLE {after} (p int PRIMARY KEY) {PITR} AND id = {table_id}')
        write(after, 5, now())
        check(after, now(), [5])
        check(after, before_drop, [4])


# RESTORE is a new keyword. Check that it can still be used as a name.
def test_restore_is_not_reserved(cql, keyspace):
    with new_test_table(cql, keyspace, 'restore int PRIMARY KEY') as table:
        cql.execute(f'INSERT INTO {table} (restore) VALUES (1)')
        assert list(cql.execute(f'SELECT restore FROM {table}')) == [(1,)]


# Check that only an existing table that has continuous backup can be restored.
def test_restore_table_bad_source(cql, keyspace, location):
    with new_name(cql, keyspace) as target:
        with pytest.raises(InvalidRequest, match="no_such_table doesn't exist"):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {keyspace}.no_such_table')
        with pytest.raises(InvalidRequest, match="no_such_ks.t doesn't exist"):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE no_such_ks.t')
        with new_test_table(cql, keyspace, 'p int PRIMARY KEY') as source:
            with pytest.raises(InvalidRequest, match='not enabled'):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
        with new_test_table(cql, keyspace, 'p int PRIMARY KEY, c counter') as source:
            with pytest.raises(InvalidRequest, match='counter'):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
        assert restore_row(cql, target) is None


# Check that the new table must not exist, and that its keyspace must exist and
# support continuous backup.
def test_restore_table_bad_target(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source:
        with pytest.raises(AlreadyExists):
            cql.execute(f'RESTORE TABLE {source} FROM TABLE {source}')
        with new_test_table(cql, keyspace, 'p int PRIMARY KEY') as existing:
            cql.execute(f'INSERT INTO {existing} (p) VALUES (1)')
            with pytest.raises(AlreadyExists):
                cql.execute(f'RESTORE TABLE {existing} FROM TABLE {source}')
            assert list(cql.execute(f'SELECT p FROM {existing}')) == [(1,)]
        with pytest.raises(InvalidRequest, match="no_such_ks doesn't exist"):
            cql.execute(f'RESTORE TABLE no_such_ks.t FROM TABLE {source}')
        with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                               "AND tablets = {'enabled': false}") as vnodes:
            with pytest.raises(InvalidRequest, match='tablets'):
                cql.execute(f'RESTORE TABLE {vnodes}.t FROM TABLE {source}')


# Check that if a part of the backup is damaged, or has a newer format than this
# version knows, the rest is restored, with a warning.
def test_restore_damaged_backup(cql, keyspace, s3_server):
    with new_s3_location(cql, s3_server) as prefix, new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p) VALUES (1)')
        restore_and_wait(cql, target, source, more_warnings=True)
        cql.execute(f'DROP TABLE {target}')
        objects = list(s3_server.get_resource().Bucket(s3_server.bucket_name).objects.filter(Prefix=f'{prefix}/commitlog/'))
        assert objects
        good = {o.key: o.get()['Body'].read() for o in objects}
        for key, body in good.items():
            s3_server.put_object(key, bytes(len(body)))
        cql.execute(f'INSERT INTO {source} (p) VALUES (2)')
        def check_restored_without_them():
            row = restore_and_wait(cql, target, source, more_warnings=True)
            assert contents(cql, target) == [(2,)]
            assert len(row.warnings.splitlines()) == len(good)
            assert all(key in row.warnings for key in good)
            assert row.error is None
            cql.execute(f'DROP TABLE {target}')
            return row
        check_restored_without_them()
        # A truncated object.
        for key, body in good.items():
            s3_server.put_object(key, body[:-1])
        check_restored_without_them()
        # The version is in the last 16 bytes, before a checksum and 8 constant
        # characters.
        for key, body in good.items():
            s3_server.put_object(key, body[:-16] + (1000).to_bytes(4, 'little') + body[-12:])
        assert 'unknown version 1000' in check_restored_without_them().warnings
        for key, body in good.items():
            s3_server.put_object(key, body)
        restore_and_wait(cql, target, source, more_warnings=True)
        assert contents(cql, target) == [(1,), (2,)]


# Check what happens if the snapshot that the restore began with can't be used:
# its manifest is damaged, a file is missing, or a file is damaged. If the table
# was empty when its backup was enabled, the archived commitlog has everything,
# so the restore continues without the snapshot, and has a warning. Otherwise it
# waits, says why, and continues when the snapshot is good again. But not
# forever: after some time it restores what it can, without the data of these
# files, and has a warning.
@pytest.mark.parametrize('problem,what_happens', [
    ('bad manifest', 'was empty'), ('missing files', 'was empty'), ('missing files', 'solved'),
    ('bad manifest', 'not solved'), ('missing and damaged files', 'not solved')])
def test_restore_bad_snapshot(cql, keyspace, s3_server, problem, what_happens):
    was_empty = what_happens == 'was empty'
    with new_s3_location(cql, s3_server) as prefix, new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int', "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}" + (PITR.replace('WITH', ' AND') if was_empty else '')) as source, new_name(cql, keyspace) as target:
        # Each row is in another sstable.
        for i in range(3):
            cql.execute(f'INSERT INTO {source} (p, v) VALUES ({i}, {i})')
            nodetool.flush(cql, source)
        # A table that was empty gets its first snapshot only when the interval passes.
        with rest_api.scylla_inject_error(cql, 'pitr_base_interval_seconds', parameters={'value': '0' if was_empty else '1000'}):
            # Any ALTER TABLE causes an immediate check if a snapshot is needed.
            cql.execute(f'ALTER TABLE {source} {PITR}')
            wait_for_snapshot(cql, source)
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (100, 100)')
        good = {}
        # Damages every snapshot that exists now: the manifests, or sstables.
        def damage():
            objects = {o.key: o for o in s3_server.get_resource().Bucket(s3_server.bucket_name).objects.filter(Prefix=f'{prefix}/')}
            data_files = [key for key in objects if key.endswith('-Data.db')]
            assert len(data_files) >= 3
            missing, damaged = {
                'bad manifest': ([], [key for key in objects if key.endswith('/manifest.json')]),
                'missing files': (data_files, []),
                'missing and damaged files': (data_files[:1], [data_files[1].replace('-Data.db', '-Statistics.db')]),
            }[problem]
            assert missing or damaged
            for key in missing + damaged:
                good[key] = objects[key].get()['Body'].read()
            for key in missing:
                objects[key].delete()
            for key in damaged:
                s3_server.put_object(key, bytes(len(good[key])))
        # If the manifest is damaged before the restore, it uses another snapshot.
        # In development builds, by default a malformed sstable crashes the node.
        with rest_api.scylla_inject_error(cql, 'pitr_restore_patience_ms', parameters={'value': '1000000' if what_happens == 'solved' else '0'}), \
                config_value_context(cql, 'abort_on_malformed_sstable_error', 'false'):
            with rest_api.scylla_inject_error(cql, 'pitr_restore_pause', one_shot=True):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
                name = restore_row(cql, target).snapshot_name
                assert name
                damage()
                rest_api.message_injection(cql, 'pitr_restore_pause')
            if what_happens == 'solved':
                deadline = time.monotonic() + 60
                while not (error := restore_row(cql, target).error):
                    assert time.monotonic() < deadline
                    time.sleep(0.01)
                assert f"the snapshot {name} can't be used, because " in error
                assert 'there is no earlier snapshot without this problem' in error
                for key, body in good.items():
                    s3_server.put_object(key, body)
            row = wait_until_ended(cql, target)
        assert row.status == 'DONE', row.error
        expected = [(i, i) for i in [*range(3), 100]]
        restored = sorted(contents(cql, target))
        if what_happens == 'not solved':
            assert f"the snapshot {name} can't be used, because " in row.warnings
            assert 'may be missing from the restored table' in row.warnings
            if problem == 'bad manifest':
                # The archive usually also has the last writes before the backup was
                # enabled. Here this may be all of them.
                assert set(restored) <= set(expected) and (100, 100) in restored
                assert not row.snapshot_name
            else:
                assert len(restored) == 2 and set(restored) < set(expected) and (100, 100) in restored
                assert '2 of its 3 ' in row.warnings
                assert row.snapshot_name == name
            return
        assert restored == expected
        if was_empty:
            assert not row.snapshot_name
            assert f"the snapshot {name} can't be used, because " in row.warnings
            assert 'Restoring only from the archived commitlog, which takes longer but restores the same data' in row.warnings
        else:
            assert row.snapshot_name == name
            assert not row.warnings


# The types of an archived write's columns are checked before they are parsed,
# because parsing very deep types can crash the node. Check that the limit
# follows max_type_nesting: if the table has deeper types than it allows now, a
# warning says what to do, and then everything can be restored.
def test_restore_deep_types(cql, keyspace, s3_location):
    previous = cluster_configs(cql).get('max_type_nesting', 'null')
    def set_limit(limit):
        cql.execute(f'ALTER CLUSTER WITH max_type_nesting = {limit}')
    deep = 'frozen<list<' * 60 + 'int' + '>>' * 60
    def create_table():
        with new_test_table(cql, keyspace, f'p int PRIMARY KEY, v {deep}'):
            pass
    try:
        set_limit(60)
        # CQL requests can see the new limit a little later.
        eventually(create_table)
        with new_test_table(cql, keyspace, f'p int PRIMARY KEY, a int, v {deep}', PITR) as source, new_name(cql, keyspace) as target:
            # The CQL parser doesn't accept a literal that is nested so deeply.
            value = 3
            for _ in range(60):
                value = [value]
            cql.execute(cql.prepare(f'INSERT INTO {source} (p, a, v) VALUES (1, 2, ?)'), [value])
            expected = [(1, 2, value)]
            assert contents(cql, source) == expected
            set_limit(32)
            row = restore_and_wait(cql, target, source, more_warnings=True)
            assert 'raise the cluster config option max_type_nesting' in row.warnings
            assert contents(cql, target) == []
            cql.execute(f'DROP TABLE {target}')
            set_limit(60)
            restore_and_wait(cql, target, source)
            assert contents(cql, target) == expected
    finally:
        set_limit(previous)


# Check that a table can't be used while it is being restored, except for DROP
# TABLE, which aborts the restore, and DESCRIBE.
def test_table_being_restored(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY, v int', PITR) as source, new_name(cql, keyspace) as target:
        with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            assert restore_row(cql, target).status == 'RESTORING'
            for statement in [f'SELECT * FROM {target}', f'SELECT * FROM MUTATION_FRAGMENTS({target})',
                              f'INSERT INTO {target} (p, v) VALUES (1, 2) IF NOT EXISTS', f'INSERT INTO {target} (p, v) VALUES (1, 2)',
                              f'UPDATE {target} SET v = 1 WHERE p = 1', f'DELETE FROM {target} WHERE p = 1',
                              f'BEGIN BATCH INSERT INTO {target} (p, v) VALUES (1, 2); APPLY BATCH',
                              f'TRUNCATE {target}', f"ALTER TABLE {target} WITH comment = 'hello'",
                              f'CREATE INDEX ON {target} (v)',
                              f'CREATE MATERIALIZED VIEW {target}_view AS SELECT * FROM {target} WHERE p IS NOT NULL PRIMARY KEY (p)',
                              f'RESTORE TABLE {target}_2 FROM TABLE {target}']:
                with pytest.raises(InvalidRequest, match='being restored'):
                    cql.execute(statement)
                if not statement.startswith(('BEGIN', 'ALTER', 'CREATE', 'RESTORE')):
                    with pytest.raises(InvalidRequest, match='being restored'):
                        cql.prepare(statement)
            # Check that the description creates an ordinary table.
            description = cql.execute(f'DESC TABLE {target}').one().create_statement
            assert 'pitr' not in description
            # Tombstones must not be purged before all the data is restored.
            assert re.search("tombstone_gc = {'mode': *'disabled'", description)
            cql.execute(f'DROP TABLE {target}')
            row = wait_until_ended(cql, target)
            assert row.status == 'ABORTED'
            assert 'dropped' in row.error


# Check that statements that were prepared for a table that was dropped can't be
# used on a new table with the same name while it is being restored.
def test_table_being_restored_old_prepared_statements(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        cql.execute(f'CREATE TABLE {target} (p int PRIMARY KEY)')
        statements = [cql.prepare(s) for s in [f'TRUNCATE {target}', f'SELECT * FROM {target}', f'INSERT INTO {target} (p) VALUES (1)']]
        for statement in statements:
            cql.execute(statement)
        cql.execute(f'DROP TABLE {target}')
        with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            for statement in statements:
                with pytest.raises(InvalidRequest, match='being restored'):
                    cql.execute(statement)


# Check that a user can drop a table that is being restored, and immediately
# start another restore with the same name. Only the second one continues.
def test_drop_and_restore_again(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p) VALUES (1)')
        with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            first = restore_row(cql, target)
            cql.execute(f'DROP TABLE {target}')
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            second = restore_row(cql, target)
            assert first.table_id != second.table_id
        row = wait_until_ended(cql, target)
        assert (row.table_id, row.status) == (second.table_id, 'DONE')
        assert contents(cql, target) == [(1,)]


# Check that dropping the keyspace of a table that is being restored aborts the
# restore.
def test_drop_keyspace_during_restore(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source:
        with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
            with new_tablets_keyspace(cql) as other:
                cql.execute(f'RESTORE TABLE {other}.t FROM TABLE {source}')
            row = wait_until_ended(cql, f'{other}.t')
            assert row.status == 'ABORTED'
            assert 'dropped' in row.error


# Check that after a restore started it doesn't need the source table: a user can
# alter or drop the source, and the restore continues and has all the data, even
# if none of it was uploaded before the source was dropped. Check that the new
# table gets the tombstone_gc that the source had when the restore started.
def test_drop_source_during_restore(cql, keyspace, s3_location):
    with new_name(cql, keyspace) as source, new_name(cql, keyspace) as target:
        cql.execute(f"CREATE TABLE {source} (p int PRIMARY KEY) {PITR} AND tombstone_gc = {{'mode': 'immediate'}}")
        cql.execute(f'INSERT INTO {source} (p) VALUES (1)')
        with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            cql.execute(f"ALTER TABLE {source} WITH tombstone_gc = {{'mode': 'timeout'}}")
            cql.execute(f'DROP TABLE {source}')
            assert restore_row(cql, target).status == 'RESTORING'
        assert wait_until_ended(cql, target).status == 'DONE'
        assert contents(cql, target) == [(1,)]
        description = cql.execute(f'DESC TABLE {target}').one().create_statement
        assert re.search("tombstone_gc = {'mode': *'immediate'", description)


# Check that a restore that started before continuous backup of the source was
# disabled has all the data, although none of it was uploaded before that.
def test_disable_backup_during_restore(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p) VALUES (1)')
        with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            cql.execute(f'ALTER TABLE {source} WITH continuous_backup_enabled = false')
        assert wait_until_ended(cql, target).status == 'DONE'
        assert contents(cql, target) == [(1,)]


# Check that a table that has continuous backup only because of its keyspace, or
# because of the cluster, is backed up and restored too.
def test_restore_table_enabled_by_wider_scope(cql, s3_location):
    with new_tablets_keyspace(cql) as ks:
        for scope in [f'KEYSPACE {ks}', 'CLUSTER']:
            cql.execute(f'ALTER {scope} WITH continuous_backup_enabled = true')
            with new_test_table(cql, ks, 'p int PRIMARY KEY') as source, new_name(cql, ks) as target:
                cql.execute(f'INSERT INTO {source} (p) VALUES (1)')
                restore_and_wait(cql, target, source)
                assert contents(cql, target) == [(1,)]
            cql.execute(f'ALTER {scope} WITH continuous_backup_enabled = null')


# Check that RESTORE TABLE into a table that is being restored, or that was
# restored, is an error and changes nothing. So it is safe to send the statement
# again if it isn't known whether it succeeded.
def test_restore_twice(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        restore = f'RESTORE TABLE {target} FROM TABLE {source}'
        with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
            cql.execute(restore)
            row = restore_row(cql, target)
            assert row.status == 'RESTORING'
            with pytest.raises(AlreadyExists):
                cql.execute(restore)
            assert restore_row(cql, target) == row
        row = wait_until_ended(cql, target)
        assert row.status == 'DONE'
        cql.execute(f'INSERT INTO {target} (p) VALUES (1)')
        with pytest.raises(AlreadyExists):
            cql.execute(restore)
        assert restore_row(cql, target) == row
        assert list(cql.execute(f'SELECT p FROM {target}')) == [(1,)]


# Check that all kinds of writes are restored, with their timestamps and
# expiration times, by comparing the restored table to the source.
def test_restore_all_kinds_of_writes(cql, keyspace, s3_location):
    with new_type(cql, keyspace, '(a int, b text)') as udt, new_name(cql, keyspace) as target:
        schema = f"""p int, c1 int, c2 text, s int static, v int, t text, l list<int>, m map<text, int>, ss set<int> static,
                     u {udt}, fu frozen<{udt}>, fl frozen<list<int>>, PRIMARY KEY (p, c1, c2)"""
        with new_test_table(cql, keyspace, schema, PITR) as source:
            for p in range(5):
                for c in range(4):
                    cql.execute(f"INSERT INTO {source} (p, c1, c2, v, t, l, m, u, fu, fl) VALUES "
                                f"({p}, {c}, 'x{c}', {c}, 'hello', [1, 2, 3], {{'a': 1, 'b': 2}}, {{a: 1, b: 'y'}}, {{a: 2}}, [4, 5])")
                cql.execute(f'UPDATE {source} SET s = {p}, ss = {{1, 2, 3}} WHERE p = {p}')
            for statement in ["DELETE FROM {} WHERE p = 0",
                              "INSERT INTO {} (p, c1, c2, v) VALUES (0, 7, 'after delete', 1)",
                              "DELETE FROM {} WHERE p = 1 AND c1 = 1",
                              "DELETE FROM {} WHERE p = 1 AND c1 > 2",
                              "DELETE FROM {} WHERE p = 1 AND c1 = 0 AND c2 = 'x0'",
                              "DELETE v, u FROM {} WHERE p = 2 AND c1 = 0 AND c2 = 'x0'",
                              "DELETE s FROM {} WHERE p = 2",
                              "UPDATE {} SET l = l + [9], m['c'] = 3, u.a = 7 WHERE p = 2 AND c1 = 1 AND c2 = 'x1'",
                              "UPDATE {} SET l[0] = 8, m = m - {{'a'}} WHERE p = 2 AND c1 = 2 AND c2 = 'x2'",
                              "UPDATE {} SET l = [], m = {{'z': 1}}, fu = null WHERE p = 2 AND c1 = 3 AND c2 = 'x3'",
                              "UPDATE {} SET ss = ss - {{2}} WHERE p = 2",
                              # A row without a row marker.
                              "UPDATE {} SET v = 5 WHERE p = 3 AND c1 = 100 AND c2 = ''",
                              "UPDATE {} USING TTL 100000 SET v = 6 WHERE p = 3 AND c1 = 0 AND c2 = 'x0'",
                              "INSERT INTO {} (p, c1, c2, v) VALUES (3, 101, 'x', 1) USING TTL 100000",
                              "BEGIN BATCH INSERT INTO {0} (p, c1, c2) VALUES (10, 1, 'b'); INSERT INTO {0} (p, c1, c2) VALUES (11, 1, 'b'); APPLY BATCH",
                              # Lightweight transactions: one that is applied and
                              # one that isn't.
                              "INSERT INTO {} (p, c1, c2, v) VALUES (12, 1, 'lwt', 1) IF NOT EXISTS",
                              "UPDATE {} SET v = 2 WHERE p = 12 AND c1 = 1 AND c2 = 'lwt' IF v = 7"]:
                cql.execute(statement.format(source))
            restore_and_wait(cql, target, source)
            columns = 'p, c1, c2, s, v, t, l, m, ss, u, fu, fl, writetime(s), writetime(v), writetime(t), writetime(fu), writetime(fl), ttl(v)'
            def without_ttl(rows):
                # The remaining time gets shorter between the two reads.
                return [row[:-1] + (row[-1] is not None,) for row in rows]
            expected = without_ttl(contents(cql, source, columns))
            assert len(expected) == 19 and any(row[-1] for row in expected)
            assert without_ttl(contents(cql, target, columns)) == expected
            assert cql.execute(f"SELECT v FROM {target} WHERE p = 12").one().v == 1
            # Check that a lightweight transaction works on the new table.
            assert not cql.execute(f"INSERT INTO {target} (p, c1, c2, v) VALUES (12, 1, 'lwt', 3) IF NOT EXISTS").one().applied
            assert cql.execute(f"UPDATE {target} SET v = 2 WHERE p = 12 AND c1 = 1 AND c2 = 'lwt' IF v = 1").one().applied


# Check that a large write is restored correctly. The restore splits it into
# several smaller writes, which together must have all its rows and deletions.
def test_restore_large_write(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int, c int, s int static, v blob, PRIMARY KEY (p, c)', PITR) as source, new_name(cql, keyspace) as target:
        t = now_micros()
        # Older rows, for the large write to delete.
        for c in range(0, 600, 10):
            cql.execute(f'INSERT INTO {source} (p, c, v) VALUES (1, {c + 1}, 0x01) USING TIMESTAMP {t}')
            cql.execute(f'INSERT INTO {source} (p, c, v) VALUES (1, {c + 5}, 0x02) USING TIMESTAMP {t + 2}')
        insert = cql.prepare(f'INSERT INTO {source} (p, c, v) VALUES (1, ?, ?) USING TIMESTAMP {t + 4}')
        batch = BatchStatement(BatchType.UNLOGGED)
        batch.add(f'DELETE FROM {source} USING TIMESTAMP {t + 1} WHERE p = 1')
        batch.add(f'INSERT INTO {source} (p, s) VALUES (1, 7) USING TIMESTAMP {t + 4}')
        for c in range(0, 600, 20):
            batch.add(f'DELETE FROM {source} USING TIMESTAMP {t + 3} WHERE p = 1 AND c > {c} AND c < {c + 10}')
        for c in range(0, 600, 2):
            batch.add(insert, [c, bytes([c % 256]) * 2000])
        cql.execute(batch)
        restore_and_wait(cql, target, source)
        columns = 'p, c, s, v, writetime(s), writetime(v)'
        expected = contents(cql, source, columns)
        # Half of the rows with an odd c were deleted.
        assert len([row for row in expected if row.p == 1]) == 300 + 30
        assert contents(cql, target, columns) == expected


# Check that a table can be restored to several times, and has exactly the
# writes until each of them, also when an ALTER TABLE was between the writes.
def test_restore_to_different_times(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int, c int, v int, PRIMARY KEY (p, c)', PITR) as source, new_name(cql, keyspace) as target:
        t = now_micros()
        cql.execute(f'INSERT INTO {source} (p, c, v) VALUES (1, 1, 1) USING TIMESTAMP {t + 1}')
        cql.execute(f'INSERT INTO {source} (p, c, v) VALUES (1, 2, 2) USING TIMESTAMP {t + 2}')
        cql.execute(f"ALTER TABLE {source} WITH comment = 'hello'")
        cql.execute(f'UPDATE {source} USING TIMESTAMP {t + 3} SET v = 3 WHERE p = 1 AND c = 1')
        cql.execute(f'ALTER TABLE {source} ADD w text')
        cql.execute(f"INSERT INTO {source} (p, c, v, w) VALUES (1, 3, 4, 'x') USING TIMESTAMP {t + 4}")
        cql.execute(f'DELETE FROM {source} USING TIMESTAMP {t + 5} WHERE p = 1')
        cql.execute(f'INSERT INTO {source} (p, c, v) VALUES (1, 4, 5) USING TIMESTAMP {t + 6}')
        # All these timestamps are from before the column w was added.
        for until, expected in [(t, []),
                                (t + 1, [(1, 1, 1)]),
                                (t + 2, [(1, 1, 1), (1, 2, 2)]),
                                (t + 3, [(1, 1, 3), (1, 2, 2)]),
                                (t + 4, [(1, 1, 3), (1, 2, 2), (1, 3, 4)]),
                                (t + 5, []),
                                (t + 6, [(1, 4, 5)])]:
            restore_and_wait(cql, target, source, f' USING TIMESTAMP {until}')
            assert contents(cql, target, '*') == expected
            cql.execute(f'DROP TABLE {target}')


# Check that the new table has the columns that the source had at the requested
# time, with their data, and not those that it has now.
def test_restore_schema_changes(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY, v int, w int', PITR + " AND comment = 'first'") as source, new_name(cql, keyspace) as target:
        # At each of these times: the time, and then what the table had.
        history = []

        def remember():
            comment = cql.execute(f"SELECT comment FROM system_schema.tables WHERE keyspace_name = '{keyspace}' AND table_name = '{source.split('.')[1]}'").one().comment
            history.append((now_micros(), columns(cql, source), comment, contents(cql, source)))

        cql.execute(f'INSERT INTO {source} (p, v, w) VALUES (1, 2, 3)')
        remember()
        cql.execute(f"ALTER TABLE {source} WITH comment = 'second'")
        remember()
        cql.execute(f'ALTER TABLE {source} DROP w')
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (2, 3)')
        remember()
        # If the column is added again, it doesn't get its old data.
        cql.execute(f'ALTER TABLE {source} ADD w int')
        cql.execute(f'ALTER TABLE {source} ADD x text')
        cql.execute(f"INSERT INTO {source} (p, w, x) VALUES (4, 5, 'x')")
        remember()
        cql.execute(f'ALTER TABLE {source} DROP v')
        cql.execute(f'ALTER TABLE {source} RENAME p TO q')
        remember()
        assert len({(str(c), comment) for _, c, comment, _ in history}) == len(history)
        for time, expected_columns, comment, expected in history:
            assert restore_and_wait(cql, target, source, f' USING TIMESTAMP {time}').warnings is None
            assert columns(cql, target) == expected_columns
            assert contents(cql, target) == expected
            assert f"comment = '{comment}'" in cql.execute(f'DESC TABLE {target}').one().create_statement
            cql.execute(f'DROP TABLE {target}')


# Check that when the old schema isn't known any more, because the retention
# period passed since it was changed, the table is still restored, with the next
# schema that is known, and a warning.
def test_restore_forgotten_schema(cql, keyspace, s3_location, clock):
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int, w int', PITR + ' AND continuous_backup_retention_seconds = 1') as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p, v, w) VALUES (1, 2, 3)')
        time.sleep(0.01)
        before = now_micros()
        # Differences of less than a second are ignored.
        time.sleep(1.1)
        cql.execute(f'ALTER TABLE {source} DROP w')
        clock.jump(3)
        ks, cf = source.split('.')
        while cql.execute(f"SELECT * FROM system.continuous_backup_schemas WHERE keyspace_name = '{ks}' AND table_name = '{cf}'").one():
            time.sleep(0.05)
        assert 'columns and options that the table had at the requested time are not known' in restore_and_wait(cql, target, source, f' USING TIMESTAMP {before}').warnings
        assert contents(cql, target) == [(1, 2)]


# Check that a time before the table was created is refused, and that the error
# says what is wrong if the number isn't in microseconds.
def test_restore_too_early(cql, keyspace, location):
    before = now_micros()
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        restore = f'RESTORE TABLE {target} FROM TABLE {source}'
        with pytest.raises(InvalidRequest, match='earliest time') as e:
            cql.execute(restore + f' USING TIMESTAMP {before}')
        assert 'number of microseconds' not in str(e.value)
        with pytest.raises(InvalidRequest, match='earliest time'):
            cql.execute(restore + " WITH restore_timestamp = '2026-01-01'")
        for number in [before // 1000, before // 1000000, 5, 0, -1]:
            with pytest.raises(InvalidRequest, match='earliest time.*number of microseconds'):
                cql.execute(restore + f' USING TIMESTAMP {number}')
        assert restore_row(cql, target) is None


# Check that until the first base, a table is refused if its archived commitlog
# may not have everything: if continuous backup was enabled after the table was
# created, in any scope, or was disabled for some time. Here there is never a
# base, because the bucket doesn't exist. Restores with bases are tested in
# test/cluster/test_pitr_base.py.
def test_restore_incomplete_backup(cql, keyspace, s3_server):
    with new_s3_location(cql, s3_server, bucket='no-such-bucket'), new_tablets_keyspace(cql) as ks, new_name(cql, ks) as target:
        def check_incomplete(source):
            with pytest.raises(InvalidRequest, match='no snapshot of the table was backed up yet'):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
        # The times before it was disabled can still be used.
        def check_disabled(source):
            with pytest.raises(InvalidRequest, match='continuous backup of the table was disabled at'):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source} USING TIMESTAMP {now_micros()}')
        def check_complete(source):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            cql.execute(f'DROP TABLE {target}')
        with new_test_table(cql, ks, 'p int PRIMARY KEY', PITR) as source:
            check_complete(source)
            # Check that setting the same value again doesn't disturb the backup.
            cql.execute(f'ALTER TABLE {source} WITH continuous_backup_enabled = true')
            check_complete(source)
            cql.execute(f'ALTER TABLE {source} WITH continuous_backup_enabled = false')
            cql.execute(f'ALTER TABLE {source} WITH continuous_backup_enabled = true')
            check_disabled(source)
        for scope in ['TABLE', 'KEYSPACE', 'CLUSTER']:
            with new_test_table(cql, ks, 'p int PRIMARY KEY') as source:
                name = {'TABLE': source, 'KEYSPACE': ks, 'CLUSTER': ''}[scope]
                cql.execute(f'ALTER {scope} {name} WITH continuous_backup_enabled = true')
                check_incomplete(source)
                if scope == 'TABLE':
                    continue
                with new_test_table(cql, ks, 'p int PRIMARY KEY') as created_later:
                    check_complete(created_later)
                    # Check that what matters is whether it is enabled for the
                    # table, and not in which scope.
                    cql.execute(f'ALTER TABLE {created_later} WITH continuous_backup_enabled = true')
                    cql.execute(f'ALTER {scope} {name} WITH continuous_backup_enabled = null')
                    check_complete(created_later)
                    cql.execute(f'ALTER TABLE {created_later} WITH continuous_backup_enabled = null')
                    cql.execute(f'ALTER {scope} {name} WITH continuous_backup_enabled = true')
                    check_disabled(created_later)
                cql.execute(f'ALTER {scope} {name} WITH continuous_backup_enabled = null')


# Check that a table that was dropped can be restored to any time before that,
# also under its own name. Without a time, it is restored to its state just
# before it was dropped.
def test_restore_dropped_table(cql, keyspace, s3_location):
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int', PITR) as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (1, 1)')
        before = now_micros()
        cql.execute(f'ALTER TABLE {source} ADD w int')
        cql.execute(f'INSERT INTO {source} (p, w) VALUES (2, 2)')
        cql.execute(f'DROP TABLE {source}')
        [period] = backup_periods(cql, source)
        with pytest.raises(InvalidRequest, match=f'{source} was dropped at .*, before the requested time'):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source} USING TIMESTAMP {now_micros()}')
        last = [(1, 1, None), (2, None, 2)]
        for new, time, expected in [(target, '', last), (source, f' USING TIMESTAMP {before}', [(1, 1)]), (source, '', last)]:
            row = restore_and_wait(cql, new, source, time)
            assert (row.source_table_id, row.warnings) == (period.table_id, None)
            assert time or row.restore_writetime == period.end_writetime - 1
            assert contents(cql, new) == expected
            cql.execute(f'DROP TABLE {new}')


# Check that if a table is dropped and another one is created with the same
# name, each of them can be restored, by the requested time, and gets nothing
# from the other. Also when the second table was dropped too, and also if both
# have the same ID, so the archived commitlog doesn't tell them apart.
@pytest.mark.parametrize('same_id', [False, True])
def test_restore_recreated_table(cql, keyspace, s3_location, same_id):
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int, w int', PITR) as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p, v, w) VALUES (1, 1, 1)')
        cql.execute(f'INSERT INTO {source} (p, v, w) VALUES (2, 1, 1)')
        first = now_micros()
        table_id = backup_periods(cql, source)[-1].table_id
        cql.execute(f'DROP TABLE {source}')
        between = now_micros()
        cql.execute(f'CREATE TABLE {source} (p int PRIMARY KEY, v int, x text) {PITR}' + (f' AND id = {table_id}' if same_id else ''))
        created = backup_periods(cql, source)[-1].start_writetime
        assert (backup_periods(cql, source)[-1].table_id == table_id) == same_id
        cql.execute(f'INSERT INTO {source} (p) VALUES (2) USING TIMESTAMP {created + 1}')
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (3, 2) USING TIMESTAMP {created + 3}')
        old = [(1, 1, 1), (2, 1, 1)]
        new = [(2, None, None), (3, 2, None)]
        if same_id:
            # Until there is a snapshot of the second table, only the timestamps
            # tell which writes are of the first one.
            row = restore_and_wait(cql, target, source, f' USING TIMESTAMP {created + 1}')
            assert 'the ID of an older table' in row.warnings
            assert contents(cql, target) == [(2, None, None)]
            cql.execute(f'DROP TABLE {target}')
            wait_for_snapshot(cql, source)
        second = now_micros()

        def check_both():
            for time, expected, expected_columns in [(f' USING TIMESTAMP {first}', old, 'pvw'), (f' USING TIMESTAMP {second}', new, 'pvx'), ('', new, 'pvx')]:
                assert restore_and_wait(cql, target, source, time).warnings is None
                assert contents(cql, target, ', '.join(expected_columns)) == expected
                assert columns(cql, target).keys() == set(expected_columns)
                cql.execute(f'DROP TABLE {target}')
            with pytest.raises(InvalidRequest, match='was dropped at .*, and the backup of the next table with this name begins at'):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source} USING TIMESTAMP {between}')
        check_both()
        assert [row.dropped is None for row in restorable_tables(cql, source)].count(True) == 1
        cql.execute(f'DROP TABLE {source}')
        check_both()
        rows = restorable_tables(cql, source)
        assert len(rows) == 2 and all(row.dropped for row in rows)
        # Check that a third table with this name, without continuous backup,
        # doesn't hide the older ones.
        cql.execute(f'CREATE TABLE {source} (p int PRIMARY KEY)')
        restore_and_wait(cql, target, source, f' USING TIMESTAMP {first}')
        assert contents(cql, target) == old
        with pytest.raises(InvalidRequest, match='continuous backup is not enabled'):
            cql.execute(f'RESTORE TABLE {source}2 FROM TABLE {source}')


# Check that tables can be restored after their whole keyspace was dropped. It
# should be created again, but not the types that the tables use: the restore
# creates them.
def test_restore_after_drop_keyspace(cql, s3_location):
    ks = unique_name()
    create_keyspace = f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"
    try:
        for statement in [create_keyspace, f'CREATE TYPE {ks}.u (a int, b text)', f'CREATE TABLE {ks}.t1 (p int PRIMARY KEY, v int) {PITR}',
                          f'CREATE TABLE {ks}.t2 (p int PRIMARY KEY, v frozen<u>) {PITR}',
                          f'INSERT INTO {ks}.t1 (p, v) VALUES (1, 2)', f"INSERT INTO {ks}.t2 (p, v) VALUES (1, {{a: 1, b: 'x'}})",
                          f'DROP KEYSPACE {ks}']:
            cql.execute(statement)
        with pytest.raises(InvalidRequest, match=f"the keyspace {ks} doesn't exist"):
            cql.execute(f'RESTORE TABLE {ks}.t1 FROM TABLE {ks}.t1')
        cql.execute(create_keyspace)
        restore_and_wait(cql, f'{ks}.t1', f'{ks}.t1')
        assert contents(cql, f'{ks}.t1') == [(1, 2)]
        restore_and_wait(cql, f'{ks}.t2', f'{ks}.t2')
        assert contents(cql, f'{ks}.t2', 'p, v.a, v.b') == [(1, 1, 'x')]
    finally:
        cql.execute(f'DROP KEYSPACE IF EXISTS {ks}')


# Check that if continuous_backup_location was changed since a table was dropped,
# a restore doesn't silently find nothing in the new location. It is refused
# with an error that has the old location, and works when this is set again.
def test_restore_dropped_table_from_old_location(cql, keyspace, s3_location):
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p) VALUES (1)')
        cql.execute(f'DROP TABLE {source}')
        # Wait until the write is in the old location.
        restore_and_wait(cql, target, source)
        cql.execute(f'DROP TABLE {target}')
        old = cluster_configs(cql)['continuous_backup_location']
        new = json.dumps(json.loads(old) | {'prefix': unique_name()})
        cql.execute(f"ALTER CLUSTER WITH continuous_backup_location = '{new}'")
        try:
            with pytest.raises(InvalidRequest, match=re.escape(f'the backup of {source} is in {old}')):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
        finally:
            cql.execute(f"ALTER CLUSTER WITH continuous_backup_location = '{old}'")
        restore_and_wait(cql, target, source)
        assert contents(cql, target) == [(1,)]


# Check that a table that never had continuous backup can't be restored after it
# is dropped.
def test_restore_dropped_table_without_backup(cql, keyspace, location):
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY') as source, new_name(cql, keyspace) as target:
        before = now_micros()
        cql.execute(f'DROP TABLE {source}')
        for time in ['', f' USING TIMESTAMP {before}']:
            with pytest.raises(InvalidRequest, match="doesn't exist"):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}{time}')
        assert not restorable_tables(cql, source)


# Check that after continuous backup is disabled, the table can still be restored
# to a time before that, with its schema from that time, but not to a later time.
# This is so also after it is enabled again, and after the table is dropped.
def test_restore_to_before_backup_was_disabled(cql, keyspace, s3_location):
    disabled = 'continuous backup of the table was disabled at'
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        def check(time, expected, warning=None):
            row = restore_and_wait(cql, target, source, f' USING TIMESTAMP {time}' if time else '')
            assert contents(cql, target) == expected
            assert row.warnings is None if warning is None else warning in row.warnings
            cql.execute(f'DROP TABLE {target}')
        def check_refused(time):
            with pytest.raises(InvalidRequest, match=disabled):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source} USING TIMESTAMP {time}')
        cql.execute(f'INSERT INTO {source} (p) VALUES (1)')
        first = now_micros()
        cql.execute(f'INSERT INTO {source} (p) VALUES (2)')
        # None of these writes was uploaded yet.
        cql.execute(f'ALTER TABLE {source} WITH continuous_backup_enabled = false')
        cql.execute(f'ALTER TABLE {source} ADD v int')
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (3, 3)')
        def check_before(warning):
            check(first, [(1,)])
            check(None, [(1,), (2,)], warning)
        check_before(disabled)
        in_gap = now_micros()
        check_refused(in_gap)
        [row] = restorable_tables(cql, source)
        assert row.dropped is None and row.latest < to_datetime(in_gap)

        cql.execute(f'ALTER TABLE {source} WITH continuous_backup_enabled = true')
        wait_for_snapshot(cql, source)
        check(None, [(1, None), (2, None), (3, 3)])
        check(first, [(1,)])
        check_refused(in_gap)
        # There are two ranges, and none of them has this time.
        old, new = restorable_tables(cql, source)
        assert old.earliest == row.earliest and old.latest == row.latest and old.backup_start == row.backup_start
        assert old.latest < to_datetime(in_gap) < new.backup_start < new.earliest <= new.latest
        ks, cf = source.split('.')
        [r] = restore_api(cql, 'GET', 'restorable_range', keyspace=ks, table=cf)
        assert len(r['ranges']) == 2
        assert r['earliest'] == r['ranges'][0]['earliest'] and r['latest'] == r['ranges'][1]['latest']

        cql.execute(f'ALTER TABLE {source} WITH continuous_backup_enabled = false')
        before_drop = now_micros()
        cql.execute(f'DROP TABLE {source}')
        after_drop = now_micros()
        check(None, [(1, None), (2, None), (3, 3)], disabled)
        check(first, [(1,)])
        check_refused(before_drop)
        rows = restorable_tables(cql, source)
        assert len(rows) == 2
        for row in rows:
            # The times in this table are in milliseconds.
            assert to_datetime(before_drop - 1000) <= row.dropped <= to_datetime(after_drop)
            assert row.latest < row.dropped


# Check that after continuous backup is disabled, and the table is changed in a
# way that is not allowed with it, the table can still be restored to a time
# before that, and is listed.
def test_restore_table_that_cannot_have_backup_any_more(cql, keyspace, s3_location):
    with new_tablets_keyspace(cql) as ks, new_source_table(cql, ks, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p) VALUES (1)')
        cql.execute(f'ALTER TABLE {source} WITH continuous_backup_enabled = false')
        cql.execute(f'ALTER KEYSPACE {ks} WITH durable_writes = false')
        [row] = restorable_tables(cql, source)
        assert row.earliest < row.latest and row.dropped is None
        restore_and_wait(cql, target, source)
        assert contents(cql, target) == [(1,)]


# Check system.restorable_tables: it has the tables with continuous backup and
# those that were dropped, each table can be restored to both ends of its range,
# and every user can read it.
def test_restorable_tables(cql, keyspace, s3_location):
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_source_table(cql, keyspace, 'p int PRIMARY KEY') as other, new_name(cql, keyspace) as target:
        assert not restorable_tables(cql, other)
        created, period = to_datetime(now_micros()), backup_periods(cql, source)[-1]
        [row] = restorable_tables(cql, source)
        assert row.table_id == period.table_id
        assert to_datetime(period.start_writetime) <= row.earliest <= created <= row.latest + timedelta(milliseconds=1)
        assert row.dropped is None
        cql.execute(f'DROP TABLE {source}')
        end = to_datetime(backup_periods(cql, source)[-1].end_writetime)
        cql.execute(f'CREATE TABLE {source} (p int PRIMARY KEY) {PITR}')
        rows = {row.dropped: row for row in restorable_tables(cql, source)}
        assert len(rows) == 2 and rows[None].table_id == backup_periods(cql, source)[-1].table_id
        dropped = rows.pop(None) and next(iter(rows.values()))
        assert dropped.table_id == period.table_id
        assert dropped.earliest == row.earliest
        assert end - timedelta(milliseconds=2) < dropped.latest <= end
        assert end - timedelta(milliseconds=1) < dropped.dropped <= end
        for t in [dropped.earliest, dropped.latest]:
            assert restore_and_wait(cql, target, source, f" WITH restore_timestamp = '{t.isoformat(timespec='milliseconds')}+0000'").source_table_id == dropped.table_id
            cql.execute(f'DROP TABLE {target}')
        # The REST API has the same.
        ks, cf = source.split('.')
        ranges = restore_api(cql, 'GET', 'restorable_range', keyspace=ks, table=cf)
        assert {r['table_id']: 'dropped' in r for r in ranges} == {str(dropped.table_id): True, str(backup_periods(cql, source)[-1].table_id): False}
        [r] = [r for r in ranges if 'dropped' in r]
        assert to_micros(datetime.fromisoformat(r['latest'])) == backup_periods(cql, source)[0].end_writetime - 1
        # A table that can't be restored to any time is also listed.
        cql.execute(f'ALTER TABLE {other} {PITR}')
        with new_user(cql) as user, new_session(cql, user) as session:
            assert {row.dropped is None for row in restorable_tables(session, source)} == {True, False}


# Check that a table that was truncated can be restored to a time before the
# TRUNCATE, with the data that it deleted, and to a time after it, without that
# data. After the TRUNCATE a snapshot is taken immediately, and then restores
# are exact. For the short time between them, there is only the timestamp of
# each write to tell whether it was before the TRUNCATE, and a warning says so.
def test_restore_truncated_table(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p) VALUES (1)')
        before = now_micros()
        cql.execute(f'TRUNCATE {source}')
        period = backup_periods(cql, source)[-1]
        requested, truncated = period.older_writes_until, period.start_writetime
        assert before < requested < truncated < now_micros()
        # The write at requested + 1 is like one that was made during the
        # TRUNCATE. It isn't known if the TRUNCATE deleted it, so it is restored.
        for p, timestamp in [(2, truncated + 1), (3, requested), (4, truncated + 10), (5, requested + 1)]:
            cql.execute(f'INSERT INTO {source} (p) VALUES ({p}) USING TIMESTAMP {timestamp}')
        assert 'the table was truncated' in restore_and_wait(cql, target, source, f' USING TIMESTAMP {truncated + 5}').warnings
        assert contents(cql, target) == [(2,), (5,)]
        cql.execute(f'DROP TABLE {target}')
        wait_for_snapshot(cql, source)
        for time, expected in [(f' USING TIMESTAMP {before}', [(1,)]), ('', [(2,), (3,), (4,), (5,)])]:
            assert restore_and_wait(cql, target, source, time).warnings is None
            assert contents(cql, target) == expected
            cql.execute(f'DROP TABLE {target}')


# Check that deleted data doesn't come back to life if the tombstone is restored
# before the older write that it deletes. By the table's tombstone_gc it can be
# purged at once, but this must not happen before everything is restored.
def test_restore_keeps_tombstones(cql, keyspace, s3_location):
    extra = PITR + " AND tombstone_gc = {'mode': 'immediate'}"
    with new_test_table(cql, keyspace, 'p int, c int, v blob, PRIMARY KEY (p, c)', extra) as source, new_name(cql, keyspace) as target:
        t = now_micros()
        cql.execute(f'DELETE FROM {source} USING TIMESTAMP {t} WHERE p = 1 AND c = 1')
        # Data is restored in batches, and this is enough to end the first one.
        cql.execute(f'INSERT INTO {source} (p, c, v) VALUES (1, 2, %s)', [bytes(1024 * 1024)])
        cql.execute(f"INSERT INTO {source} (p, c, v) VALUES (1, 1, 0x01) USING TIMESTAMP {t - 1000}")
        # A tombstone isn't purged if it is from the same second as the oldest
        # write to the new table that is in the commitlog, or later.
        sleep_till_whole_second()
        with rest_api.scylla_inject_error(cql, 'pitr_replay_pause'):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            rest_api.wait_for_injection_enter(cql, 'pitr_replay_pause')
            nodetool.compact(cql, target)
        assert wait_until_ended(cql, target).status == 'DONE'
        # The cache may still have a tombstone that was already purged from disk.
        assert sorted(cql.execute(f'SELECT p, c FROM {target} BYPASS CACHE')) == [(1, 2)]


# The archive of one node is replayed by several requests if this takes long.
# Check that no write is lost between them, by having each request end after one
# object.
def test_restore_many_requests(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int, c int, PRIMARY KEY (p, c)', PITR) as source, new_name(cql, keyspace) as target:
        for c in range(5):
            cql.execute(f'INSERT INTO {source} (p, c) VALUES (1, {c})')
            # Ends the object.
            rest_api.post_request(cql, 'storage_service/continuous_backup/sync')
        with rest_api.scylla_inject_error(cql, 'pitr_replay_short_requests'):
            restore_and_wait(cql, target, source)
        assert [row.c for row in cql.execute(f'SELECT c FROM {target}')] == list(range(5))


# Check that a table with CDC is restored, without its CDC log.
def test_restore_cdc(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY, v int', PITR + " AND cdc = {'enabled': true}") as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (1, 2)')
        cql.execute(f'UPDATE {source} SET v = 3 WHERE p = 1')
        restore_and_wait(cql, target, source)
        assert contents(cql, target) == [(1, 3)]
        assert table_exists(cql, f'{source}_scylla_cdc_log')
        assert not table_exists(cql, f'{target}_scylla_cdc_log')


# Check that the backup location can't be changed while a table is being
# restored from it, also if no table has continuous backup any more.
def test_change_location_during_restore(cql, keyspace, location):
    with new_name(cql, keyspace) as source, new_name(cql, keyspace) as target:
        cql.execute(f'CREATE TABLE {source} (p int PRIMARY KEY) {PITR}')
        cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
        cql.execute(f'DROP TABLE {source}')
        for value in ['null', """'{"endpoint": "pitr_test_endpoint", "bucket": "other"}'"""]:
            with pytest.raises((ConfigurationException, InvalidRequest), match='being restored'):
                cql.execute(f'ALTER CLUSTER WITH continuous_backup_location = {value}')
        cql.execute(f'DROP TABLE {target}')
        wait_until_ended(cql, target)
        cql.execute('ALTER CLUSTER WITH continuous_backup_location = null')


# Check that the replication of a keyspace can't be changed while a table in it is
# being restored: this may remove the only replica that has some of the data.
def test_change_replication_during_restore(cql, s3_location):
    with new_tablets_keyspace(cql) as ks, new_test_table(cql, ks, 'p int PRIMARY KEY', PITR) as source, new_name(cql, ks) as target:
        dc = cql.execute('SELECT data_center FROM system.local').one().data_center
        alter = f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', '{dc}': 1}}"
        with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            with pytest.raises(InvalidRequest, match='being restored'):
                cql.execute(alter)
            # Check that other options of the keyspace can be changed.
            cql.execute(f'ALTER KEYSPACE {ks} WITH auto_repair_enabled = false')
        assert wait_until_ended(cql, target).status == 'DONE'
        cql.execute(alter)


# Check that after the restore the table is an ordinary table, and which of the
# properties of the source it has.
def test_restored_table_schema(cql, keyspace, s3_location):
    schema = 'p int, c text, s int static, v frozen<map<int, text>>, d int, e bigint TTL, PRIMARY KEY (p, c)'
    extra = PITR + (" AND CLUSTERING ORDER BY (c DESC) AND comment = 'hello' AND gc_grace_seconds = 1234 "
                    "AND tombstone_gc = {'mode': 'immediate'} AND compression = {'sstable_compression': 'ZstdCompressor'} "
                    "AND cdc = {'enabled': true}")
    with new_test_table(cql, keyspace, schema, extra) as source, new_name(cql, keyspace) as target:
        cql.execute(f'ALTER TABLE {source} DROP d')
        cql.execute(f'CREATE INDEX ON {source} (s)')
        cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
        assert wait_until_ended(cql, target).status == 'DONE'
        # WITH INTERNALS also describes the dropped column.
        def describe(table):
            rows = cql.execute(f'DESC TABLE {table} WITH INTERNALS')
            statements = [re.sub(r'(WITH|AND) ID = \S+', r'\1', r.create_statement) for r in rows if r.type == 'table']
            return statements[0].replace(table, 'the_table')
        expected = re.sub(r"\n +AND (cdc|continuous_backup_enabled) = .*?(?=;|\n)", '', describe(source))
        assert describe(target) == expected
        assert "'immediate'" in expected and 'DROP d' in expected and 'cdc' not in expected
        # Restoring doesn't enable continuous backup for the new table.
        assert not table_configs(cql, *target.split('.'))
        cql.execute(f"INSERT INTO {target} (p, c, s) VALUES (1, 'x', 3)")
        assert list(cql.execute(f'SELECT p, c, s FROM {target}')) == [(1, 'x', 3)]
        cql.execute(f"ALTER TABLE {target} WITH comment = 'bye'")


# The fields of a user-defined type, as [(name, type)], or None if it doesn't
# exist.
def type_fields(cql, keyspace, name):
    row = cql.execute(f"SELECT field_names, field_types FROM system_schema.types WHERE keyspace_name = '{keyspace}' AND type_name = '{name}'").one()
    return row and list(zip(row.field_names, row.field_types))


# Check that a table can be restored to another keyspace, also when it uses
# user-defined types in every possible way: not frozen, frozen, inside
# collections, tuples and other types, in a static column and in the key. The
# types are created in the other keyspace, the first time. One partition is
# restored from a snapshot, and the other from the commitlog.
def test_restore_to_another_keyspace(cql, keyspace, s3_location):
    with new_tablets_keyspace(cql) as other, new_name(cql, other) as target, new_name(cql, other) as target2, \
            new_type(cql, keyspace, '(a int, b text)') as inner, \
            new_type(cql, keyspace, f'(x int, "Y" frozen<{inner}>, z frozen<set<frozen<{inner}>>>)') as outer, \
            new_type(cql, keyspace, '(a int)') as unused:
        schema = f"""p frozen<{inner}>, c frozen<{inner}>, s {inner} static, u {outer}, f frozen<{outer}>, l list<frozen<{inner}>>,
                     m map<frozen<{inner}>, int>, t tuple<int, frozen<{inner}>>, v int, PRIMARY KEY (p, c)"""
        with new_source_table(cql, keyspace, schema) as source:
            i = "{a: 1, b: 'x'}"
            o = f'{{x: 2, "Y": {i}, z: {{{i}}}}}'
            def write(p):
                cql.execute(f'INSERT INTO {source} (p, c, s, u, f, l, m, t, v) VALUES ({p}, {i}, {i}, {o}, {o}, [{i}], {{{i}: 3}}, (4, {i}), 5)')
                cql.execute(f'UPDATE {source} SET u.x = 7 WHERE p = {p} AND c = {i}')
            write(i)
            cql.execute(f'ALTER TABLE {source} {PITR}')
            wait_for_snapshot(cql, source)
            write("{a: 2, b: 'y'}")
            # Read as JSON, because in the driver each type is another class.
            expected = contents(cql, source, 'JSON *')
            assert len(expected) == 2 and all('null' not in row.json for row in expected)
            for t in [target, target2]:
                assert restore_and_wait(cql, t, source).warnings is None
                assert contents(cql, t, 'JSON *') == expected
            name = lambda t: t.split('.')[1]
            for t in [inner, outer]:
                assert type_fields(cql, other, name(t)) == type_fields(cql, keyspace, name(t)) != None
            assert type_fields(cql, other, name(unused)) is None
            # The new table can be written to.
            cql.execute(f'UPDATE {target} SET u.x = 8 WHERE p = {i} AND c = {i}')
            assert cql.execute(f'SELECT u.x FROM {target} WHERE p = {i} AND c = {i}').one()[0] == 8


# The CREATE statements of the indexes and materialized views of a table, without
# the names of the table and the keyspace.
def describe_views(cql, table):
    ks, cf = table.split('.')
    return sorted(r.create_statement.replace(f'{ks}.', '').replace(f' {cf}', ' base') for r in cql.execute(f'DESC TABLE {table}') if r.type != 'table')


# Check that the secondary indexes and materialized views of a table are restored
# too: those that it had at the requested time, with their properties. Use views
# and indexes of every type. Check that they have the restored data, and that they
# follow writes to the new table: new rows, changes of every indexed column of
# rows that were restored, and deletions.
def test_restore_indexes_and_views(cql, keyspace, s3_location):
    with new_tablets_keyspace(cql) as other, new_name(cql, other) as target, new_type(cql, keyspace, '(a int)') as udt, \
            new_source_table(cql, keyspace, f'p int, c int, v int, w int, x int, m map<text, int>, fl frozen<list<int>>, u frozen<{udt}>, vec vector<float, 3>, s int static, PRIMARY KEY (p, c)', PITR) as source:
        mv1, mv2, mv3 = unique_name(), unique_name(), unique_name()
        ks, cf = source.split('.')
        where = 'p IS NOT NULL AND c IS NOT NULL'
        try:
            for statement in [
                    f'CREATE INDEX ON {source} (v)',
                    f"CREATE INDEX ind_w_{cf} ON {source} (w) WITH comment = 'hello'",
                    f'CREATE INDEX ON {source} (c)',
                    f'CREATE INDEX ON {source} (s)',
                    f'CREATE INDEX ON {source} ((p), x)',
                    f'CREATE INDEX keys_{cf} ON {source} (KEYS(m))',
                    f'CREATE INDEX values_{cf} ON {source} (VALUES(m))',
                    f'CREATE INDEX entries_{cf} ON {source} (ENTRIES(m))',
                    f'CREATE INDEX ON {source} (FULL(fl))',
                    f"CREATE CUSTOM INDEX ON {source} (vec) USING 'vector_index'",
                    f'CREATE MATERIALIZED VIEW {ks}.{mv1} AS SELECT p, c, v, w, m FROM {source} WHERE v IS NOT NULL AND {where} PRIMARY KEY (v, c, p) '
                     "WITH CLUSTERING ORDER BY (c DESC) AND comment = 'hi' AND gc_grace_seconds = 1234",
                    f'CREATE MATERIALIZED VIEW {ks}.{mv2} AS SELECT p, c, u FROM {source} WHERE u IS NOT NULL AND p IS NOT NULL AND c > 3 PRIMARY KEY ((u, p), c)']:
                cql.execute(statement)
            for i in range(20):
                cql.execute(f"INSERT INTO {source} (p, c, v, w, x, m, fl, u) VALUES ({i % 3}, {i}, {i % 5}, {i % 4}, {i % 2}, {{'a': {i}, 'k{i}': 1}}, [{i % 2}], {{a: {i % 3}}})")
                cql.execute(f'UPDATE {source} SET s = {i} WHERE p = {i % 3}')
            cql.execute(f'DELETE FROM {source} WHERE p = 1 AND c = 1')
            expected_views = describe_views(cql, source)
            queries = ['SELECT * FROM {base} WHERE v = 2', 'SELECT * FROM {base} WHERE w = 2', 'SELECT * FROM {base} WHERE c = 3',
                       'SELECT * FROM {base} WHERE s = 19', 'SELECT * FROM {base} WHERE p = 2 AND x = 1',
                       "SELECT * FROM {base} WHERE m CONTAINS KEY 'k4'", 'SELECT * FROM {base} WHERE m CONTAINS 1', "SELECT * FROM {base} WHERE m['a'] = 5",
                       'SELECT * FROM {base} WHERE fl = [1]', f'SELECT * FROM {{ks}}.{mv1}', f'SELECT * FROM {{ks}}.{mv2}']
            # Each query on the base table fails if its index doesn't exist. The
            # vector index can be used only with a vector store.
            def results(table):
                return [sorted(str(row).replace(table.split('.')[0], '') for row in cql.execute(q.format(base=table, ks=table.split('.')[0]))) for q in queries]
            expected = results(source)
            assert all(expected)
            before = now_micros()

            # These changes are after the requested time.
            cql.execute(f"ALTER MATERIALIZED VIEW {ks}.{mv1} WITH comment = 'bye'")
            cql.execute(f'DROP MATERIALIZED VIEW {ks}.{mv2}')
            cql.execute(f'CREATE MATERIALIZED VIEW {ks}.{mv3} AS SELECT p, c, x FROM {source} WHERE {where} PRIMARY KEY (c, p)')
            cql.execute(f'DROP INDEX {ks}.ind_w_{cf}')
            row = restore_and_wait(cql, target, source, f' USING TIMESTAMP {before}')
            assert row.warnings is None
            # The definitions of the views were kept there only until the end.
            assert row.views is None
            assert describe_views(cql, target) == expected_views
            assert results(target) == expected
            # Compares what is read through each index and view, for every value
            # that is, or was, in the new table, with all the rows of the table.
            def check_indexes():
                rows = list(cql.execute(f'SELECT * FROM {target}'))
                def check(where, matches):
                    found = sorted((r.p, r.c) for r in cql.execute(f'SELECT p, c FROM {target} WHERE {where}'))
                    assert found == sorted((r.p, r.c) for r in rows if matches(r)), where
                for i in [*range(22), 100, 200]:
                    for column in ['v', 'w', 'c', 's']:
                        check(f'{column} = {i}', lambda r: getattr(r, column) == i)
                    for p in [0, 1, 2, 100]:
                        check(f'p = {p} AND x = {i}', lambda r: r.p == p and r.x == i)
                    check(f"m CONTAINS KEY 'k{i}'", lambda r: f'k{i}' in (r.m or {}))
                    check(f'm CONTAINS {i}', lambda r: i in (r.m or {}).values())
                    check(f"m['a'] = {i}", lambda r: (r.m or {}).get('a') == i)
                    check(f'fl = [{i}]', lambda r: r.fl == [i])
                assert sorted(map(str, cql.execute(f'SELECT p, c, v, w, m FROM {other}.{mv1}'))) == \
                    sorted(str(r) for r in cql.execute(f'SELECT p, c, v, w, m FROM {target}') if r.v is not None)
                assert sorted(map(str, cql.execute(f'SELECT p, c, u FROM {other}.{mv2}'))) == \
                    sorted(str(r) for r in cql.execute(f'SELECT p, c, u FROM {target}') if r.u is not None and r.c is not None and r.c > 3)
            check_indexes()
            old_view = contents(cql, f'{ks}.{mv1}')
            for statements in [
                    ["INSERT INTO {} (p, c, v, w, x, m, fl, u) VALUES (100, 100, 100, 100, 100, {{'a': 100, 'k100': 100}}, [100], {{a: 100}})",
                     'UPDATE {} SET s = 100 WHERE p = 100',
                     # Change rows that were restored.
                     'UPDATE {} SET v = 200, w = 200, x = 200, fl = [200], u = {{a: 200}} WHERE p = 2 AND c = 5',
                     "UPDATE {} SET m = m + {{'a': 200, 'k200': 200}} WHERE p = 2 AND c = 5",
                     'UPDATE {} SET s = 200 WHERE p = 2'],
                    ["DELETE m['k8'] FROM {} WHERE p = 2 AND c = 8",
                     'DELETE v, w, x, m, fl, u FROM {} WHERE p = 2 AND c = 11',
                     'DELETE FROM {} WHERE p = 0 AND c = 6',
                     'DELETE FROM {} WHERE p = 0 AND c >= 12',
                     'DELETE FROM {} WHERE p = 1']]:
                for statement in statements:
                    cql.execute(statement.format(target))
                check_indexes()
            # The views of the source are others.
            assert contents(cql, f'{ks}.{mv1}') == old_view
        finally:
            for mv in [mv1, mv2, mv3]:
                cql.execute(f'DROP MATERIALIZED VIEW IF EXISTS {ks}.{mv}')
                cql.execute(f'DROP MATERIALIZED VIEW IF EXISTS {other}.{mv}')


# Check the names of the indexes of the new table. An index that has the default
# name gets the default name for the new table. Another index keeps its name,
# but if it is taken in the keyspace, a number is added to it, and there is a
# warning. Cassandra's CREATE TABLE ... LIKE does the same.
def test_restore_index_names(cql, keyspace, s3_location):
    def index_names(table):
        ks, cf = table.split('.')
        return {r.index_name for r in cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name = '{ks}' AND table_name = '{cf}'")}
    with new_tablets_keyspace(cql) as other, new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int, w int', PITR) as source, \
            new_name(cql, keyspace) as target, new_name(cql, keyspace) as target2, new_name(cql, other) as target3:
        name = lambda t: t.split('.')[1]
        my = unique_name()
        cql.execute(f'CREATE INDEX ON {source} (v)')
        cql.execute(f'CREATE INDEX {my} ON {source} (w)')
        assert index_names(source) == {f'{name(source)}_v_idx', my}
        for t, number in [(target, '_1'), (target2, '_2'), (target3, '')]:
            warnings = restore_and_wait(cql, t, source).warnings
            assert index_names(t) == {f'{name(t)}_v_idx', my + number}
            if number:
                assert f'the name of the index {my} is taken' in warnings and my + number in warnings
            else:
                assert warnings is None
        # A number can also be added to a default name, but without a warning.
        cql.execute(f'DROP INDEX {keyspace}.{my}')
        cql.execute(f'DROP TABLE {target}')
        with new_test_table(cql, keyspace, 'p int PRIMARY KEY, v int') as table:
            cql.execute(f'CREATE INDEX {name(target)}_v_idx ON {table} (v)')
            assert restore_and_wait(cql, target, source).warnings is None
            assert index_names(target) == {f'{name(target)}_v_idx_1'}
        # The indexes of a dropped table are dropped too, so their names are free.
        cql.execute(f'DROP TABLE {source}')
        assert restore_and_wait(cql, source, source).warnings is None
        assert index_names(source) == {f'{name(source)}_v_idx'}


# Check that a materialized view always keeps its name, because a user of the
# view needs to know it. So if the name is taken in the keyspace of the new
# table, usually by the view of the source, the restore is refused.
def test_restore_view_name_taken(cql, keyspace, s3_location):
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int', PITR) as source, new_name(cql, keyspace) as target:
        mv = f'{keyspace}.{unique_name()}'
        cql.execute(f'CREATE MATERIALIZED VIEW {mv} AS SELECT * FROM {source} WHERE v IS NOT NULL AND p IS NOT NULL PRIMARY KEY (v, p)')
        try:
            cql.execute(f'INSERT INTO {source} (p, v) VALUES (1, 2)')
            with_view = now_micros()
            # The error explains how to restore the table anyway.
            with pytest.raises(InvalidRequest, match=f"already has a table or a view with this name.*WITH views = {{'{mv.split('.')[1]}': '<new name>'}}"):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            cql.execute(f'DROP MATERIALIZED VIEW {mv}')
            cql.execute(f'DROP TABLE {source}')
            restore = f'RESTORE TABLE {target} FROM TABLE {source} USING TIMESTAMP {with_view}'
            # Now the name is free. If it gets taken during the restore, it is
            # better to have the new table without the view than to fail.
            with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
                cql.execute(restore)
                # Another restore already needs to know that the name is taken.
                with pytest.raises(InvalidRequest, match='already has a table or a view with this name'):
                    cql.execute(f'RESTORE TABLE {target}_2 FROM TABLE {source} USING TIMESTAMP {with_view}')
                cql.execute(f'CREATE TABLE {mv} (p int PRIMARY KEY)')
            row = wait_until_ended(cql, target)
            assert row.status == 'DONE' and f"the view {mv.split('.')[1]} was not created" in row.warnings
            assert contents(cql, target) == [(1, 2)]
            cql.execute(f'DROP TABLE {mv}')
            cql.execute(f'DROP TABLE {target}')
            cql.execute(restore)
            assert wait_until_ended(cql, target).warnings is None
            assert contents(cql, mv) == [(2, 1)]
        finally:
            cql.execute(f'DROP MATERIALIZED VIEW IF EXISTS {mv}')


# Check the options "views" and "indexes", which choose other names for the views
# and indexes of the new table, or not to restore some of them. So a table that
# has materialized views can be restored also into its own keyspace.
def test_restore_choose_views_and_indexes(cql, keyspace, s3_location):
    def views_and_indexes(table):
        ks, cf = table.split('.')
        views = {r.view_name for r in cql.execute(f"SELECT view_name, base_table_name FROM system_schema.views WHERE keyspace_name = '{ks}'") if r.base_table_name == cf}
        indexes = {r.index_name for r in cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name = '{ks}' AND table_name = '{cf}'")}
        return views - {f'{index}_index' for index in indexes}, indexes
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int, w int, x int, vec vector<float, 3>', PITR) as source, new_name(cql, keyspace) as target:
        mv1, mv2, mv3, ind, vector_ind, new = [unique_name() for i in range(6)]
        # A name that needs quotes.
        mv3 = mv3.upper()
        default_ind, new_default_ind = [f"{t.split('.')[1]}_w_idx" for t in [source, target]]
        try:
            for mv in [mv1, mv2, mv3]:
                cql.execute(f'CREATE MATERIALIZED VIEW {keyspace}."{mv}" AS SELECT * FROM {source} WHERE v IS NOT NULL AND p IS NOT NULL PRIMARY KEY (v, p)')
            cql.execute(f'CREATE INDEX {ind} ON {source} (v)')
            cql.execute(f'CREATE INDEX ON {source} (w)')
            # This index has no view.
            cql.execute(f"CREATE CUSTOM INDEX {vector_ind} ON {source} (vec) USING 'vector_index'")
            cql.execute(f'INSERT INTO {source} (p, v, w, x) VALUES (1, 2, 3, 4)')
            # The expected indexes are those of the columns v, w and vec.
            for options, views, indexes in [
                    (f"views = {{'{mv1}': '{new}', '{mv2}': null, '*': '*_r'}}", {new, f'{mv3}_r'}, (f'{ind}_1', new_default_ind, f'{vector_ind}_1')),
                    (f"views = {{'*': 'R_*'}} AND indexes = {{'{ind}': '{new}'}}", {f'R_{mv}' for mv in [mv1, mv2, mv3]}, (new, new_default_ind, f'{vector_ind}_1')),
                    (f"views = {{'*': null}} AND indexes = {{'{ind}': 'null', '*': '*_*'}}", set(), (None, f'{default_ind}_{default_ind}', f'{vector_ind}_{vector_ind}')),
                    # The chosen name is the default name of the other index.
                    (f"views = null AND indexes = {{'{ind}': '{new_default_ind}', '{vector_ind}': null}}", set(), (new_default_ind, f'{new_default_ind}_1', None)),
                    ("views = {'*': null} AND indexes = null", set(), (None, None, None))]:
                restore_and_wait(cql, target, source, f' USING TIMESTAMP {now_micros()} WITH {options}')
                assert views_and_indexes(target) == (views, set(indexes) - {None})
                assert contents(cql, target, 'p, v, w, x') == [(1, 2, 3, 4)]
                for view in views:
                    assert contents(cql, f'{keyspace}."{view}"', 'v, p, w, x') == [(2, 1, 3, 4)]
                for index, restriction in zip(indexes, ['v = 2', 'w = 3']):
                    if index:
                        assert list(cql.execute(f'SELECT p FROM {target} WHERE {restriction}')) == [(1,)]
                    else:
                        with pytest.raises(InvalidRequest, match='ALLOW FILTERING'):
                            cql.execute(f'SELECT p FROM {target} WHERE {restriction}')
                for view in views:
                    cql.execute(f'DROP MATERIALIZED VIEW {keyspace}."{view}"')
                cql.execute(f'DROP TABLE {target}')
            skip_views = "views = {'*': null}"
            for options, error in [
                    ("views = {'no_such': 'x'}", 'had no materialized view no_such at the requested time'),
                    # The view that belongs to an index has no name of its own.
                    (f"views = {{'{ind}_index': 'x'}}", 'had no materialized view'),
                    (f"{skip_views} AND indexes = {{'no_such': null}}", 'had no index no_such at the requested time'),
                    (f"views = {{'{mv3.lower()}': null}}", 'had no materialized view'),
                    (f"views = {{'{mv1}': '{mv2}', '*': '*_r'}}", f'the materialized view {mv1} can.t have the name {mv2}, because this name is taken'),
                    ("views = {'*': 'same'}", 'this name is taken'),
                    (f"views = {{'*': '{target.split('.')[1]}'}}", 'this name is taken'),
                    (f"views = {{'{mv1}': '{new}'}}", 'already has a table or a view with this name'),
                    # Without a choice, an index would get another name.
                    (f"{skip_views} AND indexes = {{'{ind}': '{default_ind}'}}", 'this name is taken'),
                    ("views = {'*': 'a-b'}", 'is not valid'), ("views = {'*': ''}", 'is not valid'), ("views = {'*': '../*'}", 'is not valid'),
                    (f"{skip_views} AND indexes = {{'*': '{'x' * 200}'}}", 'is longer than 192'), ("views = {'*': '**********'}", 'is longer than 192'),
                    # Replacing so many stars would take long.
                    (f"views = {{'*': '{'*' * 100000}'}}", 'is longer than 192')]:
                with pytest.raises(InvalidRequest, match=error):
                    cql.execute(f'RESTORE TABLE {target} FROM TABLE {source} WITH {options}')
            for options in ["views = 'x'", "indexes = 'null'", "views = {'a': {'b': 'c'}}", "views = {'a': ['b']}", "views = {'a': 'b', 'a': 'c'}"]:
                with pytest.raises(SyntaxException):
                    cql.execute(f'RESTORE TABLE {target} FROM TABLE {source} WITH {options}')
            assert not table_exists(cql, target)
            # Names that were chosen in another restore, which didn't create its
            # views and indexes yet, are taken too.
            with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
                cql.execute(f"RESTORE TABLE {target} FROM TABLE {source} WITH views = {{'*': '*_r'}} AND indexes = {{'{ind}': '{new}'}}")
                for options in ["views = {'*': '*_r'}", f"views = null AND indexes = {{'{vector_ind}': '{new}'}}"]:
                    with pytest.raises(InvalidRequest, match='this name is taken'):
                        cql.execute(f'RESTORE TABLE {target}_2 FROM TABLE {source} WITH {options}')
                cql.execute(f'DROP TABLE {target}')
        finally:
            for table in [source, target]:
                for view in views_and_indexes(table)[0]:
                    cql.execute(f'DROP MATERIALIZED VIEW {keyspace}."{view}"')


# Check the option "types", which chooses other names for the user-defined types
# that the new table uses. Use types inside other types, in the key and in a
# materialized view, and an extreme case where two types exchange their names.
# One row is restored from a snapshot, and the other from the commitlog.
def test_restore_choose_types(cql, keyspace, s3_location):
    with new_tablets_keyspace(cql) as other, new_name(cql, other) as target, \
            new_type(cql, keyspace, '(a int, b text)') as full_inner, \
            new_type(cql, keyspace, f"(x int, y frozen<{full_inner.split('.')[1]}>)") as full_outer:
        inner, outer, mv = full_inner.split('.')[1], full_outer.split('.')[1], unique_name()
        schema = f'p frozen<{inner}>, c frozen<{outer}>, u {outer}, l list<frozen<{inner}>>, v int, PRIMARY KEY (p, c)'
        with new_source_table(cql, keyspace, schema) as source:
            i = "{a: 1, b: 'x'}"
            o = f'{{x: 2, y: {i}}}'
            insert = f'INSERT INTO {source} (p, c, u, l, v) VALUES ({i}, {o}, {o}, [{i}], 5)'
            cql.execute(insert)
            cql.execute(f'CREATE MATERIALIZED VIEW {keyspace}.{mv} AS SELECT * FROM {source} WHERE v IS NOT NULL AND p IS NOT NULL AND c IS NOT NULL PRIMARY KEY (v, p, c)')
            try:
                cql.execute(f'ALTER TABLE {source} {PITR}')
                wait_for_snapshot(cql, source)
                cql.execute(insert.replace('a: 1', 'a: 2'))
                # Types with these names already exist, and they are different.
                cql.execute(f'CREATE TYPE {other}.{inner} (something text)')
                cql.execute(f'CREATE TYPE {other}.{outer} (something int)')
                for options, error in [
                        (f"{{'{inner}': 'x'}}", f'another type with the name {outer}'),
                        ("{'no_such': 'x'}", 'had no user-defined type no_such'),
                        (f"{{'{inner}': null, '*': '*_r'}}", "can't be restored without it"),
                        ('null', "can't be restored without it"),
                        ("{'*': 'same'}", "can't both have the name same"),
                        ("{'*': 'int'}", 'is reserved'), ("{'*': 'empty'}", 'is reserved'), ("{'*': 'date'}", 'is reserved'),
                        ("{'*': 'a b'}", 'is not valid')]:
                    with pytest.raises(InvalidRequest, match=error):
                        cql.execute(f'RESTORE TABLE {target} FROM TABLE {source} WITH types = {options}')
                assert not table_exists(cql, target)
                expected = contents(cql, source, 'JSON *')
                assert len(expected) == 2
                def check(options, new_inner, new_outer):
                    assert restore_and_wait(cql, target, source, f' WITH types = {options}').warnings is None
                    assert contents(cql, target, 'JSON *') == expected
                    assert contents(cql, f'{other}.{mv}', 'JSON p, c, l, u, v') == expected
                    assert type_fields(cql, other, new_inner) == [('a', 'int'), ('b', 'text')]
                    assert type_fields(cql, other, new_outer) == [('x', 'int'), ('y', f'frozen<{new_inner}>')]
                    types = {r.column_name: r.type for r in cql.execute(f"SELECT column_name, type FROM system_schema.columns WHERE keyspace_name = '{other}' AND table_name = '{target.split('.')[1]}'")}
                    assert types == {'p': f'frozen<{new_inner}>', 'c': f'frozen<{new_outer}>', 'u': new_outer, 'l': f'list<frozen<{new_inner}>>', 'v': 'int'}
                    # The new table can be written to.
                    cql.execute(f'UPDATE {target} SET u.x = 8 WHERE p = {i} AND c = {o}')
                    assert cql.execute(f'SELECT u.x FROM {target} WHERE p = {i} AND c = {o}').one()[0] == 8
                    cql.execute(f'DROP MATERIALIZED VIEW {other}.{mv}')
                    cql.execute(f'DROP TABLE {target}')
                check("{'*': '*_r'}", f'{inner}_r', f'{outer}_r')
                # Now these types exist. One of them is used again.
                check(f"{{'{inner}': '{inner}_r', '{outer}': 'new'}}", f'{inner}_r', 'new')
                # A chosen type may have other names of fields, with a warning.
                cql.execute(f'ALTER TYPE {other}.new RENAME x TO z')
                row = restore_and_wait(cql, target, source, f" WITH views = null AND types = {{'{inner}': '{inner}_r', '{outer}': 'new'}}")
                assert 'The type new now has fields with other names' in row.warnings
                assert cql.execute(f'SELECT u.z FROM {target}').one()[0] == 2
                cql.execute(f'DROP TABLE {target}')
                cql.execute(f'DROP TYPE {other}.{inner}')
                cql.execute(f'DROP TYPE {other}.{outer}')
                with pytest.raises(InvalidRequest, match="can't both have the name"):
                    cql.execute(f"RESTORE TABLE {target} FROM TABLE {source} WITH types = {{'{inner}': '{outer}'}}")
                check(f"{{'{inner}': '{outer}', '{outer}': '{inner}'}}", outer, inner)
            finally:
                cql.execute(f'DROP MATERIALIZED VIEW IF EXISTS {other}.{mv}')
                cql.execute(f'DROP MATERIALIZED VIEW {keyspace}.{mv}')


# Check that if the name of a vector index gets taken during the restore, the
# index of the new table gets another name, and there is a warning. It is not
# like other indexes, because it has no view: it is created only when the restore
# ends.
def test_restore_vector_index_name_taken(cql, keyspace, s3_location):
    schema = 'p int PRIMARY KEY, v vector<float, 3>'
    with new_source_table(cql, keyspace, schema, PITR) as source, new_tablets_keyspace(cql) as other, new_name(cql, other) as target, \
            new_test_table(cql, other, schema) as table:
        ind = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {ind} ON {source} (v) USING 'vector_index'")
        with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            cql.execute(f"CREATE CUSTOM INDEX {ind} ON {table} (v) USING 'vector_index'")
        row = wait_until_ended(cql, target)
        assert row.status == 'DONE'
        assert row.warnings == f'the name {ind} was taken in the keyspace {other} during the restore, so this index of the new table is {ind}_1'
        ks, cf = target.split('.')
        assert [r.index_name for r in cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name = '{ks}' AND table_name = '{cf}'")] == [f'{ind}_1']


# Check restoring a materialized view whose WHERE calls a user-defined function.
# Functions are not in the backup. If this function was dropped, which is allowed
# although the view uses it, the restore is refused: otherwise it would try
# forever to build the view.
def test_restore_view_with_function(cql, keyspace, s3_location):
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int', PITR) as source, new_tablets_keyspace(cql) as other, new_name(cql, other) as target:
        # When the view exists, writing to the table fails. See #13746.
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (1, 3)')
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (2, 4)')
        mv = unique_name()
        try:
            with new_function(cql, keyspace, "() CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return 2'") as function:
                cql.execute(f'CREATE MATERIALIZED VIEW {keyspace}.{mv} AS SELECT * FROM {source} WHERE p = {keyspace}.{function}() AND v IS NOT NULL PRIMARY KEY (v, p)')
                time = f' USING TIMESTAMP {now_micros()}'
                restore_and_wait(cql, target, source, time)
                assert contents(cql, target) == [(1, 3), (2, 4)]
                assert contents(cql, f'{other}.{mv}') == [(4, 2)]
                cql.execute(f'DROP MATERIALIZED VIEW {other}.{mv}')
                cql.execute(f'DROP TABLE {target}')
            with pytest.raises(InvalidRequest, match=f"Unknown function.*WITH views = {{'{mv}': null}}"):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}{time}')
            assert restore_and_wait(cql, target, source, f"{time} WITH views = {{'{mv}': null}}").warnings is None
            assert contents(cql, target) == [(1, 3), (2, 4)]
        finally:
            cql.execute(f'DROP MATERIALIZED VIEW IF EXISTS {other}.{mv}')
            cql.execute(f'DROP MATERIALIZED VIEW {keyspace}.{mv}')


# Check that a restore can be aborted while it builds the indexes and views,
# with DROP TABLE, which usually refuses to drop a table that has materialized
# views, and with the task manager. Until then, they can't be read or dropped.
@pytest.mark.parametrize('abort', ['drop', 'task'])
def test_abort_restore_while_building_views(cql, keyspace, s3_location, abort):
    with new_tablets_keyspace(cql) as other, new_name(cql, other) as target, \
            new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int', PITR) as source, \
            new_materialized_view(cql, source, '*', 'v, p', 'v IS NOT NULL AND p IS NOT NULL') as source_mv:
        def error_of(statement):
            with pytest.raises(InvalidRequest) as e:
                cql.execute(statement)
            return str(e.value)
        mv = f"{other}.{source_mv.split('.')[1]}"
        index = f'{target}_v_idx'
        cql.execute(f'CREATE INDEX ON {source} (v)')
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (1, 2)')
        with rest_api.scylla_inject_error(cql, 'view_building_worker_pause_build_range_task'):
            cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
            deadline = time.monotonic() + 60
            while 'being restored' not in error_of(f'SELECT * FROM {mv}'):
                assert time.monotonic() < deadline
                time.sleep(0.01)
            for statement in [f'SELECT * FROM {index}_index', f'DROP MATERIALIZED VIEW {mv}', f'DROP INDEX {index}',
                              f"ALTER MATERIALIZED VIEW {mv} WITH comment = 'hello'"]:
                assert 'being restored' in error_of(statement)
            if abort == 'drop':
                cql.execute(f'DROP TABLE {target}')
            else:
                rest_api.post_request(cql, f'task_manager/abort_task/{restore_row(cql, target).table_id}')
            assert wait_until_ended(cql, target).status == 'ABORTED'
        for table in [target, mv, f'{index}_index']:
            assert not columns(cql, table)
        restore_and_wait(cql, target, source)
        assert contents(cql, mv) == [(2, 1)]
        cql.execute(f'DROP MATERIALIZED VIEW {mv}')


# Check a restore into a keyspace that already has a type with the name of one
# that the table used at the requested time. It can be used if it is the same
# type, or if fields were only added to it or renamed since then. Otherwise, the
# restore is refused: without this check, it would succeed, and silently lose
# all the values of this type.
def test_restore_with_existing_type(cql, keyspace, s3_location):
    with new_tablets_keyspace(cql) as other, new_name(cql, keyspace) as target:
        udt = unique_name()
        with new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int', PITR) as source:
            cql.execute(f'CREATE TYPE {keyspace}.{udt} (a int, b text)')
            try:
                cql.execute(f'ALTER TABLE {source} ADD u frozen<{udt}>')
                cql.execute(f"INSERT INTO {source} (p, u) VALUES (1, {{a: 2, b: 'x'}})")
                before = now_micros()
                def check(expected, warning=None):
                    row = restore_and_wait(cql, target, source, f' USING TIMESTAMP {before}')
                    assert cql.execute(f'SELECT JSON u FROM {target}').one().json == expected
                    assert row.warnings is None if warning is None else warning in row.warnings
                    cql.execute(f'DROP TABLE {target}')
                check('{"u": {"a": 2, "b": "x"}}')
                cql.execute(f'ALTER TYPE {keyspace}.{udt} ADD c int')
                check('{"u": {"a": 2, "b": "x", "c": null}}')
                cql.execute(f'ALTER TYPE {keyspace}.{udt} RENAME a TO z')
                check('{"u": {"z": 2, "b": "x", "c": null}}', 'fields with other names')
                # Now the source doesn't use this type any more.
                cql.execute(f'ALTER TABLE {source} DROP u')
                cql.execute(f'DROP TYPE {keyspace}.{udt}')
                for fields in ['(a text, b text)', '(a int)', '(b text, a int)']:
                    cql.execute(f'CREATE TYPE {keyspace}.{udt} {fields}')
                    with pytest.raises(InvalidRequest, match=re.escape(f"now has another type with the name {udt}, with the fields {fields}. Use RESTORE TABLE ... WITH types = {{'{udt}': '<new name>'}}")):
                        cql.execute(f'RESTORE TABLE {target} FROM TABLE {source} USING TIMESTAMP {before}')
                    cql.execute(f'DROP TYPE {keyspace}.{udt}')
                # If it doesn't exist, it is created as it was at that time.
                check('{"u": {"a": 2, "b": "x"}}')
                assert type_fields(cql, keyspace, udt) == [('a', 'int'), ('b', 'text')]
            finally:
                cql.execute(f'DROP TABLE IF EXISTS {target}')
                if 'u' in columns(cql, source):
                    cql.execute(f'ALTER TABLE {source} DROP u')
                cql.execute(f'DROP TYPE IF EXISTS {keyspace}.{udt}')


# Check that a type in the partition key must not have new fields. ALTER TYPE
# can't add them while a table uses the type in this way, but it can after the
# table is dropped. If the restore was allowed, the old rows couldn't be read by
# their key: {a: 1} now means {a: 1, b: null}, which is another key.
def test_restore_with_extended_type_in_partition_key(cql, keyspace, s3_location):
    with new_tablets_keyspace(cql) as other, new_type(cql, keyspace, '(a int)') as udt, new_name(cql, other) as target, \
            new_source_table(cql, keyspace, f'p frozen<list<frozen<{udt}>>> PRIMARY KEY, v int', PITR) as source:
        cql.execute(f'INSERT INTO {source} (p, v) VALUES ([{{a: 1}}], 2)')
        cql.execute(f'DROP TABLE {source}')
        cql.execute(f'ALTER TYPE {udt} ADD b int')
        with pytest.raises(InvalidRequest, match=f"user-defined type {udt.split('.')[1]} in its partition key.*WITH types = {{'{udt.split('.')[1]}': '<new name>'}}"):
            cql.execute(f'RESTORE TABLE {source} FROM TABLE {source}')
        # It can be restored into a keyspace without this type, or with another
        # name for the type.
        restore_and_wait(cql, target, source)
        assert cql.execute(f'SELECT v FROM {target} WHERE p = [{{a: 1}}]').one().v == 2
        old_type = unique_name()
        restore_and_wait(cql, source, source, f" WITH types = {{'{udt.split('.')[1]}': '{old_type}'}}")
        try:
            assert cql.execute(f'SELECT v FROM {source} WHERE p = [{{a: 1}}]').one().v == 2
            assert type_fields(cql, keyspace, old_type) == [('a', 'int')]
        finally:
            cql.execute(f'DROP TABLE {source}')
            cql.execute(f'DROP TYPE {keyspace}.{old_type}')


# Check that a table can't be restored to a keyspace that keeps no replicas. A
# table can be created there, but nothing can be written to it.
@pytest.mark.parametrize('with_snapshot', [False, True])
def test_restore_to_keyspace_without_replicas(cql, keyspace, s3_location, with_snapshot):
    dc = cql.execute('SELECT data_center FROM system.local').one().data_center
    with new_test_keyspace(cql, f"WITH replication = {{'class': 'NetworkTopologyStrategy', '{dc}': 0}}") as other:
        with new_test_table(cql, keyspace, 'p int PRIMARY KEY', '' if with_snapshot else PITR) as source:
            if with_snapshot:
                cql.execute(f'ALTER TABLE {source} {PITR}')
                wait_for_snapshot(cql, source)
            with pytest.raises(InvalidRequest, match=f'the keyspace {other} has no replicas'):
                cql.execute(f'RESTORE TABLE {other}.t FROM TABLE {source}')
            assert restore_row(cql, f'{other}.t') is None


# Check that names without a keyspace are in the current keyspace.
def test_restore_table_current_keyspace(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        with new_cql(cql) as session:
            session.execute(f'USE {keyspace}')
            session.execute(f"RESTORE TABLE {target.split('.')[1]} FROM TABLE {source.split('.')[1]}")
        assert f'{keyspace}.{restore_row(cql, target).source_table_name}' == source


# Check that RESTORE TABLE needs the CREATE permission on the keyspace of the
# new table and SELECT on ALL OBJECT STORAGE, that no permission on the source
# table is needed, and that the user gets all the permissions on the new table.
def test_restore_table_permissions(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        restore = f'RESTORE TABLE {target} FROM TABLE {source}'
        with new_user(cql) as user, new_session(cql, user) as session:
            grant(cql, 'CREATE', f'KEYSPACE {keyspace}', user)
            ensure_updated_permissions(cql)
            with pytest.raises(Unauthorized, match='SELECT permission on <all object storage>'):
                session.execute(restore)
        with new_user(cql) as user, new_session(cql, user) as session:
            grant(cql, 'SELECT', 'ALL OBJECT STORAGE', user)
            ensure_updated_permissions(cql)
            with pytest.raises(Unauthorized, match='CREATE permission on <keyspace'):
                session.execute(restore)
            grant(cql, 'CREATE', f'KEYSPACE {keyspace}', user)
            eventually_authorized(lambda: session.execute(restore))
            # Every user can see the state of the restores.
            assert wait_until_ended(session, target).status == 'DONE'
            eventually_authorized(lambda: session.execute(f'SELECT * FROM {target}'))
            eventually_authorized(lambda: session.execute(f'DROP TABLE {target}'))


# The tag that marks a table that is being restored can't be set by the user,
# because nothing would ever remove it.
def test_restore_mark_is_reserved(cql, keyspace):
    tags = "scylla_tags = {'system:restoring': 'x'}"
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY') as table:
        with pytest.raises(ConfigurationException, match='reserved'):
            cql.execute(f'ALTER TABLE {table} WITH {tags}')
        with pytest.raises(ConfigurationException, match='reserved'):
            cql.execute(f'CREATE TABLE {table}_2 (p int PRIMARY KEY) WITH {tags}')


# Send a request to one of the REST APIs about restores, and return its
# response, or fail with an HTTPError that has the server's error message.
def restore_api(cql, method, path, json=None, data=None, **params):
    if not nodetool.has_rest_api(cql):
        skip_env('REST API not available')
    response = requests.request(method, f'{nodetool.rest_api_url(cql)}/storage_service/tablets/{path}', params=params, json=json, data=data)
    if response.status_code != 200:
        raise requests.HTTPError(f'{response.status_code} {response.text}')
    return response.json()


def rest_restore(cql, target, source, json=None, data=None, **params):
    (ks, cf), (source_ks, source_cf) = target.split('.'), source.split('.')
    return restore_api(cql, 'POST', 'restore', json, data, **{'keyspace': ks, 'table': cf, 'source_keyspace': source_ks, 'source_table': source_cf, **params})


# Check that the REST API /storage_service/tablets/restore with point_in_time
# restores a table like RESTORE TABLE does, and returns the id of its task.
def test_rest_restore(cql, keyspace, s3_location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY, v int', PITR) as source, new_name(cql, keyspace) as target:
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (1, 1)')
        time.sleep(0.002)
        now = datetime.now(timezone.utc)
        time.sleep(0.002)
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (2, 2)')
        israel = now + timedelta(hours=2)
        for when in [f'{to_micros(now) / 1000000:.6f}', f'{now:%Y-%m-%dT%H:%M:%S.%f}999Z', f'{israel:%Y-%m-%dT%H:%M:%S.%f}+02:00']:
            task_id = rest_restore(cql, target, source, point_in_time=when)
            row = wait_until_ended(cql, target)
            assert row.status == 'DONE', row.error
            assert row.restore_writetime == to_micros(now)
            assert str(row.table_id) == task_id
            assert contents(cql, target) == [(1, 1)]
            cql.execute(f'DROP TABLE {target}')
        before = now_micros()
        rest_restore(cql, target, source, point_in_time='latest')
        row = wait_until_ended(cql, target)
        assert before <= row.restore_writetime <= now_micros()
        assert contents(cql, target) == [(1, 1), (2, 2)]


# Check the errors of this API. In all of them nothing is restored.
def test_rest_restore_errors(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        now = int(time.time())
        for params, error in [
                # A time without a time zone, a date without a time, a number
                # of milliseconds, and other things that aren't a time.
                ({'point_in_time': '2026-12-31T10:00:00'}, 'time zone'),
                ({'point_in_time': '2026-12-31'}, 'time zone'),
                ({'point_in_time': f'{now}000'}, 'number of seconds'),
                ({'point_in_time': '2026-13-31T10:00:00Z'}, 'Invalid point_in_time'),
                ({'point_in_time': '2026-12-31T25:00:00Z'}, 'Invalid point_in_time'),
                ({'point_in_time': '-1'}, 'Invalid point_in_time'),
                ({'point_in_time': 'now'}, 'Invalid point_in_time'),
                ({'point_in_time': ''}, 'Invalid point_in_time'),
                ({'point_in_time': f'{now + 86400}'}, 'future'),
                ({'point_in_time': '2026-01-01T00:00:00Z'}, 'earliest time'),
                ({'point_in_time': 'latest', 'repair': 'disabled'}, 'always repaired'),
                ({'point_in_time': 'latest', 'source_table': 'nonexistent'}, "doesn't exist"),
                ({'point_in_time': 'latest', 'source_keyspace': 'nonexistent'}, "doesn't exist"),
                ({'point_in_time': 'latest', 'keyspace': 'nonexistent'}, "doesn't exist"),
                ({'point_in_time': 'latest', 'keyspace': 'alternator_x', 'table': 'x'}, 'Alternator'),
                ({'point_in_time': 'latest', 'table': 'bad-name'}, 'bad-name'),
                ({'point_in_time': 'latest', 'table': source.split('.')[1]}, 'existing table'),
                ({'point_in_time': 'latest', 'json': [{'endpoint': 'other', 'bucket': 'other'}]}, 'continuous_backup_location'),
                ({'point_in_time': 'latest', 'json': {}}, 'array'),
                ({'point_in_time': 'latest', 'data': 'x'}, 'not valid JSON'),
                # Without point_in_time this API restores a snapshot.
                ({}, 'point_in_time')]:
            with pytest.raises(requests.HTTPError, match=f'^400 .*{error}'):
                rest_restore(cql, target, source, **params)
        assert restore_row(cql, target) is None


# Check that the parameter "snapshot" of this API chooses the snapshot that the
# restore begins with. Some files of the last snapshot are missing. So also check
# that a restore without this parameter begins with the last one, and then
# continues with an earlier one that doesn't need these files, with a warning.
def test_rest_restore_from_snapshot(cql, keyspace, s3_server):
    with new_s3_location(cql, s3_server) as prefix, new_source_table(cql, keyspace, 'p int PRIMARY KEY, v int') as source, new_name(cql, keyspace) as target:
        bucket = s3_server.get_resource().Bucket(s3_server.bucket_name)
        directory = f"{prefix}/snapshots/{source.replace('.', '/')}/"

        def snapshots():
            return sorted(o.key.split('/')[-2] for o in bucket.objects.filter(Prefix=directory) if o.key.endswith('/manifest.json'))

        def files():
            return {o.key for o in bucket.objects.filter(Prefix=f'{prefix}/sstables/')}

        # Until the snapshot can be used, and not only until it is uploaded.
        def wait_for_snapshot(count):
            ks, cf = source.split('.')
            deadline = time.monotonic() + 60
            while len(snapshots()) < count or not (row := cql.execute('SELECT last_base_writetime FROM system.continuous_backup_periods '
                    f"WHERE keyspace_name = '{ks}' AND table_name = '{cf}'").one()) or row.last_base_writetime in used:
                assert time.monotonic() < deadline
                time.sleep(0.01)
            used.add(row.last_base_writetime)
        used = {None}

        for i in range(10, 20):
            cql.execute(f'INSERT INTO {source} (p, v) VALUES ({i}, {i})')
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (1, 1)')
        # Don't wait 10 seconds until it checks if a snapshot is needed.
        with rest_api.scylla_inject_error(cql, 'pitr_base_check_interval_ms', parameters={'value': '50'}):
            cql.execute(f'ALTER TABLE {source} {PITR}')
            wait_for_snapshot(1)
            between = now_micros()
            first_files = files()
            cql.execute(f'INSERT INTO {source} (p, v) VALUES (2, 2)')
            with rest_api.scylla_inject_error(cql, 'pitr_base_interval_seconds', parameters={'value': '0'}):
                wait_for_snapshot(2)
        first, *_, last = snapshots()
        for key in files() - first_files:
            s3_server.get_resource().Object(s3_server.bucket_name, key).delete()
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (3, 3)')

        rest_restore(cql, target, source, point_in_time='latest', snapshot=first)
        row = wait_until_ended(cql, target)
        assert row.status == 'DONE', row.error
        assert row.snapshot_name == first
        assert not row.warnings
        assert sorted(contents(cql, target)) == [(1, 1), (2, 2), (3, 3), *[(i, i) for i in range(10, 20)]]
        cql.execute(f'DROP TABLE {target}')
        rest_restore(cql, target, source, point_in_time='latest')
        row = wait_until_ended(cql, target)
        assert row.status == 'DONE', row.error
        assert row.snapshot_name < last
        assert re.fullmatch(f"the snapshot continuous_backup-.* can't be used, because .* are missing or damaged, .*Restoring from the snapshot {row.snapshot_name} "
                'instead, which takes longer but restores the same data', row.warnings)
        assert sorted(contents(cql, target)) == [(1, 1), (2, 2), (3, 3), *[(i, i) for i in range(10, 20)]]
        cql.execute(f'DROP TABLE {target}')

        for params, error in [
                ({'point_in_time': 'latest', 'snapshot': 'x'}, 'x of .* is not one of the snapshots'),
                ({'point_in_time': 'latest', 'snapshot': first[:-8] + '00000000'}, "doesn't exist"),
                # The snapshot is from after the requested time.
                ({'point_in_time': f'{between / 1000000:.6f}', 'snapshot': last}, "can't be used for the requested time")]:
            with pytest.raises(requests.HTTPError, match=f'^400 .*{error}'):
                rest_restore(cql, target, source, **params)


# Check that this API accepts the location of the backup, as it does for
# snapshots, if it is continuous_backup_location.
def test_rest_restore_with_location(cql, keyspace, s3_location, s3_server):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        backup = {'datacenter': 'any', 'endpoint': s3_server.address, 'bucket': s3_server.bucket_name, 'prefix': s3_location.split('/')[0]}
        rest_restore(cql, target, source, json=[backup], point_in_time='latest')
        assert wait_until_ended(cql, target).status == 'DONE'


# Check that a write with a much older timestamp, like a hint, is restored. It is
# in another directory of the backup than the others. Of the others, a restore
# doesn't look at those that began to be written long after the requested time:
# here one of these is damaged, and there is no warning.
def test_restore_late_writes(cql, keyspace, s3_server, s3_location):
    with new_source_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        bucket = s3_server.get_resource().Bucket(s3_server.bucket_name)

        def objects():
            rest_api.post_request(cql, 'storage_service/continuous_backup/sync')
            keys = [o.key.removeprefix(f'{s3_location}/commitlog/') for o in bucket.objects.filter(Prefix=f'{s3_location}/commitlog/')]
            return [k for k in keys if '/late/' not in k], [k for k in keys if '/late/' in k]

        cql.execute(f'INSERT INTO {source} (p) VALUES (1)')
        [name], [] = objects()
        cql.execute(f'INSERT INTO {source} (p) VALUES (2) USING TIMESTAMP {now_micros() - 3600 * 10**6}')
        [_], [_] = objects()
        host_id = name.split('/')[0]
        s3_server.put_object(f'{s3_location}/commitlog/{host_id}/{now_micros() // 1000 + 3600 * 1000:020}_{now_micros()}_5', b'wrong')
        restore_and_wait(cql, target, source)
        assert contents(cql, target) == [(1,), (2,)]


# Check that /storage_service/tablets/restorable_range lists the tables that
# have continuous backup, with the times that they can be restored to, and that
# a restore accepts the two ends of the range but not a bit before it.
def test_rest_restorable_range(cql, location):
    with new_tablets_keyspace(cql) as ks:
        before = now_micros()
        with new_test_table(cql, ks, 'p int PRIMARY KEY, v int', PITR) as source, new_test_table(cql, ks, 'p int PRIMARY KEY') as other, new_name(cql, ks) as target:
            created = now_micros()
            cf, other_cf = source.split('.')[1], other.split('.')[1]
            assert [r['table'] for r in restore_api(cql, 'GET', 'restorable_range') if r['keyspace'] == ks] == [cf]
            [r] = restore_api(cql, 'GET', 'restorable_range', keyspace=ks)
            assert (r['keyspace'], r['table']) == (ks, cf)
            earliest, latest = (to_micros(datetime.fromisoformat(r[k])) for k in ['earliest', 'latest'])
            assert before <= earliest <= created <= latest <= now_micros()
            for when in [r['earliest'], r['latest']]:
                rest_restore(cql, target, source, point_in_time=when)
                assert restore_row(cql, target).restore_writetime == to_micros(datetime.fromisoformat(when))
                cql.execute(f'DROP TABLE {target}')
            with pytest.raises(InvalidRequest, match='earliest time'):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source} USING TIMESTAMP {earliest - 1}')
            assert restore_api(cql, 'GET', 'restorable_range', keyspace=ks, table=other_cf) == []
            # TRUNCATE doesn't change the earliest time, and doesn't divide the
            # range in two.
            cql.execute(f'TRUNCATE {source}')
            truncated = now_micros()
            [r] = restore_api(cql, 'GET', 'restorable_range', keyspace=ks, table=cf)
            assert to_micros(datetime.fromisoformat(r['earliest'])) == earliest
            assert r['ranges'] == [{'earliest': r['earliest'], 'latest': r['latest']}]
            assert truncated <= to_micros(datetime.fromisoformat(r['latest'])) <= now_micros()
            # A table that can't be restored is listed without the times.
            cql.execute(f'ALTER TABLE {other} WITH continuous_backup_enabled = true')
            assert restore_api(cql, 'GET', 'restorable_range', keyspace=ks, table=other_cf) == [
                {'keyspace': ks, 'table': other_cf, 'table_id': str(backup_periods(cql, other)[-1].table_id)}]
        for params in [{'keyspace': 'nonexistent'}, {'keyspace': ks, 'table': 'nonexistent'}, {'table': 'x'}]:
            with pytest.raises(requests.HTTPError, match='^400 '):
                restore_api(cql, 'GET', 'restorable_range', **params)


# Check that the encryption of a table can be changed while it has continuous
# backup, in every way, and that what was written before each change can still be
# restored. The new table is encrypted as the source was at the requested time.
def test_restore_changed_encryption(cql, s3_location, tmp_path):
    def encryption(name, strength=128):
        return (f"{{'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{tmp_path}/{name}', "
                f"'cipher_algorithm': 'AES/CBC/PKCS5Padding', 'secret_key_strength': '{strength}'}}")
    none = "{'key_provider': 'none'}"
    changes = [encryption('key1'), encryption('key1', 256), encryption('key2'), none, encryption('key1')]
    with new_tablets_keyspace(cql) as ks, new_source_table(cql, ks, 'p int PRIMARY KEY, v int', PITR) as source:
        rows = []
        # The options that the restored table should have, its rows, and the time.
        expected = []
        for i, options in enumerate([None] + changes):
            if options:
                cql.execute(f'ALTER TABLE {source} WITH scylla_encryption_options = {options}')
            rows.append((i, i * 10))
            cql.execute(f'INSERT INTO {source} (p, v) VALUES ({i}, {i * 10})')
            timestamp = cql.execute(f'SELECT writetime(v) AS t FROM {source} WHERE p = {i}').one().t
            expected.append((options, list(rows), timestamp))
            rest_api.post_request(cql, 'storage_service/continuous_backup/sync')
        for options, rows, timestamp in expected[::2] + expected[-1:]:
            with new_name(cql, ks) as target:
                row = restore_and_wait(cql, target, source, f' USING TIMESTAMP {timestamp}')
                # Now the source is encrypted.
                if options is None or options == none:
                    assert 'had no scylla_encryption_options at the requested time' in row.warnings
                else:
                    assert not row.warnings
                assert contents(cql, target) == rows
                statement = cql.execute(f'DESCRIBE TABLE {target}').one().create_statement
                if options is None or options == none:
                    assert 'scylla_encryption_options' not in statement
                else:
                    for option in options.strip('{}').split(', '):
                        assert option in statement


# Check that after a table is encrypted, its new writes are never uploaded in
# plain text, even if they were written immediately after the ALTER TABLE.
def test_archive_is_encrypted_after_alter(cql, s3_server, s3_location, tmp_path):
    encryption = f"{{'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{tmp_path}/key'}}"
    with new_tablets_keyspace(cql) as ks, new_source_table(cql, ks, 'p int PRIMARY KEY, v blob', PITR) as source:
        # Random values, so that compression doesn't change them.
        before, after = random.randbytes(1000), random.randbytes(1000)
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (1, 0x{before.hex()})')
        rest_api.post_request(cql, 'storage_service/continuous_backup/sync')
        cql.execute(f'ALTER TABLE {source} WITH scylla_encryption_options = {encryption}')
        cql.execute(f'INSERT INTO {source} (p, v) VALUES (2, 0x{after.hex()})')
        rest_api.post_request(cql, 'storage_service/continuous_backup/sync')
        bucket = s3_server.get_resource().Bucket(s3_server.bucket_name)
        archive = b''.join(o.get()['Body'].read() for o in bucket.objects.filter(Prefix=f'{s3_location}/commitlog/'))
        assert before[:100] in archive
        assert after[:100] not in archive
