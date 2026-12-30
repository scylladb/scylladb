# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for the RESTORE TABLE statement, which restores a table that has
# continuous backup (point-in-time recovery, PITR) into a new table.
# See docs/dev/point-in-time-recovery.md.
#
# Restoring the data isn't implemented yet, so a restore always fails. Tests
# that need it to succeed use the error injection pitr_restore_replay_nothing,
# with which it succeeds without restoring any data. To see a table while it is
# being restored, they use pitr_restore_pause.
#
# The statement is a Scylla extension, so all tests are scylla_only.
#############################################################################

import re
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import pytest
from cassandra import AlreadyExists, Unauthorized
from cassandra.protocol import ConfigurationException, InvalidRequest, SyntaxException

from . import rest_api
from .test_permissions import ensure_updated_permissions, eventually_authorized, grant
from .test_pitr_option import location, new_tablets_keyspace, table_configs
from .util import new_cql, new_session, new_test_keyspace, new_test_table, new_type, new_user, unique_name


@pytest.fixture(scope='module', autouse=True)
def all_tests_are_scylla_only(scylla_only):
    pass


PITR = 'WITH continuous_backup_enabled = true'


@pytest.fixture(scope='module')
def keyspace(cql):
    with new_tablets_keyspace(cql) as ks:
        yield ks


# The name of a new table, which is dropped at the end if it exists.
@contextmanager
def new_name(cql, ks):
    name = f'{ks}.{unique_name()}'
    try:
        yield name
    finally:
        cql.execute(f'DROP TABLE IF EXISTS {name}')


def restore_row(cql, table):
    ks, cf = table.split('.')
    return cql.execute(f"SELECT * FROM system.table_restores WHERE keyspace_name = '{ks}' AND table_name = '{cf}'").one()


def table_exists(cql, table):
    ks, cf = table.split('.')
    return bool(list(cql.execute(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{cf}'")))


def wait_until_ended(cql, table):
    deadline = time.monotonic() + 60
    while (row := restore_row(cql, table)).status == 'RESTORING':
        assert time.monotonic() < deadline
        time.sleep(0.01)
    return row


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


# The time as a write timestamp, in microseconds since the epoch.
def to_micros(time):
    return (time - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)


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
            assert wait_until_ended(cql, target).restore_writetime == expected
        for number in [micros, micros // 1000, -1]:
            for value in [f'{number}', f"'{number}'"]:
                with pytest.raises(InvalidRequest, match='restore_timestamp.*number.*USING TIMESTAMP.*microseconds'):
                    cql.execute(restore + f' WITH restore_timestamp = {value}')
        with pytest.raises(InvalidRequest, match='Invalid restore_timestamp'):
            cql.execute(restore + " WITH restore_timestamp = '2026-01-02T03:04:05.678000Z'")
        with pytest.raises(InvalidRequest, match='future'):
            cql.execute(restore + f' USING TIMESTAMP {to_micros(datetime.now(timezone.utc) + timedelta(days=1))}')
        with pytest.raises(InvalidRequest, match='Invalid USING TIMESTAMP'):
            cql.execute(restore + ' USING TIMESTAMP 99999999999999999999')
        with pytest.raises(InvalidRequest, match='both'):
            cql.execute(restore + f" USING TIMESTAMP {micros} WITH restore_timestamp = '2026-01-02'")
        for bad in [" USING TIMESTAMP '2026-01-02'", ' USING TIMESTAMP', f' USING TTL {micros}', ' USING TIMESTAMP ?']:
            with pytest.raises(SyntaxException):
                cql.execute(restore + bad)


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


# Check that after a restore failed, nothing is left of the table,
# system.table_restores says why, and the same statement can be tried again.
# Check also which time is chosen if the statement doesn't have it.
def test_failed_restore(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        restore = f'RESTORE TABLE {target} FROM TABLE {source}'
        micros = to_micros(datetime.now(timezone.utc))
        cql.execute(restore + f' USING TIMESTAMP {micros}')
        row = wait_until_ended(cql, target)
        assert row.status == 'FAILED'
        assert 'not implemented' in row.error
        assert row.restore_writetime == micros
        assert row.end_time >= row.start_time
        assert f'{row.source_keyspace_name}.{row.source_table_name}' == source
        assert not table_exists(cql, target)
        # The second time, without a time to restore to.
        before = to_micros(datetime.now(timezone.utc))
        cql.execute(restore)
        after = to_micros(datetime.now(timezone.utc))
        row2 = wait_until_ended(cql, target)
        assert row2.status == 'FAILED'
        assert before <= row2.restore_writetime <= after
        assert row2.table_id != row.table_id
        assert not table_exists(cql, target)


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
def test_drop_and_restore_again(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        with rest_api.scylla_inject_error(cql, 'pitr_restore_replay_nothing'):
            with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
                first = restore_row(cql, target)
                cql.execute(f'DROP TABLE {target}')
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
                second = restore_row(cql, target)
                assert first.table_id != second.table_id
            row = wait_until_ended(cql, target)
            assert (row.table_id, row.status) == (second.table_id, 'DONE')
            assert list(cql.execute(f'SELECT * FROM {target}')) == []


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
# alter or drop the source, and the restore continues and succeeds. Check that
# the new table gets the tombstone_gc that the source had when it started.
def test_drop_source_during_restore(cql, keyspace, location):
    with new_name(cql, keyspace) as source, new_name(cql, keyspace) as target:
        cql.execute(f"CREATE TABLE {source} (p int PRIMARY KEY) {PITR} AND tombstone_gc = {{'mode': 'immediate'}}")
        with rest_api.scylla_inject_error(cql, 'pitr_restore_replay_nothing'):
            with rest_api.scylla_inject_error(cql, 'pitr_restore_pause'):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
                cql.execute(f"ALTER TABLE {source} WITH tombstone_gc = {{'mode': 'timeout'}}")
                cql.execute(f'DROP TABLE {source}')
                assert restore_row(cql, target).status == 'RESTORING'
            assert wait_until_ended(cql, target).status == 'DONE'
            assert list(cql.execute(f'SELECT * FROM {target}')) == []
            description = cql.execute(f'DESC TABLE {target}').one().create_statement
            assert re.search("tombstone_gc = {'mode': *'immediate'", description)


# Check that RESTORE TABLE into a table that is being restored, or that was
# restored, is an error and changes nothing. So it is safe to send the statement
# again if it isn't known whether it succeeded.
def test_restore_twice(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        restore = f'RESTORE TABLE {target} FROM TABLE {source}'
        with rest_api.scylla_inject_error(cql, 'pitr_restore_replay_nothing'):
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


# Check that after the restore the table is an ordinary table, and which of the
# properties of the source it has.
def test_restored_table_schema(cql, keyspace, location):
    schema = 'p int, c text, s int static, v frozen<map<int, text>>, d int, e bigint TTL, PRIMARY KEY (p, c)'
    extra = PITR + (" AND CLUSTERING ORDER BY (c DESC) AND comment = 'hello' AND gc_grace_seconds = 1234 "
                    "AND tombstone_gc = {'mode': 'immediate'} AND compression = {'sstable_compression': 'ZstdCompressor'} "
                    "AND cdc = {'enabled': true}")
    with new_test_table(cql, keyspace, schema, extra) as source, new_name(cql, keyspace) as target:
        cql.execute(f'ALTER TABLE {source} DROP d')
        cql.execute(f'CREATE INDEX ON {source} (s)')
        with rest_api.scylla_inject_error(cql, 'pitr_restore_replay_nothing'):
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


# Check that a table can be restored to another keyspace, but not if it uses a
# user-defined type, which the other keyspace may not have.
def test_restore_to_another_keyspace(cql, keyspace, location):
    with new_tablets_keyspace(cql) as other, new_name(cql, other) as target:
        with new_type(cql, keyspace, '(a int)') as udt:
            with new_test_table(cql, keyspace, f'p int PRIMARY KEY, v map<int, frozen<list<frozen<{udt}>>>>', PITR) as source:
                with pytest.raises(InvalidRequest, match=udt.split('.')[1]):
                    cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
        with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source:
            with rest_api.scylla_inject_error(cql, 'pitr_restore_replay_nothing'):
                cql.execute(f'RESTORE TABLE {target} FROM TABLE {source}')
                assert wait_until_ended(cql, target).status == 'DONE'
            assert list(cql.execute(f'SELECT * FROM {target}')) == []


# Check that names without a keyspace are in the current keyspace.
def test_restore_table_current_keyspace(cql, keyspace, location):
    with new_test_table(cql, keyspace, 'p int PRIMARY KEY', PITR) as source, new_name(cql, keyspace) as target:
        with new_cql(cql) as session:
            session.execute(f'USE {keyspace}')
            session.execute(f"RESTORE TABLE {target.split('.')[1]} FROM TABLE {source.split('.')[1]}")
        assert f'{keyspace}.{restore_row(cql, target).source_table_name}' == source
        wait_until_ended(cql, target)


# Check that RESTORE TABLE needs the CREATE permission on the keyspace of the
# new table and SELECT on ALL OBJECT STORAGE, that no permission on the source
# table is needed, and that the user gets all the permissions on the new table.
def test_restore_table_permissions(cql, keyspace, location):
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
            with rest_api.scylla_inject_error(cql, 'pitr_restore_replay_nothing'):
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
