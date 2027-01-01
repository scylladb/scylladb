# Copyright 2027-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for the history of the tables that have continuous backup
# (point-in-time recovery, PITR): their schemas, and when each of them was
# backed up. Scylla keeps it in system tables.
# See docs/dev/point-in-time-recovery.md.
#
# This is a Scylla extension, so all tests are scylla_only.
#############################################################################

import pytest

from .test_pitr_option import location, new_tablets_keyspace
from .test_pitr_restore import PITR, backup_periods, new_source_table
from .util import new_type, unique_name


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
