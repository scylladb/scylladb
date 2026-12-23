# Copyright 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for alter table statement

import re
import pytest

from cassandra.protocol import ConfigurationException, InvalidRequest
from .util import is_scylla, new_test_table, new_type, unique_name
from . import nodetool
from .nodetool import flush, compact

# Test checks only case of preparing `ALTER TABLE ... DROP ... USING TIMESTAMP ?` statement.
# It is `scylla_only` because Cassandra doesn't allow to prepare the statement with ? as the timestamp.
# More tests about `ALTER TABLE ... DROP ...` are in cassandra_tests/validation/operation/alter_test.py
def testDropColumnWithTimestampPrepared(scylla_only, cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "id int, c1 int, v1 int, todrop int, PRIMARY KEY (id, c1)") as table:
        prepared = cql.prepare(f"ALTER TABLE {table} DROP todrop USING TIMESTAMP ?")
        for i in range(5):
            cql.execute(f"INSERT INTO {table} (id, c1, v1, todrop) VALUES (1, {i}, {i}, {i}) USING TIMESTAMP {10000 * i}")

        # It's safer to flush the table now
        # Flushing is not necessary, if we are sure the table will be always in memory.
        # But if the table is flushed just after dropping the column, all data from the column would be lost.
        # (the data isn't part of schema at that point, so it's not saved to sstable during flush)
        flush(cql, table)
        cql.execute(prepared, [20000])
        cql.execute(f"ALTER TABLE {table} ADD todrop int")
        cql.execute(f"INSERT INTO {table} (id, c1, v1, todrop) VALUES (1, 100, 100, 100) USING TIMESTAMP 30000")
        
        result = set(cql.execute(f"SELECT id, c1, v1, todrop FROM {table}"))
        assert result == set([
                (1, 0, 0, None),
                (1, 1, 1, None),
                (1, 2, 2, None),
                (1, 3, 3, 3),
                (1, 4, 4, 4),
                (1, 100, 100, 100)
        ])

# We allow to prepare alter table statement when the schema doesn't exist yet
def testDropColumnWithTimestampPreparedNonExistingSchema(scylla_only, cql, test_keyspace):
    table = test_keyspace + "." + unique_name()
    
    prepared = cql.prepare(f"ALTER TABLE {table} DROP todrop USING TIMESTAMP ?")
    cql.execute(f"CREATE TABLE {table} (id int, c1 int, v1 int, todrop int, PRIMARY KEY (id, c1))")

    try:
        for i in range(5):
            cql.execute(f"INSERT INTO {table} (id, c1, v1, todrop) VALUES (1, {i}, {i}, {i}) USING TIMESTAMP {10000 * i}")

        # It's safer to flush the table now
        # Flushing is not necessary, if we are sure the table will be always in memory.
        # But if the table is flushed just after dropping the column, all data from the column would be lost.
        # (the data isn't part of schema at that point, so it's not saved to sstable during flush)
        flush(cql, table)
        cql.execute(prepared, [20000])
        cql.execute(f"ALTER TABLE {table} ADD todrop int")
        cql.execute(f"INSERT INTO {table} (id, c1, v1, todrop) VALUES (1, 100, 100, 100) USING TIMESTAMP 30000")
        
        result = set(cql.execute(f"SELECT id, c1, v1, todrop FROM {table}"))
        assert result == set([
                (1, 0, 0, None),
                (1, 1, 1, None),
                (1, 2, 2, None),
                (1, 3, 3, 3),
                (1, 4, 4, 4),
                (1, 100, 100, 100)
        ])
    finally:
        cql.execute(f"DROP TABLE {table}")

# A regular column dropped and added back as static keeps its name. A read of an
# sstable written before the drop must skip the old cells, not apply them to the
# regular column that now has the old id. The row cache upgrades its copy of the
# data correctly and hides the bug until a restart, so the read bypasses it.
def test_drop_and_readd_regular_column_as_static(scylla_only, cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int, ck int, r1 int, r2 int, PRIMARY KEY (pk, ck)") as table:
        cql.execute(f"INSERT INTO {table} (pk, ck, r1, r2) VALUES (1, 5, 7, 2)")
        flush(cql, table)
        cql.execute(f"ALTER TABLE {table} DROP r1")
        cql.execute(f"ALTER TABLE {table} ADD r1 int static")
        assert list(cql.execute(f"SELECT pk, ck, r1, r2 FROM {table} BYPASS CACHE")) == [(1, 5, None, 2)]

def test_valid_percentile_speculative_retry_values(cql, test_keyspace):
    """
    In test_valid_percentile_speculative_retry_values, we verify that valid values for the
    PERCENTILE option in the `speculative_retry` setting are accepted without errors. According to the
    documentation (https://enterprise.docs.scylladb.com/stable/cql/ddl.html#speculative-retry-options),
    the valid range for PERCENTILE is between 0.0 and 100.0.

    This test checks values strictly between 0 and 100, which both Scylla and Cassandra
    accept. The boundary values 0 and 100, and variations with a "+" sign, are checked
    in the Scylla-only test test_valid_percentile_speculative_retry_values_boundaries.

    See issue #26369.
    """

    with new_test_table(cql, test_keyspace, "id UUID PRIMARY KEY, value TEXT") as table:
        for percentile in ["0.1", "0.01", "0.001", "99", "99.9", "99.999"]:
            cql.execute(f"ALTER TABLE {table} WITH speculative_retry = '{percentile}PERCENTILE'")

# Scylla also accepts the boundary values 0 and 100 (docs/cql/ddl.rst says
# "X must be between 0 and 100, including those values"), and an explicit
# sign. Cassandra only accepts values strictly between 0 and 100, and doesn't
# allow a sign, so this test is Scylla-only.
def test_valid_percentile_speculative_retry_values_boundaries(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "id UUID PRIMARY KEY, value TEXT") as table:
        for percentile in ["-0", "0", "+0", "100", "+100"]:
            cql.execute(f"ALTER TABLE {table} WITH speculative_retry = '{percentile}PERCENTILE'")

def test_invalid_percentile_speculative_retry_values(cql, test_keyspace):
    """
    In test_invalid_percentile_speculative_retry_values, we verify that invalid values for the
    PERCENTILE option in the `speculative_retry` setting are properly rejected. According to the
    documentation (https://enterprise.docs.scylladb.com/stable/cql/ddl.html#speculative-retry-options),
    the valid range for PERCENTILE is between 0.0 and 100.0.

    This test ensures that the system correctly rejects invalid inputs such as negative values
    or values exceeding the maximum. Additionally, it verifies the correct handling of valid
    but less common formats, such as values with a "+" sign.

    See issue #21825.
    """

    with new_test_table(cql, test_keyspace, "id UUID PRIMARY KEY, value TEXT") as table:
        for percentile in ["-1.1", "-1", "-0.1", "-0.01", "-0.001", "100.1", "100.01", "100.001", "101", "+101", "+101.1", "dog"]:
            percentile = percentile.upper()

            # For negative values and zero, Cassandra returns a shortened error message compared to ScyllaDB.
            # Therefore, a regular expression is used to match both formats of the error message.
            message = (
                f"(?:"
                f"Invalid value {re.escape(percentile)}PERCENTILE "
                r"for (?:PERCENTILE option|option) 'speculative_retry'"
                r"(?:\: must be between \(0\.0 and 100\.0\))?"
                f"|"
                f"cannot convert {re.escape(percentile)}PERCENTILE to speculative_retry"
                f")"
            )
            with pytest.raises(ConfigurationException, match=message):
                cql.execute(f"ALTER TABLE {table} WITH speculative_retry = '{percentile}PERCENTILE'")

def test_invalid_speculative_retry_values(cql, test_keyspace):
    """
    Verify that speculative_retry values that match none of the supported
    formats (ALWAYS, NONE, XPERCENTILE, Yms) are rejected with a proper
    configuration error, including values shorter than the "ms" and
    "PERCENTILE" suffixes and non-finite or negative numbers.
    """

    with new_test_table(cql, test_keyspace, "id UUID PRIMARY KEY, value TEXT") as table:
        for value in ["", "x", "ms", "percentile", "dog",
                      "nanPERCENTILE", "infPERCENTILE", "-infPERCENTILE",
                      "nanms", "infms", "-1ms"]:
            with pytest.raises(ConfigurationException):
                cql.execute(f"ALTER TABLE {table} WITH speculative_retry = '{value}'")

def test_valid_speculative_retry_values(cql, test_keyspace):
    """
    Verify that all supported speculative_retry formats are accepted,
    case-insensitively. On Scylla, also verify the canonical form the value
    is normalized to in the schema tables; Cassandra normalizes to different
    spellings (e.g. 99p), so that part of the check is Scylla-only.
    """

    with new_test_table(cql, test_keyspace, "id UUID PRIMARY KEY, value TEXT") as table:
        ks, cf = table.split('.')
        for value, canonical in [('NONE', 'NONE'), ('none', 'NONE'), ('ALWAYS', 'ALWAYS'),
                                 ('200ms', '200.00ms'), ('0ms', '0.00ms'),
                                 ('99PERCENTILE', '99.0PERCENTILE'), ('99.0percentile', '99.0PERCENTILE')]:
            cql.execute(f"ALTER TABLE {table} WITH speculative_retry = '{value}'")
            if is_scylla(cql):
                r = list(cql.execute(f"SELECT speculative_retry FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{cf}'"))
                assert len(r) == 1
                assert r[0].speculative_retry == canonical

def test_prepared_alter_table_options_validated_on_every_execute(cql, test_keyspace):
    """
    A prepared ALTER TABLE with invalid options must be rejected on
    every execution. Validation caches the compaction class in the
    prepared statement after the first run, and that cache must not
    skip the remaining checks on the second run. The same for views is
    in test_materialized_view.py.
    """
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY") as table:
        alter = cql.prepare(f"ALTER TABLE {table} WITH compaction = {{'class': 'LeveledCompactionStrategy'}}"
                            " AND min_index_interval = 0")
        for _ in range(2):
            with pytest.raises(ConfigurationException, match="min_index_interval"):
                cql.execute(alter)

# The following tests check what happens when a dropped column is re-added
# with a different kind - static instead of regular, or vice versa (issue
# #9930) - while an sstable still holds cells written to the old column
# before it was dropped. Those cells belong to the old column, so they
# should be ignored, and must not corrupt other columns or break reads.
# The tests read with BYPASS CACHE, because the row cache converts its data
# to the new schema correctly, so only reading the sstable shows the
# problem. This is also why they are scylla_only.

# Re-adding a dropped static column as a regular column must not attribute
# the old static column's value to another static column. Reproduces #9930,
# where s2 was read as 700 instead of 70. The test then writes the new
# regular column s to a second sstable, checks that it is read correctly,
# and runs a major compaction, which merges the two sstables into a new one
# written with the new schema, and checks that this doesn't write the wrong
# value - with #9930, the new sstable stored s2=700, making the corruption
# permanent.
def test_readd_static_column_as_regular(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c int, s int static, s2 int static, v int, PRIMARY KEY (p, c)') as table:
        cql.execute(f'INSERT INTO {table} (p, c, s, s2, v) VALUES (1, 1, 700, 70, 8)')
        flush(cql, table)
        cql.execute(f'ALTER TABLE {table} DROP s')
        cql.execute(f'ALTER TABLE {table} ADD s int')
        assert list(cql.execute(f'SELECT p, c, s, s2, v FROM {table} WHERE p = 1 BYPASS CACHE')) == [(1, 1, None, 70, 8)]
        cql.execute(f'INSERT INTO {table} (p, c, s) VALUES (1, 2, 5)')
        flush(cql, table)
        expected = [(1, 1, None, 70, 8), (1, 2, 5, 70, None)]
        assert list(cql.execute(f'SELECT p, c, s, s2, v FROM {table} WHERE p = 1 BYPASS CACHE')) == expected
        compact(cql, table)
        assert list(cql.execute(f'SELECT p, c, s, s2, v FROM {table} WHERE p = 1 BYPASS CACHE')) == expected

# Re-adding a dropped regular column as a static column must not break
# reading the old sstable. Reproduces #9930, where every read of the
# partition failed with an internal error ("column id 5 >= 5"). The test
# then writes the new static column v to a second sstable, checks that it
# is read correctly, and also after a major compaction.
def test_readd_regular_column_as_static(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c int, s int static, v int, v2 int, PRIMARY KEY (p, c)') as table:
        cql.execute(f'INSERT INTO {table} (p, c, s, v, v2) VALUES (1, 1, 7, 800, 80)')
        flush(cql, table)
        cql.execute(f'ALTER TABLE {table} DROP v')
        cql.execute(f'ALTER TABLE {table} ADD v int static')
        assert list(cql.execute(f'SELECT p, c, s, v, v2 FROM {table} BYPASS CACHE')) == [(1, 1, 7, None, 80)]
        cql.execute(f'INSERT INTO {table} (p, v) VALUES (1, 6)')
        flush(cql, table)
        expected = [(1, 1, 7, 6, 80)]
        assert list(cql.execute(f'SELECT p, c, s, v, v2 FROM {table} BYPASS CACHE')) == expected
        compact(cql, table)
        assert list(cql.execute(f'SELECT p, c, s, v, v2 FROM {table} BYPASS CACHE')) == expected

# Renaming a primary key column to the name of a dropped regular column must
# not attribute the dropped column's old values to another column - the
# same problem as in the tests above, with a renamed key column instead of a
# re-added column. The sstable written before the DROP has a regular column
# v, which the reader matched by name to the key column v, and the old value
# of v was read as the value of v2: 800 instead of 80. Reproduces #9930.
@pytest.mark.parametrize('key', ['p', 'c'])
def test_rename_key_column_to_dropped_column(cql, test_keyspace, key, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c int, v int, v2 int, PRIMARY KEY (p, c)') as table:
        cql.execute(f'INSERT INTO {table} (p, c, v, v2) VALUES (1, 1, 800, 80)')
        flush(cql, table)
        cql.execute(f'ALTER TABLE {table} DROP v')
        cql.execute(f'ALTER TABLE {table} RENAME {key} TO v')
        assert list(cql.execute(f'SELECT v2 FROM {table} BYPASS CACHE')) == [(80,)]
        columns = 'v, c, v2' if key == 'p' else 'p, v, v2'
        cql.execute(f'INSERT INTO {table} ({columns}) VALUES (2, 1, 9)')
        flush(cql, table)
        compact(cql, table)
        assert sorted(cql.execute(f'SELECT v2 FROM {table} BYPASS CACHE')) == [(9,), (80,)]

# An sstable written before a non-frozen collection was dropped must stay readable after
# the column is re-added with another type. The row cache hides a failure, so bypass it.
# Reproduces SCYLLADB-7741.
@pytest.mark.parametrize('static', ['', 'static'])
@pytest.mark.parametrize('old_type, old_value, readd_type, new_value', [
    ('list<int>', [1, 2], 'text', 'x'),
    ('set<text>', {'a'}, 'int', 7),
    ('map<int, int>', {1: 2}, 'blob', b'x'),
    ('list<int>', [1, 2], 'frozen<list<int>>', [3]),
    ('list<int>', [1, 2], 'list<int>', [3]),
    ('udt', (1,), 'text', 'x'),
    ('int', 1, 'text', 'x'), # not a collection, for comparison
])
def test_readd_collection_with_other_type(cql, test_keyspace, scylla_only, static, old_type, old_value, readd_type, new_value):
    with new_type(cql, test_keyspace, '(a int)') as udt:
        with new_test_table(cql, test_keyspace, f'p int, c int, m {udt if old_type == "udt" else old_type} {static}, v int, PRIMARY KEY (p, c)') as table:
            cql.execute(cql.prepare(f'INSERT INTO {table} (p, c, m, v) VALUES (1, 1, ?, 5)'), [old_value])
            flush(cql, table)
            cql.execute(f'ALTER TABLE {table} DROP m')
            cql.execute(f'ALTER TABLE {table} ADD m {readd_type} {static}')
            select = f'SELECT p, m, v FROM {table} WHERE p IN (1, 2) BYPASS CACHE'
            assert list(cql.execute(select)) == [(1, None, 5)]
            cql.execute(cql.prepare(f'INSERT INTO {table} (p, c, m, v) VALUES (2, 1, ?, 6)'), [new_value])
            compact(cql, table)
            assert sorted(cql.execute(select)) == [(1, None, 5), (2, new_value, 6)]

# A collection tombstone newer than the drop must still delete older cells after
# the column is re-added with the same type.
def test_readd_collection_tombstone_newer_than_drop(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, m map<int, int>, v int') as table:
        cql.execute(f'INSERT INTO {table} (p, v) VALUES (1, 5)')
        # A tombstone older than the drop must not take the newer cells with it
        cql.execute(f'DELETE m FROM {table} USING TIMESTAMP 4 WHERE p = 1')
        cql.execute(f'UPDATE {table} USING TIMESTAMP 5 SET m = m + {{1: 1}} WHERE p = 1')
        cql.execute(f'UPDATE {table} USING TIMESTAMP 15 SET m = m + {{2: 2}} WHERE p = 1')
        cql.execute(f'UPDATE {table} USING TIMESTAMP 25 SET m = m + {{3: 3}} WHERE p = 1')
        flush(cql, table)
        cql.execute(f'DELETE m FROM {table} USING TIMESTAMP 20 WHERE p = 1')
        flush(cql, table)
        cql.execute(f'ALTER TABLE {table} DROP m USING TIMESTAMP 10')
        cql.execute(f'ALTER TABLE {table} ADD m map<int, int>')
        select = f'SELECT m, v FROM {table} WHERE p = 1 BYPASS CACHE'
        assert list(cql.execute(select)) == [({3: 3}, 5)]
        compact(cql, table)
        assert list(cql.execute(select)) == [({3: 3}, 5)]

# Renames in one statement must not repeat an old or a new name. Cassandra
# doesn't refuse this cleanly, so scylla_only. Reproduces SCYLLADB-7455.
@pytest.mark.parametrize('renames', [
    'p TO x AND p TO y',
    'p TO x AND p TO x',
    'a TO x AND b TO x',
    'p TO x AND a TO x',
    'a TO x AND b TO y AND a TO z',
    'a TO x AND b TO y AND p TO y'])
def test_rename_repeated_column(cql, test_keyspace, renames, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, a int, b int, v int, PRIMARY KEY (p, a, b)') as table:
        cql.execute(f'INSERT INTO {table} (p, a, b, v) VALUES (1, 2, 3, 4)')
        with pytest.raises(InvalidRequest, match='more than'):
            cql.execute(f'ALTER TABLE {table} RENAME {renames}')
        # The table didn't change, and different renames together do work.
        assert list(cql.execute(f'SELECT p, a, b, v FROM {table}')) == [(1, 2, 3, 4)]
        cql.execute(f'ALTER TABLE {table} RENAME p TO x AND a TO y AND b TO z')
        assert list(cql.execute(f'SELECT x, y, z, v FROM {table}')) == [(1, 2, 3, 4)]

# Every new name in a multi-column RENAME is compared to the names which the
# table had before the statement, so columns can't swap or pass on names.
@pytest.mark.parametrize('renames', ['a TO b AND b TO a', 'b TO z AND a TO b', 'a TO x AND x TO y'])
def test_rename_to_name_in_same_statement(cql, test_keyspace, renames):
    with new_test_table(cql, test_keyspace, 'p int, a int, b int, v int, PRIMARY KEY (p, a, b)') as table:
        with pytest.raises(InvalidRequest):
            cql.execute(f'ALTER TABLE {table} RENAME {renames}')

# One ADD must not add two columns of the same name, whatever their types.
# Reproduces SCYLLADB-7755.
@pytest.mark.parametrize('columns', [
    'x int, x int',
    'x text, x int',
    'x int, x text',
    'x list<int>, x int',
    'x int, x list<int>',
    'x int static, x int',
    'x int, y int, x int'])
def test_add_repeated_column(cql, test_keyspace, columns):
    with new_test_table(cql, test_keyspace, 'p int, c int, v int, PRIMARY KEY (p, c)') as table:
        with pytest.raises(InvalidRequest, match='more than once|already exists'):
            cql.execute(f'ALTER TABLE {table} ADD ({columns})')
        # Nothing was added, and different columns can be added together.
        cql.execute(f'ALTER TABLE {table} ADD (x int, y text)')
        cql.execute(f"INSERT INTO {table} (p, c, v, x, y) VALUES (1, 2, 3, 4, 'a')")
        assert list(cql.execute(f'SELECT p, c, v, x, y FROM {table}')) == [(1, 2, 3, 4, 'a')]

# The same for DROP. Cassandra ignores the repetition, so scylla_only.
def test_drop_repeated_column(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v int, w int') as table:
        cql.execute(f'INSERT INTO {table} (p, v, w) VALUES (1, 2, 3)')
        with pytest.raises(InvalidRequest, match='more than once'):
            cql.execute(f'ALTER TABLE {table} DROP (v, v)')
        assert list(cql.execute(f'SELECT p, v, w FROM {table}')) == [(1, 2, 3)]
        cql.execute(f'ALTER TABLE {table} DROP (v, w)')
        assert list(cql.execute(f'SELECT * FROM {table}')) == [(1,)]

# The following tests were translated from scylla-dtest's schema_test.py.

# Test that a column can't be dropped from a COMPACT STORAGE table.
# Cassandra had the same restriction until version 4.0, when it was lost in
# the rewrite of the DDL statements (CASSANDRA-13426), so this test is
# scylla_only.
# Translated from scylla-dtest's schema_test.py::TestSchema::test_drop_column_compact.
def test_drop_column_compact_storage(cql, test_keyspace, compact_storage, scylla_only):
    with new_test_table(cql, test_keyspace, 'key int PRIMARY KEY, c1 int, c2 int', 'WITH COMPACT STORAGE') as table:
        with pytest.raises(InvalidRequest, match='Cannot drop columns from a'):
            cql.execute(f'ALTER TABLE {table} DROP c1')

# Test that after a column is dropped and added again, its values written
# before the drop are no longer returned, while values written after the
# re-add are. Check this when the data is still in the memtable, and again
# after a flush and a major compaction.
# Translated from scylla-dtest's schema_test.py::TestSchema tests test_drop_column_queries
# (reads from the memtable) and test_drop_column_compaction (reads after
# flush and compaction).
def test_drop_and_readd_column(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'key int PRIMARY KEY, c1 int, c2 int') as table:
        for i in range(3):
            cql.execute(f'INSERT INTO {table} (key, c1, c2) VALUES ({i}, {i + 1}, {i + 2})')
        cql.execute(f'ALTER TABLE {table} DROP c1')
        cql.execute(f'ALTER TABLE {table} ADD c1 int')
        cql.execute(f'INSERT INTO {table} (key, c1, c2) VALUES (3, 4, 5)')
        def check():
            assert sorted(cql.execute(f'SELECT key, c1 FROM {table}')) == [(0, None), (1, None), (2, None), (3, 4)]
            assert sorted(cql.execute(f'SELECT key, c1, c2 FROM {table}')) == [(0, None, 2), (1, None, 3), (2, None, 4), (3, 4, 5)]
            assert list(cql.execute(f'SELECT c1 FROM {table} WHERE key = 0')) == [(None,)]
            assert list(cql.execute(f'SELECT c1 FROM {table} WHERE key = 3')) == [(4,)]
        check()
        nodetool.compact(cql, table)
        check()
