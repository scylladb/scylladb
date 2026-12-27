# Copyright 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for alter table statement

import re
import pytest

from cassandra.protocol import ConfigurationException, InvalidRequest
from .util import is_scylla, new_test_table, new_type, new_materialized_view, new_secondary_index, index_table_name, unique_name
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

# The following tests check ALTER TABLE ... ALTER ... TYPE, which changes a
# column's type without rewriting the existing data. They are scylla_only
# because Cassandra removed this feature (CASSANDRA-12443).

# Try to change a column's type, and return True if it was refused. The tests
# of a change which must be refused first check that the existing data can
# still be read, and only then that the change was refused. This way, if it
# isn't refused, they fail by showing the damage that it did.
def alter_type_refused(cql, table, column, new_type):
    try:
        cql.execute(f'ALTER TABLE {table} ALTER {column} TYPE {new_type}')
        return False
    except ConfigurationException as e:
        assert f'Cannot change {column}' in str(e)
        return True

# A partition's token is a hash of its serialized key. So a partition key
# column can't be changed to a type which reads the old values correctly but
# serializes the same value differently - a bigint 1 is 8 bytes, a varint 1 is
# one byte - because existing partitions could no longer be found by their key.
# Check that such a change is refused, also when nested in another type.
# Reproduces SCYLLADB-7807.
@pytest.mark.parametrize('old_type,altered_type,value', [
    ('bigint', 'varint', '1'),
    ('timestamp', 'varint', '1'),
    ('tuple<int, int>', 'tuple<varint, int>', '(1, 2)'),
    ('frozen<list<int>>', 'frozen<list<varint>>', '[1]'),
    ('frozen<set<int>>', 'frozen<set<varint>>', '{1}'),
    ('frozen<map<int, int>>', 'frozen<map<varint, int>>', '{1: 2}'),
    ('frozen<map<int, int>>', 'frozen<map<int, varint>>', '{1: 2}'),
    ('vector<int, 2>', 'vector<varint, 2>', '[1, 2]'),
])
def test_alter_partition_key_type_serialized_differently(cql, test_keyspace, scylla_only, old_type, altered_type, value):
    with new_test_table(cql, test_keyspace, f'p1 int, p2 {old_type}, v int, PRIMARY KEY ((p1, p2))') as table:
        cql.execute(f'INSERT INTO {table} (p1, p2, v) VALUES (0, {value}, 3)')
        refused = alter_type_refused(cql, table, 'p2', altered_type)
        assert list(cql.execute(f'SELECT v FROM {table} WHERE p1 = 0 AND p2 = {value}')) == [(3,)]
        assert refused

# Same as the previous test, for changing a tuple to a longer one. The existing
# (1) is the same as (1, null), but the latter is serialized differently.
# Reproduces SCYLLADB-7807.
def test_alter_partition_key_longer_tuple(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p tuple<int> PRIMARY KEY, v int') as table:
        cql.execute(f'INSERT INTO {table} (p, v) VALUES ((1), 3)')
        refused = alter_type_refused(cql, table, 'p', 'tuple<int, int>')
        key = '(1)' if refused else '(1, null)'
        assert list(cql.execute(f'SELECT v FROM {table} WHERE p = {key}')) == [(3,)]
        assert refused

# Same as the previous tests, for changing a user type to another user type,
# which has a varint field instead of an int, or an additional field.
# Reproduces SCYLLADB-7807.
@pytest.mark.parametrize('new_fields', ['(a varint)', '(a int, b int)'])
def test_alter_partition_key_user_type_serialized_differently(cql, test_keyspace, scylla_only, new_fields):
    with new_type(cql, test_keyspace, '(a int)') as old_type, new_type(cql, test_keyspace, new_fields) as new_udt:
        with new_test_table(cql, test_keyspace, f'p frozen<{old_type}> PRIMARY KEY, v int') as table:
            cql.execute(f'INSERT INTO {table} (p, v) VALUES ({{a: 1}}, 3)')
            refused = alter_type_refused(cql, table, 'p', f'frozen<{new_udt}>')
            assert list(cql.execute(f'SELECT v FROM {table} WHERE p = {{a: 1}}')) == [(3,)]
            assert refused

# Check that a partition key column can be changed to a type which serializes
# the same values to the same bytes, and existing partitions are still found.
@pytest.mark.parametrize('old_type,altered_type,old_value,new_value', [
    ('ascii', 'text', "'a'", "'a'"),
    ('bigint', 'blob', '1', '0x0000000000000001'),
    ('varint', 'blob', '1', '0x01'),
    ('bigint', 'timestamp', '1', '1'),
    ('tinyint', 'varint', '-1', '-1'),
    ('timeuuid', 'uuid', '50554d6e-29bb-11e5-b345-feff819cdc9f', '50554d6e-29bb-11e5-b345-feff819cdc9f'),
    ('tuple<int, ascii>', 'tuple<blob, text>', "(1, 'a')", "(0x00000001, 'a')"),
    ('frozen<list<int>>', 'frozen<list<blob>>', '[1]', '[0x00000001]'),
    ('frozen<map<ascii, int>>', 'frozen<map<text, blob>>', "{'a': 1}", "{'a': 0x00000001}"),
])
def test_alter_partition_key_type_serialized_the_same(cql, test_keyspace, scylla_only, old_type, altered_type, old_value, new_value):
    with new_test_table(cql, test_keyspace, f'p {old_type} PRIMARY KEY, v int') as table:
        cql.execute(f'INSERT INTO {table} (p, v) VALUES ({old_value}, 3)')
        cql.execute(f'ALTER TABLE {table} ALTER p TYPE {altered_type}')
        assert list(cql.execute(f'SELECT v FROM {table} WHERE p = {new_value}')) == [(3,)]

# A regular column can be the partition key of a materialized view. Changing it
# from bigint to varint must be refused too, or existing rows could no longer
# be found through the view. Reproduces SCYLLADB-7807.
def test_alter_type_of_view_partition_key(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v bigint') as table:
        with new_materialized_view(cql, table, '*', 'v, p', 'v IS NOT NULL AND p IS NOT NULL') as mv:
            cql.execute(f'INSERT INTO {table} (p, v) VALUES (0, 1)')
            refused = alter_type_refused(cql, table, 'v', 'varint')
            assert list(cql.execute(f'SELECT p FROM {mv} WHERE v = 1')) == [(0,)]
            assert refused
        # Without the view, the change is allowed.
        cql.execute(f'ALTER TABLE {table} ALTER v TYPE varint')

# Same as the previous test, for a secondary index instead of a view.
# Reproduces SCYLLADB-7807.
def test_alter_type_of_indexed_column(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v bigint') as table:
        with new_secondary_index(cql, table, 'v'):
            cql.execute(f'INSERT INTO {table} (p, v) VALUES (0, 1)')
            refused = alter_type_refused(cql, table, 'v', 'varint')
            assert list(cql.execute(f'SELECT p FROM {table} WHERE v = 1')) == [(0,)]
            assert refused
        # Without the index, the change is allowed.
        cql.execute(f'ALTER TABLE {table} ALTER v TYPE varint')

# An index on the elements, keys, values or entries of a collection also has
# them in the partition key of its view. Check that changing them from bigint
# to varint is refused, or existing rows could no longer be found through the
# index. Reproduces SCYLLADB-7807.
@pytest.mark.parametrize('old_type,altered_type,value,index,where', [
    ('set<bigint>', 'set<varint>', '{1}', 'values(x)', 'x CONTAINS 1'),
    ('list<bigint>', 'list<varint>', '[1]', 'values(x)', 'x CONTAINS 1'),
    ('map<bigint, int>', 'map<varint, int>', '{1: 2}', 'keys(x)', 'x CONTAINS KEY 1'),
    ('map<int, bigint>', 'map<int, varint>', '{2: 1}', 'values(x)', 'x CONTAINS 1'),
    ('map<int, bigint>', 'map<int, varint>', '{2: 1}', 'entries(x)', 'x[2] = 1'),
])
def test_alter_type_of_indexed_collection(cql, test_keyspace, scylla_only, old_type, altered_type, value, index, where):
    with new_test_table(cql, test_keyspace, f'p int PRIMARY KEY, x {old_type}') as table:
        with new_secondary_index(cql, table, index):
            cql.execute(f'INSERT INTO {table} (p, x) VALUES (0, {value})')
            refused = alter_type_refused(cql, table, 'x', altered_type)
            assert list(cql.execute(f'SELECT p FROM {table} WHERE {where}')) == [(0,)]
            assert refused

# A tinyint is serialized like a varint, so existing rows are still found, but
# the index's view keeps the old type, and couldn't read a new key which is too
# big for it. Check that this change is refused too.
def test_alter_type_of_indexed_collection_tinyint(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, x map<tinyint, int>') as table:
        with new_secondary_index(cql, table, 'entries(x)'):
            refused = alter_type_refused(cql, table, 'x', 'map<varint, int>')
            if not refused:
                cql.execute(f'INSERT INTO {table} (p, x) VALUES (0, {{1000: 1}})')
                assert list(cql.execute(f'SELECT p FROM {table} WHERE x[1000] = 1')) == [(0,)]
            assert refused

# Unlike a partition key, a regular column - including the elements of a set
# and the keys of a map - can be changed from bigint to varint. Check that old
# and new values work together when read from the memtable and sstables, and
# after compaction. The results are read as JSON, because the driver's set and
# map types could hide duplicate elements.
def test_alter_regular_column_bigint_to_varint(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v bigint, s set<bigint>, m map<bigint, bigint>') as table:
        cql.execute(f'INSERT INTO {table} (p, v, s, m) VALUES (0, 1, {{-5, 1, 2}}, {{1: 1, 2: 2}})')
        flush(cql, table)
        cql.execute(f'ALTER TABLE {table} ALTER v TYPE varint')
        cql.execute(f'ALTER TABLE {table} ALTER s TYPE set<varint>')
        cql.execute(f'ALTER TABLE {table} ALTER m TYPE map<varint, varint>')
        assert list(cql.execute(f'SELECT p FROM {table} WHERE v = 1 ALLOW FILTERING')) == [(0,)]
        # Add an existing element, a new one, and one too big for a bigint,
        # and delete an old one.
        cql.execute(f'UPDATE {table} SET s = s + {{2, 3, {10**20}}}, m[2] = 22, m[3] = 33 WHERE p = 0')
        cql.execute(f'DELETE s[1], m[1] FROM {table} WHERE p = 0')
        def check():
            assert list(cql.execute(f'SELECT JSON v, s, m FROM {table}')) == [
                (f'{{"v": 1, "s": [-5, 2, 3, {10**20}], "m": {{"2": 22, "3": 33}}}}',)]
        check()
        compact(cql, table)
        check()

# In a clustering key, an integer can't be changed to varint, also when nested
# in another type. The index of an existing sstable has the old keys encoded
# as integers, so with a partition large enough to have such an index, reading
# rows by their key failed or missed existing rows, and compaction could crash.
# Check that such a change is refused.
# Reproduces SCYLLADB-7809.
@pytest.mark.parametrize('old_type,altered_type,value,order', [
    ('bigint', 'varint', '%d', 'ASC'),
    ('bigint', 'varint', '%d', 'DESC'),
    ('int', 'varint', '%d', 'ASC'),
    ('smallint', 'varint', '%d', 'ASC'),
    ('tuple<int, int>', 'tuple<int, varint>', '(1, %d)', 'ASC'),
    ('frozen<list<int>>', 'frozen<list<varint>>', '[%d]', 'ASC'),
    ('frozen<set<int>>', 'frozen<set<varint>>', '{%d}', 'ASC'),
    ('frozen<map<int, int>>', 'frozen<map<int, varint>>', '{1: %d}', 'ASC'),
    ('frozen<map<int, int>>', 'frozen<map<varint, int>>', '{%d: 1}', 'ASC'),
    ('vector<int, 2>', 'vector<varint, 2>', '[1, %d]', 'ASC'),
])
def test_alter_clustering_key_integer_to_varint(cql, test_keyspace, scylla_only, old_type, altered_type, value, order):
    with new_test_table(cql, test_keyspace, f'p int, c {old_type}, v text, PRIMARY KEY (p, c)', f'WITH CLUSTERING ORDER BY (c {order})') as table:
        n = 10
        for i in range(n):
            cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (0, {value % i}, '{'x' * 4000}')")
        flush(cql, table)
        refused = alter_type_refused(cql, table, 'c', altered_type)
        for i in range(n):
            assert list(cql.execute(f'SELECT p FROM {table} WHERE p = 0 AND c = {value % i} BYPASS CACHE')) == [(0,)]
        assert refused

# Same as the previous test, for tinyint. It is serialized like a varint, so
# existing rows are still found by their key. But the old type reads only the
# first byte of a bigger number, so 1000 (0x03e8) was considered to be 3, and
# c < 1000 missed existing rows. Reproduces SCYLLADB-7809.
def test_alter_clustering_key_tinyint_to_varint(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c tinyint, v text, PRIMARY KEY (p, c)') as table:
        n = 10
        for i in range(n):
            cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (0, {i}, '{'x' * 4000}')")
        flush(cql, table)
        refused = alter_type_refused(cql, table, 'c', 'varint')
        limit = 100 if refused else 1000
        assert list(cql.execute(f'SELECT c FROM {table} WHERE p = 0 AND c < {limit} BYPASS CACHE')) == [(i,) for i in range(n)]
        assert refused

# A regular column can be in the clustering key of a materialized view. Check
# that changing it from bigint to varint is refused too, or reading existing
# rows of a large partition of the view would fail. Reproduces SCYLLADB-7809.
def test_alter_type_of_view_clustering_key(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c text, v bigint, PRIMARY KEY (p, c)') as table:
        with new_materialized_view(cql, table, '*', 'p, v, c', 'p IS NOT NULL AND v IS NOT NULL AND c IS NOT NULL') as mv:
            n = 10
            for i in range(n):
                cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (0, '{i}{'x' * 4000}', {i})")
            flush(cql, mv)
            refused = alter_type_refused(cql, table, 'v', 'varint')
            for i in range(n):
                assert list(cql.execute(f'SELECT v FROM {mv} WHERE p = 0 AND v = {i} BYPASS CACHE')) == [(i,)]
            assert refused

# Same as the previous test, for the view behind a local secondary index. The
# view is read directly, because reading through the index uses the cache.
# Reproduces SCYLLADB-7809.
def test_alter_type_of_locally_indexed_column(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c text, v bigint, PRIMARY KEY (p, c)') as table:
        with new_secondary_index(cql, table, '(p), v') as index:
            n = 10
            for i in range(n):
                cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (0, '{i}{'x' * 4000}', {i})")
            mv = index_table_name(index)
            flush(cql, mv)
            refused = alter_type_refused(cql, table, 'v', 'varint')
            for i in range(n):
                assert list(cql.execute(f'SELECT v FROM {mv} WHERE p = 0 AND v = {i} BYPASS CACHE')) == [(i,)]
            assert refused

# Check that other changes of a clustering key's type are still allowed, and
# existing rows are found by their key. The partition is large enough to have
# an index of its rows in the sstable, and the reads bypass the cache to use it.
@pytest.mark.parametrize('old_type,altered_type,old_value,new_value', [
    ('ascii', 'text', lambda i: f"'{i:02}'", lambda i: f"'{i:02}'"),
    ('text', 'blob', lambda i: f"'{i:02}'", lambda i: '0x' + f'{i:02}'.encode().hex()),
    ('tuple<int>', 'tuple<int, int>', lambda i: f'({i})', lambda i: f'({i})'),
], ids=['ascii-text', 'text-blob', 'longer-tuple'])
def test_alter_clustering_key_allowed_type(cql, test_keyspace, scylla_only, old_type, altered_type, old_value, new_value):
    with new_test_table(cql, test_keyspace, f'p int, c {old_type}, v text, PRIMARY KEY (p, c)') as table:
        n = 40
        for i in range(n):
            cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (0, {old_value(i)}, '{'x' * 4000}')")
        flush(cql, table)
        cql.execute(f'ALTER TABLE {table} ALTER c TYPE {altered_type}')
        for i in range(n):
            assert list(cql.execute(f'SELECT p FROM {table} WHERE p = 0 AND c = {new_value(i)} BYPASS CACHE')) == [(0,)]

# A vector of fixed-length elements, such as int, is serialized without the
# elements' lengths, but in a vector of variable-length elements, such as
# varint or blob, each element is preceded by its length. So although a varint
# or a blob can read an int, a vector of them can't read a vector of ints.
# Check that such a change is refused in a key column and in a regular column,
# also when the vector is nested in another type. The values are read as JSON,
# because a vector which the driver can't decode breaks its connection.
# Reproduces SCYLLADB-7807.
@pytest.mark.parametrize('new_element', ['varint', 'blob'])
def test_alter_vector_to_variable_length_elements(cql, test_keyspace, scylla_only, new_element):
    old, new = 'vector<int, 2>', f'vector<{new_element}, 2>'
    with new_test_table(cql, test_keyspace, f'p {old}, c {old}, v {old}, l list<{old}>, PRIMARY KEY (p, c)') as table:
        cql.execute(f'INSERT INTO {table} (p, c, v, l) VALUES ([1, 2], [3, 4], [5, 6], [[7, 8]])')
        for column, altered_type in [('v', new), ('l', f'list<{new}>'), ('p', new), ('c', new)]:
            refused = alter_type_refused(cql, table, column, altered_type)
            assert list(cql.execute(f'SELECT JSON p, c, v, l FROM {table}')) == [
                ('{"p": [1, 2], "c": [3, 4], "v": [5, 6], "l": [[7, 8]]}',)]
            assert refused

# Same as the previous test, for changing a field of a user type with
# ALTER TYPE. Reproduces SCYLLADB-7807.
def test_alter_type_field_vector_to_variable_length_elements(cql, test_keyspace, scylla_only):
    with new_type(cql, test_keyspace, '(a vector<int, 2>)') as typ:
        with new_test_table(cql, test_keyspace, f'p int PRIMARY KEY, v frozen<{typ}>') as table:
            cql.execute(f'INSERT INTO {table} (p, v) VALUES (0, {{a: [1, 2]}})')
            try:
                cql.execute(f'ALTER TYPE {typ} ALTER a TYPE vector<varint, 2>')
                refused = False
            except InvalidRequest:
                refused = True
            assert list(cql.execute(f'SELECT JSON v FROM {table}')) == [('{"v": {"a": [1, 2]}}',)]
            assert refused

# Check that the elements of a vector can be changed to a compatible type if
# both types have the same fixed length, or both have a variable length.
def test_alter_vector_allowed_type(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, a vector<bigint, 2>, b vector<ascii, 2>, c vector<varint, 2>') as table:
        cql.execute(f"INSERT INTO {table} (p, a, b, c) VALUES (0, [1, 2], ['a', 'bc'], [1, 1000])")
        cql.execute(f'ALTER TABLE {table} ALTER a TYPE vector<timestamp, 2>')
        cql.execute(f'ALTER TABLE {table} ALTER b TYPE vector<text, 2>')
        cql.execute(f'ALTER TABLE {table} ALTER c TYPE vector<blob, 2>')
        assert list(cql.execute(f'SELECT b, c FROM {table}')) == [(['a', 'bc'], [b'\x01', b'\x03\xe8'])]
        assert list(cql.execute(f'SELECT p FROM {table} WHERE a = [1, 2] ALLOW FILTERING')) == [(0,)]
