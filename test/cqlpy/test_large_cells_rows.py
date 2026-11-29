# Copyright 2020-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

import pytest

from .util import new_test_table, config_value_context

from . import nodetool

def test_create_large_static_cells_and_rows(cql, test_keyspace):
    '''Test that `large_data_handler` successfully reports large static cells
    and static rows and this doesn't cause a crash of Scylla server.

    This is a regression test for https://github.com/scylladb/scylla/issues/6780'''
    schema = "pk int, ck int, user_ids set<text> static, PRIMARY KEY (pk, ck)"
    with new_test_table(cql, test_keyspace, schema) as table:
        insert_stmt = cql.prepare(f"INSERT INTO {table} (pk, ck, user_ids) VALUES (?, ?, ?)")
        # Default large data threshold for cells is 1 mb, for rows it is 10 mb.
        # Take 10 mb cell to trigger large data reporting code both for
        # static cells and static rows simultaneously.
        large_set = {'x' * 1024 * 1024 * 10}
        cql.execute(insert_stmt, [1, 1, large_set])

        nodetool.flush(cql, table)
        # No need to check that the Scylla server is running here, since the test will
        # fail automatically in case Scylla crashes.

def large_data(cql, table, large_table, columns):
    ks, cf = table.split('.')
    return list(cql.execute(f"SELECT {columns} FROM system.{large_table} "
                            f"WHERE keyspace_name = '{ks}' AND table_name = '{cf}' ALLOW FILTERING"))

# A list cell above compaction_large_cell_warning_threshold_mb is recorded in system.large_cells.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_large_collection_recorded(cql, test_keyspace, scylla_only):
    with config_value_context(cql, 'compaction_large_cell_warning_threshold_mb', '1'), \
         new_test_table(cql, test_keyspace, "a int PRIMARY KEY, b list<text>") as table:
        cql.execute(f"INSERT INTO {table} (a, b) VALUES (42, [])")
        prepend = cql.prepare(f"UPDATE {table} SET b = ? + b WHERE a = 42")
        for _ in range(1024):
            cql.execute(prepend, [['x' * 1024]])
        nodetool.flush(cql, table)
        assert large_data(cql, table, 'large_cells', 'partition_key, column_name') == [('42', 'b')]

# Large rows, cells and partitions are recorded, and removed with the sstable which had them.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_large_data_recorded_and_removed(cql, test_keyspace, scylla_only):
    with config_value_context(cql, 'compaction_large_row_warning_threshold_mb', '1'), \
         config_value_context(cql, 'compaction_large_cell_warning_threshold_mb', '1'), \
         config_value_context(cql, 'compaction_large_partition_warning_threshold_mb', '1'), \
         new_test_table(cql, test_keyspace, "a int PRIMARY KEY, b text") as table:
        cql.execute(f"INSERT INTO {table} (a, b) VALUES (42, 'foo')")
        # Above the 1 MiB threshold even for formats that count only the value as the cell size.
        cql.execute(f"INSERT INTO {table} (a, b) VALUES (44, '{'x' * (1024 * 1024 + 100)}')")
        nodetool.flush(cql, table)

        rows = large_data(cql, table, 'large_rows', 'partition_key, row_size')
        assert len(rows) == 1
        assert rows[0].partition_key == '44'
        # The exact size depends on a vint timestamp delta, so only bound it.
        assert 1024 * 1024 < rows[0].row_size < 1025 * 1024
        assert large_data(cql, table, 'large_cells', 'partition_key, column_name') == [('44', 'b')]
        assert large_data(cql, table, 'large_partitions', 'partition_key, rows') == [('44', 1)]

        # Major compaction merges the tombstone with the large row and deletes the old sstable.
        cql.execute(f"DELETE FROM {table} WHERE a = 44")
        nodetool.compact(cql, table)
        for large_table in ['large_rows', 'large_cells', 'large_partitions']:
            assert large_data(cql, table, large_table, 'partition_key') == []

# A partition above compaction_rows_count_warning_threshold is recorded in system.large_partitions.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_large_row_count_recorded(cql, test_keyspace, scylla_only):
    with config_value_context(cql, 'compaction_rows_count_warning_threshold', '10'), \
         new_test_table(cql, test_keyspace, "a int, b text, PRIMARY KEY (a, b)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (a, b) VALUES (42, ?)")
        for i in range(11):
            cql.execute(insert, [f'foo{i}'])
        nodetool.flush(cql, table)
        assert large_data(cql, table, 'large_partitions', 'partition_key, rows') == [('42', 11)]

# A partition above both the size and the row-count thresholds must be
# recorded once, not twice with the same clustering key.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_large_partitions_dual_threshold(cql, test_keyspace, scylla_only):
    with config_value_context(cql, 'compaction_large_partition_warning_threshold_mb', '1'), \
         config_value_context(cql, 'compaction_rows_count_warning_threshold', '10'), \
         new_test_table(cql, test_keyspace, "a int, b int, c text, PRIMARY KEY (a, b)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (a, b, c) VALUES (42, ?, ?)")
        for i in range(11):
            cql.execute(insert, [i, 'x' * 128 * 1024])
        nodetool.flush(cql, table)
        assert len(large_data(cql, table, 'large_partitions', 'partition_key, rows')) == 1

# A collection above both the cell size and the element-count thresholds must
# be recorded once, not twice with the same clustering key.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_large_cells_dual_threshold(cql, test_keyspace, scylla_only):
    with config_value_context(cql, 'compaction_large_cell_warning_threshold_mb', '1'), \
         config_value_context(cql, 'compaction_collection_elements_count_warning_threshold', '10'), \
         new_test_table(cql, test_keyspace, "a int PRIMARY KEY, b list<text>") as table:
        prepend = cql.prepare(f"UPDATE {table} SET b = ? + b WHERE a = 42")
        for _ in range(11):
            cql.execute(prepend, [['x' * 128 * 1024]])
        nodetool.flush(cql, table)
        assert len(large_data(cql, table, 'large_cells', 'partition_key, column_name')) == 1

# Collection elements longer than 64 KiB (the protocol v2 length limit) must round-trip.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_insert_large_collection_values(cql, test_keyspace):
    long_value = 'x' * (65535 + 10)
    with new_test_table(cql, test_keyspace, "pk text PRIMARY KEY, m map<text, text>, s set<text>, l list<text>") as table:
        cql.execute(f"INSERT INTO {table} (pk, l) VALUES ('Zamyatin', ['{long_value}'])")
        assert list(cql.execute(f"SELECT l FROM {table} WHERE pk = 'Zamyatin'")) == [([long_value],)]
        cql.execute(f"INSERT INTO {table} (pk, s) VALUES ('Orwell', {{'{long_value}'}})")
        assert list(cql.execute(f"SELECT s FROM {table} WHERE pk = 'Orwell'")) == [({long_value},)]
        cql.execute(f"INSERT INTO {table} (pk, m) VALUES ('Haksli', {{'key': '{long_value}'}})")
        assert list(cql.execute(f"SELECT m FROM {table} WHERE pk = 'Haksli'")) == [({'key': long_value},)]
        cql.execute(f"INSERT INTO {table} (pk, m) VALUES ('Golding', {{'{long_value}': 'value'}})")
        assert list(cql.execute(f"SELECT m FROM {table} WHERE pk = 'Golding'")) == [({long_value: 'value'},)]
