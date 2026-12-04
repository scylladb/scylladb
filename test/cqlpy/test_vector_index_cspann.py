# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests of vector indexes served by Scylla itself (C-SPANN) when no vector
# store is configured, as in cqlpy runs.

from .util import new_test_table, unique_name, wait_for_vector_search


# A row written before CREATE INDEX is indexed by the build scan, and a row
# written after it by the write listener; both must be found by ANN OF.
def test_cspann_ann_finds_rows_written_before_and_after_index(cql, test_keyspace, scylla_only, skip_without_tablets):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v vector<float, 3>") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, [1, 0, 0])")
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (2, [0, 1, 0])")
        index = unique_name()
        # C-SPANN returns candidates in an order estimated from 1-bit codes,
        # which is too coarse for 3 dimensions. The exact order comes from the
        # coordinator's rescoring, which runs only with a quantization other
        # than f32 and rescoring set to true.
        cql.execute(f"CREATE CUSTOM INDEX {index} ON {table}(v) USING 'vector_index' "
                    "WITH OPTIONS = {'quantization': 'b1', 'rescoring': 'true', 'oversampling': '3'}")
        # Wait until the build has indexed pk 1 and 2, so its scan is over before pk 3 is written.
        wait_for_vector_search(cql, f"SELECT pk FROM {table} ORDER BY v ANN OF [0, 0.1, 1] LIMIT 3",
                               lambda rows: sorted(row.pk for row in rows) == [1, 2], "the build did not index the rows")
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (3, [0, 0, 1])")

        # Wait until the write listener has indexed pk 3.
        rows = wait_for_vector_search(cql, f"SELECT pk FROM {table} ORDER BY v ANN OF [0, 0.1, 1] LIMIT 3",
                                      lambda rows: len(rows) == 3, "not all rows were indexed")

        # Nearest first: pk 3 ([0, 0, 1]), then pk 2 ([0, 1, 0]), then pk 1 ([1, 0, 0]).
        assert [row.pk for row in rows] == [3, 2, 1]
        # The index is served by C-SPANN, which keeps its tree in this table.
        assert [row.table_name for row in cql.execute("SELECT table_name FROM system_schema.tables "
                f"WHERE keyspace_name = '{test_keyspace}' AND table_name = '{index}_cspann'")] == [f"{index}_cspann"]


# DROP INDEX drops the tree table, and CREATE INDEX with the same name creates
# it again; the new tree must be built and searched like the first one.
def test_cspann_ann_finds_rows_after_index_is_recreated(cql, test_keyspace, scylla_only, skip_without_tablets):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v vector<float, 3>") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, [1, 0, 0])")
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (2, [0, 1, 0])")
        index = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index} ON {table}(v) USING 'vector_index'")
        # Wait until the build of the first index has indexed both rows.
        wait_for_vector_search(cql, f"SELECT pk FROM {table} ORDER BY v ANN OF [1, 0, 0] LIMIT 2",
                               lambda rows: len(rows) == 2, "the first index did not find the rows")

        cql.execute(f"DROP INDEX {test_keyspace}.{index}")
        cql.execute(f"CREATE CUSTOM INDEX {index} ON {table}(v) USING 'vector_index'")

        # Wait until the build of the second index has indexed both rows.
        rows = wait_for_vector_search(cql, f"SELECT pk FROM {table} ORDER BY v ANN OF [1, 0, 0] LIMIT 2",
                                      lambda rows: len(rows) == 2, "the second index did not find the rows")
        assert sorted(row.pk for row in rows) == [1, 2]
        # The index is served by C-SPANN, which keeps its tree in this table.
        assert [row.table_name for row in cql.execute("SELECT table_name FROM system_schema.tables "
                f"WHERE keyspace_name = '{test_keyspace}' AND table_name = '{index}_cspann'")] == [f"{index}_cspann"]
