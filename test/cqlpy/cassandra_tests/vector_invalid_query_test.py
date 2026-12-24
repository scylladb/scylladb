# This file was translated from the original Java test from the Apache
# Cassandra source repository, as of commit 4ab8bac4a51f8aef0d55b2497699e1291baeda4b
#
# The original Apache Cassandra license:
#
# SPDX-License-Identifier: Apache-2.0
#
# Modifications: Copyright 2025-present ScyllaDB
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

from test.cqlpy.cassandra_tests.porting import *
from test.cqlpy.util import is_scylla
from test.cqlpy.cassandra_tests import vector_tester

ANN_LIMIT_ERROR = "Use of ANN OF in an ORDER BY clause requires a LIMIT that is not greater than %s. LIMIT was %s"
# ANN() is an ordinary function as far as preparation is concerned - the vector search claims the
# ORDER BY clause only after the call has been resolved - so in Scylla these three diagnostics come
# from function resolution and are worded in terms of the function's arguments.
CASSANDRA_ANN_ONLY_SUPPORTED_ON_VECTOR_MESSAGE = "ANN ordering is only supported on float vector indexes"
SCYLLA_ANN_ONLY_SUPPORTED_ON_VECTOR_MESSAGE = "requires a float vector argument"
CASSANDRA_ANN_WRONG_DIMENSIONS_MESSAGE = "Invalid vector literal"
SCYLLA_ANN_WRONG_DIMENSIONS_MESSAGE = "All arguments must have the same vector dimensions"
CASSANDRA_ANN_UNDEFINED_COLUMN_MESSAGE = "Undefined column name bad_col"
SCYLLA_ANN_UNDEFINED_COLUMN_MESSAGE = "Unrecognized name bad_col"
ANN_REQUIRES_INDEX_MESSAGE = "ANN ordering by vector requires the column to be indexed"
SCYLLA_ANN_REQUIRES_INDEXED_FILTERING_MESSAGE = "ANN ordering by vector does not support filtering"
CASSANDRA_ANN_REQUIRES_INDEXED_FILTERING_MESSAGE = "ANN ordering by vector requires all restricted column(s) to be indexed"
# Cassandra says "can not be run with aggregation", Scylla says "cannot".
TOPK_AGGREGATION_ERROR = "can ?not be run with aggregation"
TOPK_LIMIT_ERROR = "queries must have a limit specified"
CASSANDRA_VECTOR_INDEXES_ANN_ONLY_MESSAGE = "Vector indexes only support ANN queries"
SCYLLA_VECTOR_INDEX_CANNOT_SERVE_MESSAGE = "cannot serve this restriction"

# Tests which create a vector index use the skip_on_scylla_vnodes fixture:
# Scylla requires a vector index's base table to use tablets - its vector
# search is not supported on vnodes (see docs/dev/vector_search.md). Cassandra
# doesn't have tablets, and supports vector indexes without them.

def test_cannot_create_empty_vector_column(cql, test_keyspace):
        assert_invalid_message(
            cql,
            "",
            "dimension",
            f"CREATE TABLE {test_keyspace}.test_table (pk int, str_val text, val vector<float, 0>, PRIMARY KEY(pk))"
        )

@pytest.mark.xfail(reason="similarity_cosine not implemented yet")
def test_cannot_query_empty_vector_column(cql, test_keyspace):
    with create_table(cql, test_keyspace, "(pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))") as table:
        assert_invalid_message(
            cql, table,
            "dimension",
            "SELECT similarity_cosine((vector<float, 0>) [], []) FROM %s"
        )

#     @Test
#     public void cannotIndex1DWithCosine()
#     {
#         createTable("CREATE TABLE %s (pk int, v vector<float, 1>, PRIMARY KEY(pk))");
#         assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'cosine'}"))
#         .isInstanceOf(InvalidRequestException.class)
#         .hasRootCauseMessage(StorageAttachedIndex.VECTOR_1_DIMENSION_COSINE_ERROR);
#     }

#     @Test
#     public void cannotInsertWrongNumberOfDimensions()
#     {
#         createTable("CREATE TABLE %s (pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))");

#         assertThatThrownBy(() -> execute("INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', [1.0, 2.0])"))
#         .isInstanceOf(InvalidRequestException.class)
#         .hasMessage("Invalid vector literal for val of type vector<float, 3>; expected 3 elements, but given 2");
#     }

def test_cannot_query_wrong_number_of_dimensions(cql, test_keyspace, skip_on_scylla_vnodes):
    with create_table(cql, test_keyspace, "(pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))") as table:
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        execute(cql, table, f"CREATE CUSTOM INDEX ON %s(val) USING '{custom_index}'")

        execute(cql, table, "INSERT INTO %s (pk, str_val, val) VALUES (0, 'A', [1.0, 2.0, 3.0])")
        execute(cql, table, "INSERT INTO %s (pk, str_val, val) VALUES (1, 'B', [2.0, 3.0, 4.0])")
        execute(cql, table, "INSERT INTO %s (pk, str_val, val) VALUES (2, 'C', [3.0, 4.0, 5.0])")
        execute(cql, table, "INSERT INTO %s (pk, str_val, val) VALUES (3, 'D', [4.0, 5.0, 6.0])")

        assert_invalid_message(
            cql, table,
            SCYLLA_ANN_WRONG_DIMENSIONS_MESSAGE if is_scylla(cql) else CASSANDRA_ANN_WRONG_DIMENSIONS_MESSAGE,
            "SELECT * FROM %s ORDER BY val ANN OF [2.5, 3.5] LIMIT 5"
        )

def test_multi_vector_orderings_not_allowed(cql, test_keyspace, skip_on_scylla_vnodes):
    with create_table(cql, test_keyspace, "(pk int, str_val text, val1 vector<float, 3>, val2 vector<float, 3>, PRIMARY KEY(pk))") as table:

        # Scylla doesnt support custom indexes on text columns so we use a regular index.
        execute(cql, table, "CREATE INDEX ON %s(str_val)")
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        execute(cql, table, f"CREATE CUSTOM INDEX ON %s(val1) USING '{custom_index}'")
        execute(cql, table, f"CREATE CUSTOM INDEX ON %s(val2) USING '{custom_index}'")

        assert_invalid_message(
            cql, table, "Cannot specify more than one",
            "SELECT * FROM %s ORDER BY val1 ANN OF [2.5, 3.5, 4.5], val2 ANN OF [2.1, 3.2, 4.0] LIMIT 2"
        )

def test_descending_vector_ordering_is_not_allowed(cql, test_keyspace, skip_on_scylla_vnodes):
    with create_table(cql, test_keyspace, "(pk int, val vector<float, 3>, PRIMARY KEY(pk))") as table:
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        execute(cql, table, f"CREATE INDEX c_index ON %s(val) USING '{custom_index}'")

        assert_invalid_message(cql, table, "Descending ANN ordering is not supported",
                               "SELECT val FROM %s where val=[1.2, 1.2, 1.2] ORDER BY val ann of [2.5, 3.5, 4.5] DESC LIMIT 2")

def test_vector_ordering_is_not_allowed_with_clustering_ordering(cql, test_keyspace, skip_on_scylla_vnodes):
    with create_table(cql, test_keyspace, "(pk int, ck int, val vector<float, 3>, PRIMARY KEY(pk, ck))") as table:
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        execute(cql, table, f"CREATE CUSTOM INDEX c_index ON %s (val) USING '{custom_index}'")

        assert_invalid_message(cql, table, "ordering does not support any other ordering",
                               "SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5], ck ASC LIMIT 2")

def test_vector_ordering_is_not_allowed_without_index(cql, test_keyspace):
    with create_table(cql, test_keyspace, "(pk int, str_val text, val vector<float, 3>, PRIMARY KEY(pk))") as table:
        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEX_MESSAGE,
            "SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 5"
        )
        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEX_MESSAGE,
            "SELECT * FROM %s ORDER BY val ann of [2.5, 3.5, 4.5] LIMIT 5 ALLOW FILTERING"
        )

def test_invalid_column_name_with_ann(cql, test_keyspace):
    with create_table(cql, test_keyspace, "(k int, c int, v int, PRIMARY KEY (k, c))") as table:
        assert_invalid_message(
            cql, table,
            SCYLLA_ANN_UNDEFINED_COLUMN_MESSAGE if is_scylla(cql) else CASSANDRA_ANN_UNDEFINED_COLUMN_MESSAGE,
            "SELECT k FROM %s ORDER BY bad_col ANN OF [1.0] LIMIT 1"
        )

def test_cannot_perform_non_ann_query_on_vector_index(cql, test_keyspace, skip_on_scylla_vnodes):
    with create_table(cql, test_keyspace, "(pk int, ck int, val vector<float, 3>, PRIMARY KEY(pk, ck))") as table:
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        execute(cql, table, f"CREATE CUSTOM INDEX c_index ON %s (val) USING '{custom_index}'")
        assert_invalid_message(
            cql, table, SCYLLA_VECTOR_INDEX_CANNOT_SERVE_MESSAGE if is_scylla(cql) else CASSANDRA_VECTOR_INDEXES_ANN_ONLY_MESSAGE,
            "SELECT * FROM %s WHERE val = [1.0, 2.0, 3.0]"
        )

def test_cannot_order_with_ann_on_non_vector_column(cql, test_keyspace):
    with create_table(cql, test_keyspace, "(k int, v int, PRIMARY KEY(k))") as table:
        # Scylla doesn't support custom indexes on int columns so we use a regular index.
        execute(cql, table, "CREATE INDEX c_index ON %s (v)")
        assert_invalid_message(
            cql, table,
            SCYLLA_ANN_ONLY_SUPPORTED_ON_VECTOR_MESSAGE if is_scylla(cql) else CASSANDRA_ANN_ONLY_SUPPORTED_ON_VECTOR_MESSAGE,
            "SELECT * FROM %s ORDER BY v ANN OF 1 LIMIT 1"
        )

#     @Test
#     public void disallowZeroVectorsWithCosineSimilarity()
#     {
#         createTable(KEYSPACE, "CREATE TABLE %s (pk int primary key, value vector<float, 2>)");
#         createIndex("CREATE CUSTOM INDEX ON %s(value) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'cosine'}");

#         assertThatThrownBy(() -> execute("INSERT INTO %s (pk, value) VALUES (0, [0.0, 0.0])")).isInstanceOf(InvalidRequestException.class);
#         assertThatThrownBy(() -> execute("INSERT INTO %s (pk, value) VALUES (0, ?)", vector(0.0f, 0.0f))).isInstanceOf(InvalidRequestException.class);
#         assertThatThrownBy(() -> execute("INSERT INTO %s (pk, value) VALUES (0, ?)", vector(1.0f, Float.NaN))).isInstanceOf(InvalidRequestException.class);
#         assertThatThrownBy(() -> execute("INSERT INTO %s (pk, value) VALUES (0, ?)", vector(1.0f, Float.POSITIVE_INFINITY))).isInstanceOf(InvalidRequestException.class);
#         assertThatThrownBy(() -> execute("INSERT INTO %s (pk, value) VALUES (0, ?)", vector(Float.NEGATIVE_INFINITY, 1.0f))).isInstanceOf(InvalidRequestException.class);
#         assertThatThrownBy(() -> execute("SELECT * FROM %s ORDER BY value ann of [0.0, 0.0] LIMIT 2")).isInstanceOf(InvalidRequestException.class);
#     }

def test_must_have_limit_specified_and_within_max_allowed(cql, test_keyspace, skip_on_scylla_vnodes):
    with create_table(cql, test_keyspace, "(k int PRIMARY KEY, v vector<float, 1>)") as table:
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        execute(cql, table, f"CREATE CUSTOM INDEX c_index ON %s (v) USING '{custom_index}' WITH OPTIONS = {{'similarity_function': 'euclidean'}}")

        assert_invalid_message(
            cql, table, TOPK_LIMIT_ERROR,
            "SELECT * FROM %s WHERE k = 1 ORDER BY v ANN OF [0]"
        )

        assert_invalid_message(
            cql, table, ANN_LIMIT_ERROR % (1000, 1001),
            f"SELECT * FROM %s WHERE k = 1 ORDER BY v ANN OF [0] LIMIT 1001"
        )

#     @Test
#     public void mustHaveLimitWithinPageSize()
#     {
#         createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 3>)");
#         createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

#         execute("INSERT INTO %s (k, v) VALUES (1, [1.0, 2.0, 3.0])");
#         execute("INSERT INTO %s (k, v) VALUES (2, [2.0, 3.0, 4.0])");
#         execute("INSERT INTO %s (k, v) VALUES (3, [3.0, 4.0, 5.0])");

#         ClientWarn.instance.captureWarnings();
#         ResultSet result = execute("SELECT * FROM %s WHERE k = 1 ORDER BY v ANN OF [2.0, 3.0, 4.0] LIMIT 10", 9);
#         assertEquals(1, ClientWarn.instance.getWarnings().size());
#         assertEquals(String.format(SelectStatement.TOPK_PAGE_SIZE_WARNING, 9, 10, 10), ClientWarn.instance.getWarnings().get(0));
#         assertEquals(1, result.size());

#         ClientWarn.instance.captureWarnings();
#         result = execute("SELECT * FROM %s WHERE k = 1 ORDER BY v ANN OF [2.0, 3.0, 4.0] LIMIT 10", 11);
#         assertNull(ClientWarn.instance.getWarnings());
#         assertEquals(1, result.size());
#     }

def test_cannot_have_aggregation_on_ann_query(cql, test_keyspace, skip_on_scylla_vnodes):
    with create_table(cql, test_keyspace, "(k int PRIMARY KEY, v vector<float, 1>, c int)") as table:
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        execute(cql, table, f"CREATE CUSTOM INDEX ON %s(v) USING '{custom_index}' WITH OPTIONS = {{'similarity_function' : 'euclidean'}}")

        execute(cql, table, "INSERT INTO %s (k, v, c) VALUES (1, [4], 1)")
        execute(cql, table, "INSERT INTO %s (k, v, c) VALUES (2, [3], 10)")
        execute(cql, table, "INSERT INTO %s (k, v, c) VALUES (3, [2], 100)")
        execute(cql, table, "INSERT INTO %s (k, v, c) VALUES (4, [1], 1000)")

        assert_invalid_message_re(
            cql, table, TOPK_AGGREGATION_ERROR,
            "SELECT sum(c) FROM %s WHERE k = 1 ORDER BY v ANN OF [0] LIMIT 4"
        )

def test_multiple_vector_columns_in_query_fail_correctly(cql, test_keyspace, skip_on_scylla_vnodes):
    with create_table(cql, test_keyspace, "(k int PRIMARY KEY, v1 vector<float, 1>, v2 vector<float, 1>)") as table:
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        execute(cql, table, f"CREATE CUSTOM INDEX ON %s(v1) USING '{custom_index}' WITH OPTIONS = {{'similarity_function' : 'euclidean'}}")

        execute(cql, table, "INSERT INTO %s (k, v1, v2) VALUES (1, [1], [2])")

        # Added a LIMIT here to account for differences in the sequence of validation checks between Scylla and Cassandra.
        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEX_MESSAGE,
            "SELECT * FROM %s WHERE v1 = [1] ORDER BY v2 ANN OF [2] LIMIT 3 ALLOW FILTERING"
        )

def test_ann_ordering_not_allowed_without_index_where_indexed_column_exists_in_query(cql, test_keyspace):
    with create_table(cql, test_keyspace, "(k int PRIMARY KEY, v vector<float, 1>, c int)") as table:
        # Scylla doesn't support custom indexes on int columns so we use a regular index.
        execute(cql, table, "CREATE INDEX c_index ON %s (c)")

        execute(cql, table, "INSERT INTO %s (k, v, c) VALUES (1, [4], 1)")
        execute(cql, table, "INSERT INTO %s (k, v, c) VALUES (2, [3], 10)")
        execute(cql, table, "INSERT INTO %s (k, v, c) VALUES (3, [2], 100)")
        execute(cql, table, "INSERT INTO %s (k, v, c) VALUES (4, [1], 1000)")

        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEX_MESSAGE,
            "SELECT * FROM %s WHERE c >= 100 ORDER BY v ANN OF [1] LIMIT 4 ALLOW FILTERING"
        )

# This test needs a vector store: without it, Scylla fails the request with
# "Vector Store is disabled" and not the error message that the test expects
# to see. test/cqlpy/run runs a vector store with the "--vs" option.
# Reproduces VECTOR-987: the vector store rejects the query with a misleading
# error, "Global ANN query is not supported when only a local vector index
# is available", instead of an error saying that the restricted column is
# not a filtering column of the vector index. When this is fixed,
# SCYLLA_ANN_REQUIRES_INDEXED_FILTERING_MESSAGE above may need to change.
@pytest.mark.xfail(reason="VECTOR-987")
def test_cannot_post_filter_on_non_indexed_column_with_ann_ordering(cql, test_keyspace, needs_vector_store):
    ANN_REQUIRES_INDEXED_FILTERING_MESSAGE = (
        SCYLLA_ANN_REQUIRES_INDEXED_FILTERING_MESSAGE if is_scylla(cql) else CASSANDRA_ANN_REQUIRES_INDEXED_FILTERING_MESSAGE
    )
    # This test uses the vector store, so it needs vector_tester's
    # create_table(), which uses a fresh table name, and not the one from
    # porting, which may reuse the name of a dropped table. See the
    # explanation in vector_tester.py.
    with vector_tester.create_table(
        cql,
        test_keyspace,
        "(pk1 int, pk2 int, ck1 int, ck2 int, v vector<float, 1>, c int, primary key ((pk1, pk2), ck1, ck2))"
    ) as table:
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        vector_tester.create_index(cql, table, f"CREATE CUSTOM INDEX ON %s(v) USING '{custom_index}' WITH OPTIONS = {{'similarity_function': 'euclidean'}}")

        execute(cql, table, "INSERT INTO %s (pk1, pk2, ck1, ck2, v, c) VALUES (1, 1, 1, 1, [4], 1)")
        execute(cql, table, "INSERT INTO %s (pk1, pk2, ck1, ck2, v, c) VALUES (2, 2, 1, 1, [3], 10)")
        execute(cql, table, "INSERT INTO %s (pk1, pk2, ck1, ck2, v, c) VALUES (3, 3, 1, 1, [2], 100)")
        execute(cql, table, "INSERT INTO %s (pk1, pk2, ck1, ck2, v, c) VALUES (4, 4, 1, 1, [1], 1000)")

        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEXED_FILTERING_MESSAGE,
            "SELECT * FROM %s WHERE c >= 100 ORDER BY v ANN OF [1] LIMIT 4 ALLOW FILTERING"
        )
        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEXED_FILTERING_MESSAGE,
            "SELECT * FROM %s WHERE ck1 >= 0 ORDER BY v ANN OF [1] LIMIT 4 ALLOW FILTERING"
        )
        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEXED_FILTERING_MESSAGE,
            "SELECT * FROM %s WHERE ck2 = 1 ORDER BY v ANN OF [1] LIMIT 4 ALLOW FILTERING"
        )
        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEXED_FILTERING_MESSAGE,
            "SELECT * FROM %s WHERE pk1 = 1 ORDER BY v ANN OF [1] LIMIT 4 ALLOW FILTERING"
        )
        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEXED_FILTERING_MESSAGE,
            "SELECT * FROM %s WHERE pk2 = 1 ORDER BY v ANN OF [1] LIMIT 4 ALLOW FILTERING"
        )
        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEXED_FILTERING_MESSAGE,
            "SELECT * FROM %s WHERE pk1 = 1 AND pk2 = 1 AND ck2 = 1 ORDER BY v ANN OF [1] LIMIT 4 ALLOW FILTERING"
        )
        assert_invalid_message(
            cql, table, ANN_REQUIRES_INDEXED_FILTERING_MESSAGE,
            "SELECT * FROM %s WHERE token(pk1, pk2) = token(1, 1) AND ck2 = 1 ORDER BY v ANN OF [1] LIMIT 4 ALLOW FILTERING"
        )

def test_cannot_have_per_partition_limit_with_ann_ordering(cql, test_keyspace, skip_on_scylla_vnodes):
    with create_table(cql, test_keyspace, "(k int, c int, v vector<float, 1>, PRIMARY KEY(k, c))") as table:
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        execute(cql, table, f"CREATE CUSTOM INDEX ON %s(v) USING '{custom_index}' WITH OPTIONS = {{'similarity_function' : 'euclidean'}}")

        execute(cql, table, "INSERT INTO %s (k, c, v) VALUES (1, 1, [1])")
        execute(cql, table, "INSERT INTO %s (k, c, v) VALUES (1, 2, [2])")
        execute(cql, table, "INSERT INTO %s (k, c, v) VALUES (1, 3, [3])")

        assert_invalid_message(
            cql, table, "do not support per-partition limits",
            "SELECT * FROM %s ORDER BY v ANN OF [2] PER PARTITION LIMIT 1 LIMIT 3"
        )

def test_cannot_create_index_on_non_float_vector(cql, test_keyspace, skip_on_scylla_vnodes):
    with create_table(cql, test_keyspace, "(k int PRIMARY KEY, v vector<int, 1>)") as table:
        custom_index = "vector_index" if is_scylla(cql) else "StorageAttachedIndex"
        assert_invalid_message(
            cql, table, "float",
            f"CREATE CUSTOM INDEX ON %s(v) USING '{custom_index}'"
        )

#     @Test
#     public void canOrderWithWhereOnPrimaryColumns() throws Throwable
#     {
#         createTable("CREATE TABLE %s (a int, b int, c int, d int, v vector<float, 2>, PRIMARY KEY ((a,b),c,d))");
#         createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

#         execute("INSERT INTO %s (a, b, c, d, v) VALUES (1, 2, 1, 2, [6.0,1.0])");

#         assertThatThrownBy(() -> executeNet("SELECT * FROM %s WHERE v > [5.0,1.0] ORDER BY v ANN OF [2.0,1.0] LIMIT 1"))
#             .isInstanceOf(InvalidQueryException.class).hasMessage("v cannot be restricted by more than one relation in an ANN ordering");

#         ResultSet result = execute("SELECT * FROM %s WHERE a = 1 AND b = 2 ORDER BY v ANN OF [2.0,1.0] LIMIT 1", ConsistencyLevel.ONE);
#         assertEquals(1, result.size());
#         result = execute("SELECT * FROM %s WHERE a = 1 AND b = 2 AND c = 1 ORDER BY v ANN OF [2.0,1.0] LIMIT 1", ConsistencyLevel.ONE);
#         assertEquals(1, result.size());
#         result = execute("SELECT * FROM %s WHERE a = 1 AND b = 2 AND c = 1 AND d = 2 ORDER BY v ANN OF [2.0,1.0] LIMIT 1", ConsistencyLevel.ONE);
#         assertEquals(1, result.size());

#         assertThatThrownBy(() -> executeNet("SELECT * FROM %s WHERE a = 1 AND b = 2 AND d = 2 ORDER BY v ANN OF [2.0,1.0] LIMIT 1"))
#             .isInstanceOf(InvalidQueryException.class).hasMessage(StatementRestrictions.ANN_REQUIRES_INDEXED_FILTERING_MESSAGE);

#         createIndex("CREATE CUSTOM INDEX c_idx ON %s(c) USING 'StorageAttachedIndex'");

#         assertThatThrownBy(() -> executeNet("SELECT * FROM %s WHERE a = 1 AND b = 2 AND d = 2 ORDER BY v ANN OF [2.0,1.0] LIMIT 1"))
#             .isInstanceOf(InvalidQueryException.class).hasMessage(StatementRestrictions.ANN_REQUIRES_INDEXED_FILTERING_MESSAGE);

#         dropIndex("DROP INDEX %s.c_idx");
#         createIndex("CREATE CUSTOM INDEX ON %s(d) USING 'StorageAttachedIndex'");

#         result = execute("SELECT * FROM %s WHERE a = 1 AND b = 2 AND c = 1 ORDER BY v ANN OF [2.0,1.0] LIMIT 1", ConsistencyLevel.ONE);
#         assertEquals(1, result.size());
#         result = execute("SELECT * FROM %s WHERE a = 1 AND b = 2 AND c = 1 AND d = 2 ORDER BY v ANN OF [2.0,1.0] LIMIT 1", ConsistencyLevel.ONE);
#         assertEquals(1, result.size());
#         result = execute("SELECT * FROM %s WHERE a = 1 AND b = 2 AND d = 2 ORDER BY v ANN OF [2.0,1.0] LIMIT 1", ConsistencyLevel.ONE);
#         assertEquals(1, result.size());
#         result = execute("SELECT * FROM %s WHERE a = 1 AND b = 2 AND c > 0 ORDER BY v ANN OF [2.0,1.0] LIMIT 1", ConsistencyLevel.ONE);
#         assertEquals(1, result.size());
#     }

#     @Test
#     public void canOnlyExecuteWithCorrectConsistencyLevel()
#     {
#         createTable("CREATE TABLE %s (k int, c int, v vector<float, 1>, PRIMARY KEY(k, c))");
#         createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

#         execute("INSERT INTO %s (k, c, v) VALUES (1, 1, [1])");
#         execute("INSERT INTO %s (k, c, v) VALUES (1, 2, [2])");
#         execute("INSERT INTO %s (k, c, v) VALUES (1, 3, [3])");

#         ClientWarn.instance.captureWarnings();
#         ResultSet result = execute("SELECT * FROM %s ORDER BY v ANN OF [2] LIMIT 3", ConsistencyLevel.ONE);
#         assertEquals(3, result.size());
#         assertNull(ClientWarn.instance.getWarnings());

#         result = execute("SELECT * FROM %s ORDER BY v ANN OF [2] LIMIT 3", ConsistencyLevel.LOCAL_ONE);
#         assertEquals(3, result.size());
#         assertNull(ClientWarn.instance.getWarnings());

#         result = execute("SELECT * FROM %s ORDER BY v ANN OF [2] LIMIT 3", ConsistencyLevel.QUORUM);
#         assertEquals(3, result.size());
#         assertEquals(1, ClientWarn.instance.getWarnings().size());
#         assertEquals(String.format(SelectStatement.TOPK_CONSISTENCY_LEVEL_WARNING, ConsistencyLevel.QUORUM, ConsistencyLevel.ONE),
#                      ClientWarn.instance.getWarnings().get(0));

#         ClientWarn.instance.captureWarnings();
#         result = execute("SELECT * FROM %s ORDER BY v ANN OF [2] LIMIT 3", ConsistencyLevel.LOCAL_QUORUM);
#         assertEquals(3, result.size());
#         assertEquals(1, ClientWarn.instance.getWarnings().size());
#         assertEquals(String.format(SelectStatement.TOPK_CONSISTENCY_LEVEL_WARNING, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.LOCAL_ONE),
#                      ClientWarn.instance.getWarnings().get(0));

#         assertThatThrownBy(() -> execute("SELECT * FROM %s ORDER BY v ANN OF [2] LIMIT 3", ConsistencyLevel.SERIAL))
#             .isInstanceOf(InvalidRequestException.class)
#             .hasMessage(String.format(SelectStatement.TOPK_CONSISTENCY_LEVEL_ERROR, ConsistencyLevel.SERIAL));

#         assertThatThrownBy(() -> execute("SELECT * FROM %s ORDER BY v ANN OF [2] LIMIT 3", ConsistencyLevel.LOCAL_SERIAL))
#             .isInstanceOf(InvalidRequestException.class)
#             .hasMessage(String.format(SelectStatement.TOPK_CONSISTENCY_LEVEL_ERROR, ConsistencyLevel.LOCAL_SERIAL));
#     }

#     protected ResultSet execute(String query, ConsistencyLevel consistencyLevel)
#     {
#         return execute(query, consistencyLevel, -1);
#     }

#     protected ResultSet execute(String query, int pageSize)
#     {
#         return execute(query, ConsistencyLevel.ONE, pageSize);
#     }

#     protected ResultSet execute(String query, ConsistencyLevel consistencyLevel, int pageSize)
#     {
#         ClientState state = ClientState.forInternalCalls();
#         QueryState queryState = new QueryState(state);

#         CQLStatement statement = QueryProcessor.parseStatement(formatQuery(query), queryState.getClientState());
#         statement.validate(state);

#         QueryOptions options = QueryOptions.withConsistencyLevel(QueryOptions.forInternalCalls(Collections.emptyList()), consistencyLevel);
#         options = QueryOptions.withPageSize(options, pageSize);

#         return ((ResultMessage.Rows)statement.execute(queryState, options, Dispatcher.RequestTime.forImmediateExecution())).result;
#     }
# }
