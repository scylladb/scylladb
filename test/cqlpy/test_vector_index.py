# Copyright 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

###############################################################################
# Tests for vector indexes
#
# Index class usage:
#   - Tests that exercise only features common to both Cassandra SAI and
#     ScyllaDB (basic vector creation, similarity_function, IF NOT EXISTS,
#     error on nonexistent columns, etc.) use USING 'sai' so they run
#     against both backends.
#   - Tests that exercise ScyllaDB-specific options or features (quantization,
#     rescoring, oversampling, CDC integration, etc.)
#     use USING 'vector_index' and are marked scylla_only.
###############################################################################

import pytest
import json
import random
from test.pylib.skip_types import skip_env
from .util import new_test_table, is_scylla, unique_name, config_value_context, wait_for_vector_index
from cassandra.protocol import InvalidRequest, ConfigurationException

supported_filtering_types = [
    'ascii',
    'bigint',
    'blob',
    'boolean',
    'date',
    'decimal',
    'double',
    'float',
    'inet',
    'int',
    'smallint',
    'text',
    'varchar',
    'time',
    'timestamp',
    'timeuuid',
    'tinyint',
    'uuid',
    'varint',
]

unsupported_filtering_types = [
    'duration',
    'map<int, int>',
    'list<int>',
    'set<int>',
    'tuple<int, int>',
    'vector<float, 3>',
    'frozen<map<int, int>>',
    'frozen<list<int>>',
    'frozen<set<int>>',
    'frozen<tuple<int, int>>',
]

def test_create_vector_search_index(cql, test_keyspace, scylla_only, skip_without_tablets):
    """ScyllaDB-only: basic vector index creation using the native
    'vector_index' class (non-SAI) to verify the ScyllaDB-specific path."""
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")


vector_index_class_names = [
    "sai", "SAI", "StorageAttachedIndex", "STORAGEATTACHEDINDEX",
    "vector_index", "VECTOR_INDEX", "Vector_Index"]

def skip_vector_index_class_on_cassandra(cql, class_name):
    if class_name.lower() == 'vector_index' and not is_scylla(cql):
        skip_env("Cassandra has no 'vector_index' class")

def index_names(cql, table):
    ks, cf = table.split('.')
    return [row.index_name for row in cql.execute(
        f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name = '{ks}' AND table_name = '{cf}'")]

@pytest.mark.parametrize("class_name", vector_index_class_names)
def test_vector_index_duplicate_ignores_class_name_case(cql, test_keyspace, skip_on_scylla_vnodes, class_name):
    """The class name of a vector index may be written in any letter case,
    so a second index on the same column is rejected whatever the spelling.
    Before SCYLLADB-5524 was fixed, Scylla accepted an index created with
    USING 'vector_index' next to one created with 'VECTOR_INDEX'."""
    skip_vector_index_class_on_cassandra(cql, class_name)

    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING '{class_name}'")
        [index_name] = index_names(cql, table)
        for spelling in [class_name.lower(), class_name.upper()]:
            # Scylla rejects it as a duplicate. Cassandra does not allow
            # a second SAI index on a column at all.
            with pytest.raises(InvalidRequest, match="duplicate|more than one"):
                cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING '{spelling}'")
        assert index_names(cql, table) == [index_name]


@pytest.mark.parametrize("class_name", vector_index_class_names)
def test_describe_vector_index_with_any_class_name_case(cql, test_keyspace, skip_on_scylla_vnodes, class_name):
    """A vector index created with any spelling of its class name is described
    as a statement that recreates the same index."""
    skip_vector_index_class_on_cassandra(cql, class_name)

    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}(v) USING '{class_name}'")
        desc = cql.execute(f"DESC INDEX {test_keyspace}.{index_name}").one().create_statement
        cql.execute(f"DROP INDEX {test_keyspace}.{index_name}")
        cql.execute(desc)
        assert cql.execute(f"DESC INDEX {test_keyspace}.{index_name}").one().create_statement == desc


@pytest.mark.parametrize("class_name", vector_index_class_names)
def test_vector_index_if_not_exists_ignores_class_name_case(cql, test_keyspace, skip_on_scylla_vnodes, cassandra_bug, class_name):
    """CREATE INDEX IF NOT EXISTS does nothing if the same index exists,
    even if its class name was written in another letter case.
    Cassandra compares the class name exactly, so it does not see the existing
    index as the same one and fails because a column may have only one SAI index."""
    skip_vector_index_class_on_cassandra(cql, class_name)

    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING '{class_name}'")
        [index_name] = index_names(cql, table)
        for spelling in [class_name.lower(), class_name.upper()]:
            cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS ON {table}(v) USING '{spelling}'")
        assert index_names(cql, table) == [index_name]


def test_create_vector_search_index_uppercase_class(cql, test_keyspace, scylla_only, skip_without_tablets):
    """Custom index class name lookup is case-insensitive, so 'VECTOR_INDEX'
    should be accepted just like 'vector_index', and stored in lowercase,
    because Vector Store recognizes a vector index only by its lowercase
    class name."""
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}(v) USING 'VECTOR_INDEX'")
        table_name = table.split('.')[1]
        row = cql.execute(
            f"SELECT options FROM system_schema.indexes WHERE keyspace_name = '{test_keyspace}' "
            f"AND table_name = '{table_name}' AND index_name = '{index_name}'").one()
        assert row.options['class_name'] == 'vector_index'


def test_describe_vector_index_with_mixed_case_class(cql, test_keyspace, scylla_only, skip_without_tablets):
    """A local vector index created with USING 'Vector_Index' must be
    described like one created with USING 'vector_index'.
    Before SCYLLADB-5524 was fixed, it was described without its vector
    and filtering columns, as '((p), )', which cannot be executed."""
    schema = 'p int, c int, v vector<float, 3>, f1 int, PRIMARY KEY (p, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}((p), v, f1) USING 'Vector_Index'")
        desc = cql.execute(f"DESC INDEX {test_keyspace}.{index_name}").one().create_statement
        assert f"{table}((p), v, f1)" in desc


def test_create_vector_search_index_using_sai(cql, test_keyspace, skip_on_scylla_vnodes):
    """SAI class name should be accepted for creating a vector index on a
    VECTOR<FLOAT, N> column.  On ScyllaDB the class is translated to the
    native 'vector_index'; on Cassandra SAI handles it natively."""
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")


def test_create_vector_search_index_without_custom_keyword(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(v) USING 'sai'")

def test_create_custom_index_with_invalid_class(cql, test_keyspace):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        invalid_custom_class = "invalid.custom.class"
        with pytest.raises((InvalidRequest, ConfigurationException), match=r"Non-supported custom class|Unable to find"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING '{invalid_custom_class}'")

def test_create_custom_index_without_custom_class(cql, test_keyspace):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises((InvalidRequest, ConfigurationException), match=r"CUSTOM index requires specifying|Unable to find"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v)")

def test_create_vector_search_index_on_nonvector_column(cql, test_keyspace, scylla_only, skip_without_tablets):
    """ScyllaDB-only: the native vector_index class rejects non-vector columns.
    Cassandra SAI accepts all column types, so this rejection is ScyllaDB-specific."""
    schema = 'p int primary key, v int'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match="Vector indexes are only supported on columns of vectors of floats"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")

def test_create_vector_search_index_on_key_column_fails(cql, test_keyspace, scylla_only, skip_without_tablets):
    """Primary key columns cannot be indexed, while regular columns can."""
    schema = 'p1 vector<float, 3>, p2 int, c vector<float, 3>, v vector<float, 3>, PRIMARY KEY ((p1, p2), c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        for column, kind in [('p1', 'partition key'), ('c', 'clustering key')]:
            with pytest.raises(InvalidRequest, match=f"Creating a vector index requires a regular column, but column {column} is a {kind} column"):
                cql.execute(f"CREATE CUSTOM INDEX ON {table}({column}) USING 'vector_index'")
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")

def test_create_vector_search_index_on_single_column_partition_key_fails(cql, test_keyspace, scylla_only, skip_without_tablets):
    """A single-column partition key is rejected like a component of a composite one."""
    with new_test_table(cql, test_keyspace, 'p vector<float, 3> PRIMARY KEY, v vector<float, 3>') as table:
        with pytest.raises(InvalidRequest, match="Creating a vector index requires a regular column, but column p is a partition key column"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(p) USING 'vector_index'")

def test_create_vector_search_index_on_static_column_fails(cql, test_keyspace, scylla_only, skip_without_tablets):
    """Static columns cannot be indexed."""
    schema = 'p int, c int, s vector<float, 3> static, PRIMARY KEY (p, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match="Creating a vector index requires a regular column, but column s is a static column"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(s) USING 'vector_index'")

def test_create_vector_search_global_index_with_filtering_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, c1 int, c2 int, v vector<float, 3>, f1 int, f2 int, primary key ((p1, p2), c1, c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v, f1, f2) USING 'vector_index'")

def test_create_vector_search_global_index_with_static_filtering_column_fails(cql, test_keyspace, scylla_only, skip_without_tablets):
    """A static column cannot be a filtering column, while clustering key and regular columns can."""
    schema = 'p int, c int, s int static, f int, v vector<float, 3>, PRIMARY KEY (p, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match="Creating a vector index requires a non-static filtering column, but column s is a static column"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v, s) USING 'vector_index'")
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v, c, f) USING 'vector_index'")

def test_create_vector_search_index_with_descending_clustering_filtering_column(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int, c int, v vector<float, 3>, PRIMARY KEY (p, c)'
    with new_test_table(cql, test_keyspace, schema, "WITH CLUSTERING ORDER BY (c DESC)") as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v, c) USING 'vector_index'")

def test_create_vector_search_local_index_with_filtering_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, c1 int, c2 int, v vector<float, 3>, f1 int, f2 int, primary key ((p1, p2), c1, c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((p1, p2), v, f1, f2) USING 'vector_index'")

def test_create_vector_search_local_index_with_static_filtering_column_fails(cql, test_keyspace, scylla_only, skip_without_tablets):
    """A static column cannot be a filtering column, while clustering key and regular columns can."""
    schema = 'p int, c int, s int static, f int, v vector<float, 3>, PRIMARY KEY (p, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match="static columns are not supported"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}((p), v, s) USING 'vector_index'")
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((p), v, c, f) USING 'vector_index'")

def test_create_vector_search_local_index(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, c1 int, c2 int, v1 vector<float, 3>, v2 vector<float, 3>, f1 int, f2 int, primary key ((p1, p2), c1, c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        # The full partition key
        cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p1, p2), v1, f1, f2) USING 'vector_index'")
        cql.execute(f"DROP INDEX {test_keyspace}.local_idx")

        # The full primary key
        cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p1, p2, c1, c2), v1, f1, f2) USING 'vector_index'")
        cql.execute(f"DROP INDEX {test_keyspace}.local_idx")

        # The first partition key column
        cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p1), v1, f1, f2) USING 'vector_index'")
        cql.execute(f"DROP INDEX {test_keyspace}.local_idx")

        # The not-first partition key column
        cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p2), v2, f1, f2) USING 'vector_index'")
        cql.execute(f"DROP INDEX {test_keyspace}.local_idx")

        # The single partition key column + the single clustering key column
        cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p2, c2), v1, f1, f2) USING 'vector_index'")
        cql.execute(f"DROP INDEX {test_keyspace}.local_idx")

        # The single clustering key column
        cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((c1), v1, f1, f2) USING 'vector_index'")
        cql.execute(f"DROP INDEX {test_keyspace}.local_idx")

        # The single partition key column + the single filtering column
        cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p1, f1), v1, f2) USING 'vector_index'")
        cql.execute(f"DROP INDEX {test_keyspace}.local_idx")

        # The single clustering key column + the single filtering column
        cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((c2, f2), v1, f1) USING 'vector_index'")
        cql.execute(f"DROP INDEX {test_keyspace}.local_idx")

        # The single filtering column
        cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((f1), v1, f2) USING 'vector_index'")
        cql.execute(f"DROP INDEX {test_keyspace}.local_idx")


def test_create_vector_search_local_index_with_filtering_columns_on_nonvector_column(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, c1 int, c2 int, v int, f1 int, f2 int, primary key ((p1, p2), c1, c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match="Vector indexes are only supported on columns of vectors of floats"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}((p1, p2), v, f1, f2) USING 'vector_index'")

def test_create_vector_search_index_with_supported_and_unsupported_filtering_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    supported_columns = ', '.join([f's{idx} {typ}' for idx, typ in enumerate(supported_filtering_types)])
    unsupported_columns = ', '.join([f'u{idx} {typ}' for idx, typ in enumerate(unsupported_filtering_types)])
    schema = f'p int, c int, v vector<float, 3>, {supported_columns}, {unsupported_columns}, stat INT static, primary key (p, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        for idx in range(len(supported_filtering_types)):
            cql.execute(f"CREATE CUSTOM INDEX global_idx ON {table}(v, s{idx}) USING 'vector_index'")
            cql.execute(f"DROP INDEX {test_keyspace}.global_idx")

            cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p), v, s{idx}) USING 'vector_index'")
            cql.execute(f"DROP INDEX {test_keyspace}.local_idx")

            cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((s{idx}), v) USING 'vector_index'")
            cql.execute(f"DROP INDEX {test_keyspace}.local_idx")

        for idx in range(len(unsupported_filtering_types)):
            with pytest.raises(InvalidRequest, match=f"Unsupported vector index filtering column u{idx} type|Secondary indexes are not supported"):
                cql.execute(f"CREATE CUSTOM INDEX global_idx ON {table}(v, u{idx}) USING 'vector_index'")
            with pytest.raises(InvalidRequest, match=f"Unsupported vector index filtering column u{idx} type|Secondary indexes are not supported"):
                cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p), v, u{idx}) USING 'vector_index'")
            with pytest.raises(InvalidRequest, match=f"Unsupported vector index filtering column u{idx} type|Secondary indexes are not supported"):
                cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((u{idx}), v) USING 'vector_index'")

        with pytest.raises(InvalidRequest, match=f"Local vector index definition must contain primary key or regular columns. Redundant column: wrongname|Secondary indexes are not supported"):
            cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p, wrongname), v) USING 'vector_index'")
        with pytest.raises(InvalidRequest, match=f"Local vector index definition must contain primary key or regular columns. Redundant column: stat|Secondary indexes are not supported"):
            cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p, stat), v) USING 'vector_index'")
        with pytest.raises(InvalidRequest, match=f"Duplicate column definition in local vector index: p|Secondary indexes are not supported"):
            cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p, p), v) USING 'vector_index'")

def test_create_vector_search_local_index_with_unsupported_partition_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    for filter_type in unsupported_filtering_types:
        schema = f'p {filter_type}, c int, v vector<float, 3>, f int, primary key (p, c)'
        with pytest.raises(InvalidRequest, match="Unsupported|Invalid"):
            with new_test_table(cql, test_keyspace, schema) as table:
                cql.execute(f"CREATE CUSTOM INDEX ON {table}((p), v, f) USING 'vector_index'")

def test_create_vector_search_index_with_duplicated_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = f'p int, c int, v vector<float, 3>, x int, primary key (p, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match=f"Cannot create secondary index on partition key column p"):
            cql.execute(f"CREATE CUSTOM INDEX global_idx ON {table}(v, p) USING 'vector_index'")
        with pytest.raises(InvalidRequest, match=f"Duplicate column x in index target list"):
            cql.execute(f"CREATE CUSTOM INDEX global_idx ON {table}(v, x, x) USING 'vector_index'")
        with pytest.raises(InvalidRequest, match=f"Cannot create secondary index on partition key column p"):
            cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p), v, p) USING 'vector_index'")
        with pytest.raises(InvalidRequest, match=f"Duplicate column x in index target list"):
            cql.execute(f"CREATE CUSTOM INDEX local_idx ON {table}((p), v, x, x) USING 'vector_index'")

def test_create_vector_search_index_with_bad_options(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises((InvalidRequest, ConfigurationException), match='Unsupported option|not understood by'):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai' WITH OPTIONS = {{'bad_option': 'bad_value'}}")

def test_create_vector_search_index_with_bad_numeric_value(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        def check_bad_option(option, bad_range_vals):
            for val in bad_range_vals:
                with pytest.raises(InvalidRequest, match='out of valid range|cannot be <= 0'):
                    cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai' WITH OPTIONS = {{'{option}': '{val}' }}")
            for val in ['dog', '123dog']:
                with pytest.raises(InvalidRequest, match='not.*integer'):
                    cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai' WITH OPTIONS = {{'{option}': '{val}' }}")

        check_bad_option('maximum_node_connections', ['-1', '513'])
        check_bad_option('construction_beam_width', ['-1', '5000'])
        # search_beam_width is a ScyllaDB-specific option (not in Cassandra SAI).
        if is_scylla(cql):
            check_bad_option('search_beam_width', ['-1', '5000'])

def test_create_vector_search_index_with_bad_similarity_value(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match="Invalid value in option 'similarity_function'|was not recognized"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai' WITH OPTIONS = {{'similarity_function': 'bad_similarity_function'}}")

def test_create_vector_search_index_on_nonfloat_vector_column(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int primary key, v vector<int, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match="Vector indexes are only supported on columns of vectors of floats"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")

# Reproduces SCYLLADB-5157: an equality restriction on a column with a vector
# index picked the index, which has no view to read from, and the query failed
# on an assertion, which aborted the node on 2026.1. With the class name
# in another letter case, the check meant to reject the query was skipped.
# The index serves only ANN queries, so without ALLOW FILTERING the query
# is rejected naming the index, and with it the restriction is filtered.
@pytest.mark.parametrize("custom_class", ["vector_index", "VECTOR_INDEX"])
def test_non_ann_restriction_on_vector_index(cql, test_keyspace, skip_without_tablets, custom_class):
    with new_test_table(cql, test_keyspace, 'p int primary key, v vector<float, 3>') as table:
        index = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index} ON {table}(v) USING '{custom_class}'")
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, [1, 2, 3])")
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (2, [4, 5, 6])")
        message = f"The vector index {index} on column v cannot serve this restriction"
        for restriction in ["v = [1, 2, 3]", "v IN ([1, 2, 3])", "v IN ([1, 2, 3], [7, 8, 9])"]:
            with pytest.raises(InvalidRequest, match=message):
                cql.execute(f"SELECT p FROM {table} WHERE {restriction}")
            assert list(cql.execute(f"SELECT p FROM {table} WHERE {restriction} ALLOW FILTERING")) == [(1,)]

# With a regular index on another restricted column, that index is chosen
# instead of the vector one, and the restriction on the vector indexed
# column is filtered.
def test_non_ann_restriction_on_vector_index_with_indexed_column(cql, test_keyspace, skip_without_tablets):
    with new_test_table(cql, test_keyspace, 'p int primary key, v vector<float, 3>, other int') as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")
        cql.execute(f"CREATE INDEX ON {table}(other)")
        cql.execute(f"INSERT INTO {table} (p, v, other) VALUES (1, [1, 2, 3], 1)")
        cql.execute(f"INSERT INTO {table} (p, v, other) VALUES (2, [4, 5, 6], 1)")
        cql.execute(f"INSERT INTO {table} (p, v, other) VALUES (3, [1, 2, 3], 2)")
        with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
            cql.execute(f"SELECT p FROM {table} WHERE v = [1, 2, 3] AND other = 1")
        assert list(cql.execute(f"SELECT p FROM {table} WHERE v = [1, 2, 3] AND other = 1 ALLOW FILTERING")) == [(1,)]

def test_no_view_for_vector_search_index(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX abc ON {table}(v) USING 'vector_index'")
        result = cql.execute(f"SELECT * FROM system_schema.views WHERE keyspace_name = '{test_keyspace}' AND view_name = 'abc_index'")
        assert len(result.current_rows) == 0, "Vector search index should not create a view in system_schema.views"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX def ON {table}(v)")
        result = cql.execute(f"SELECT * FROM system_schema.views WHERE keyspace_name = '{test_keyspace}' AND view_name = 'def_index'")
        assert len(result.current_rows) == 1, "Regular index should create a view in system_schema.views"
        
@pytest.mark.parametrize("targets, columns", [
    ("v", ["v"]),
    ("v, f1", ["v", "f1"]),
    # The partition key column p is not checked: a primary key column cannot be dropped, with or without an index.
    ("(p, f1), v, f2", ["f1", "v", "f2"]),
])
def test_drop_column_used_by_vector_index_fails(cql, test_keyspace, scylla_only, skip_without_tablets, targets, columns):
    """A column that a vector index uses, as its vector column, a filtering column
    or a column of the partition of a local index, cannot be dropped until the
    index is dropped. Reproduces SCYLLADB-4875."""
    schema = 'p int, c int, v vector<float, 3>, f1 int, f2 int, other int, PRIMARY KEY (p, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}({targets}) USING 'vector_index'")
        for column in columns:
            with pytest.raises(InvalidRequest, match=f"Cannot drop column {column} from base table {table} because it has dependent indexes \\({index_name}\\)"):
                cql.execute(f"ALTER TABLE {table} DROP {column}")
        cql.execute(f"ALTER TABLE {table} DROP other")
        cql.execute(f"DROP INDEX {test_keyspace}.{index_name}")
        for column in columns:
            cql.execute(f"ALTER TABLE {table} DROP {column}")

def test_drop_column_with_two_vector_indexes_names_both(cql, test_keyspace, scylla_only, skip_without_tablets):
    """The error names every index that uses the column. Reproduces SCYLLADB-4875."""
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_names = [unique_name(), unique_name()]
        for index_name in index_names:
            cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}(v) USING 'vector_index'")
        with pytest.raises(InvalidRequest, match="because it has dependent indexes") as e:
            cql.execute(f"ALTER TABLE {table} DROP v")
        for index_name in index_names:
            assert index_name in str(e.value)

def test_rename_filtering_column_of_vector_index_fails(cql, test_keyspace, scylla_only, skip_without_tablets):
    """A clustering column that a vector index filters on cannot be renamed.
    It is the only kind of column that can be both renamed and filtered on."""
    schema = 'p int, c int, v vector<float, 3>, PRIMARY KEY (p, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}(v, c) USING 'vector_index'")
        with pytest.raises(InvalidRequest, match=f"Cannot rename column c because it has dependent secondary indexes \\({index_name}\\)"):
            cql.execute(f"ALTER TABLE {table} RENAME c TO c2")
        cql.execute(f"DROP INDEX {test_keyspace}.{index_name}")
        cql.execute(f"ALTER TABLE {table} RENAME c TO c2")

def test_describe_custom_index(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = 'p int primary key, v1 vector<float, 3>, v2 vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        # Cassandra inserts a space between the table name and parentheses,
        # Scylla doesn't. This difference doesn't matter because both are
        # valid CQL commands.
        # ScyllaDB translates SAI to vector_index, so DESCRIBE shows
        # 'vector_index'; Cassandra shows 'sai'.
        if is_scylla(cql):
            maybe_space = ''
            described_class = 'vector_index'
        else:
            maybe_space = ' '
            described_class = 'sai'

        create_idx_a = f"CREATE INDEX custom ON {table}(v1) USING 'sai'"
        create_idx_b = f"CREATE CUSTOM INDEX custom1 ON {table}(v2) USING 'sai'"

        cql.execute(create_idx_a)
        cql.execute(create_idx_b)

        a_desc = cql.execute(f"DESC INDEX {test_keyspace}.custom").one().create_statement
        b_desc = cql.execute(f"DESC INDEX {test_keyspace}.custom1").one().create_statement

        assert f"CREATE CUSTOM INDEX custom ON {table}{maybe_space}(v1) USING '{described_class}'" in a_desc
        assert f"CREATE CUSTOM INDEX custom1 ON {table}{maybe_space}(v2) USING '{described_class}'" in b_desc

def test_describe_vector_index_with_filtering_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int primary key, v vector<float, 3>, f1 int, f2 int'
    with new_test_table(cql, test_keyspace, schema) as table:
        idx = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {idx} ON {table}(v, f1, f2) USING 'vector_index'")

        desc = cql.execute(f"DESC INDEX {test_keyspace}.{idx}").one().create_statement

        assert f"CREATE CUSTOM INDEX {idx} ON {table}(v, f1, f2) USING 'vector_index'" in desc

def test_describe_vector_index_local(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, c int, v vector<float, 3>, PRIMARY KEY ((p1, p2), c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        idx = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {idx} ON {table}((p1, p2), v) USING 'vector_index'")

        desc = cql.execute(f"DESC INDEX {test_keyspace}.{idx}").one().create_statement

        assert f"CREATE CUSTOM INDEX {idx} ON {table}((p1, p2), v) USING 'vector_index'" in desc

def test_describe_vector_index_local_with_filtering_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, c int, v vector<float, 3>, f1 text, f2 text, PRIMARY KEY ((p1, p2), c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        idx = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {idx} ON {table}((p1, p2), v, f1, f2) USING 'vector_index'")

        desc = cql.execute(f"DESC INDEX {test_keyspace}.{idx}").one().create_statement

        assert f"CREATE CUSTOM INDEX {idx} ON {table}((p1, p2), v, f1, f2) USING 'vector_index'" in desc

def test_describe_vector_index_with_options(cql, test_keyspace, scylla_only, skip_without_tablets):
    """Verify that DESCRIBE INDEX includes user-provided options in the
    WITH OPTIONS clause. System-internal keys (target, class_name,
    index_version) must not appear."""
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        idx = unique_name()
        cql.execute(
            f"CREATE CUSTOM INDEX {idx} ON {table}(v) USING 'vector_index' "
            f"WITH OPTIONS = {{'similarity_function': 'euclidean'}}"
        )
        desc = cql.execute(f"DESC INDEX {test_keyspace}.{idx}").one().create_statement
        assert "'similarity_function': 'euclidean'" in desc
        # System keys must not leak into WITH OPTIONS.
        assert 'class_name' not in desc
        assert 'target' not in desc.split("USING")[1]  # "target" may appear in column names before USING

def test_vector_index_version_on_recreate(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        _, table_name = table.split('.')
        index_version_query = f"SELECT * FROM system_schema.indexes WHERE keyspace_name = '{test_keyspace}' AND table_name = '{table_name}' AND index_name = 'abc'"

        # Create the vector index.
        cql.execute(f"CREATE CUSTOM INDEX abc ON {table}(v) USING 'vector_index'")

        # Fetch the index version (a timeuuid generated at index creation time).
        result = cql.execute(index_version_query)
        assert len(result.current_rows) == 1
        version = result.current_rows[0].options['index_version']

        # Drop and create new index with the same parameters.
        cql.execute(f"DROP INDEX {test_keyspace}.abc")
        cql.execute(f"CREATE CUSTOM INDEX abc ON {table}(v) USING 'vector_index'")

        # Check that the index version changed after recreation.
        result = cql.execute(index_version_query)
        assert len(result.current_rows) == 1
        assert result.current_rows[0].options['index_version'] != version


def test_vector_index_version_unaffected_by_alter(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        _, table_name = table.split('.')
        index_version_query = f"SELECT * FROM system_schema.indexes WHERE keyspace_name = '{test_keyspace}' AND table_name = '{table_name}' AND index_name = 'abc'"

        # Create the vector index.
        cql.execute(f"CREATE CUSTOM INDEX abc ON {table}(v) USING 'vector_index'")

        # Fetch the index version (a timeuuid generated at index creation time).
        result = cql.execute(index_version_query)
        assert len(result.current_rows) == 1
        version = result.current_rows[0].options['index_version']

        # ALTER the base table.
        cql.execute(f"ALTER TABLE {table} ADD v2 vector<float, 3>")

        # Check that the index version is still the same after ALTER.
        result = cql.execute(index_version_query)
        assert len(result.current_rows) == 1
        assert result.current_rows[0].options['index_version'] == version


def test_vector_index_version_fail_given_as_option(cql, test_keyspace, scylla_only):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        # Fail to create vector index with version option given by the user.
        with pytest.raises(InvalidRequest, match="Cannot specify index_version as a CUSTOM option"):
            cql.execute(f"CREATE CUSTOM INDEX abc ON {table}(v) USING 'vector_index' WITH OPTIONS = {{'index_version': '18ad2003-05ea-17d9-1855-0325ac0a755d'}}")

# Test that the "target" option in system_schema.indexes is serialized
# correctly for a vector index on a single vector column. This format is
# critical for backward compatibility, as it's read from disk on startup
# to rebuild indexes. An incompatible change would prevent existing vector
# indexes from being recreated after an upgrade.
# This is also an interface with the vector-store service, which relies on the "target"
# option to identify the target column.
def test_vector_index_target_serialization(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int primary key, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}(v) USING 'vector_index'")

        res = [r for r in cql.execute('select * from system_schema.indexes')
               if r.index_name == index_name]

        assert len(res) == 1
        assert res[0].options['target'] == 'v'

# Test "target" option serialization for vector index with filtering columns.
def test_vector_index_target_serialization_filtering_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int primary key, v vector<float, 3>, f1 int, f2 int'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}(v, f1, f2) USING 'vector_index'")

        res = [r for r in cql.execute('select * from system_schema.indexes')
               if r.index_name == index_name]

        assert len(res) == 1
        assert json.loads(res[0].options['target']) == {"tc": "v", "fc": ["f1", "f2"]}

# Test "target" option serialization for local vector index.
def test_vector_index_target_serialization_local_index(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, c1 int, c2 int, v vector<float, 3>, PRIMARY KEY ((p1, p2), c1, c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}((p1, p2), v) USING 'vector_index'")

        res = [r for r in cql.execute('select * from system_schema.indexes')
               if r.index_name == index_name]

        assert len(res) == 1
        assert json.loads(res[0].options['target']) == {"tc": "v", "pk": ["p1", "p2"]}

# Test "target" option serialization for local vector index with filtering columns.
def test_vector_index_target_serialization_local_index_with_filtering_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, c1 int, c2 int, v vector<float, 3>, f1 text, f2 text, PRIMARY KEY ((p1, p2), c1, c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}((p1, p2), v, f1, f2) USING 'vector_index'")

        res = [r for r in cql.execute('select * from system_schema.indexes')
               if r.index_name == index_name]

        assert len(res) == 1
        assert json.loads(res[0].options['target']) == {"tc": "v", "pk": ["p1", "p2"], "fc": ["f1", "f2"]}

def test_no_duplicate_named_vector_index_on_column(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX idx1 ON {table}(v) USING 'sai'")
        with pytest.raises(InvalidRequest, match=r"already exists"):
            cql.execute(f"CREATE CUSTOM INDEX idx1 ON {table}(v) USING 'sai'")


def test_no_duplicate_unnamed_vector_index_on_column(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")
        with pytest.raises(InvalidRequest, match=r"duplicate of existing index"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")


def test_no_duplicate_unnamed_vector_index_with_if_not_exists(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        ks, cf = table.split(".")
        cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS ON {table}(v) USING 'sai'")
        # Should succeed silently without creating a duplicate
        cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS ON {table}(v) USING 'sai'")
        rows = list(cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name='{ks}' AND table_name='{cf}'"))
        index_names = [row.index_name for row in rows]
        assert len(index_names) == 1


def test_no_duplicate_named_vector_index_with_if_not_exists(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        ks, cf = table.split(".")
        cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS idx1 ON {table}(v) USING 'sai'")
        # Should silently succeed without creating a duplicate
        cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS idx1 ON {table}(v) USING 'sai'")
        rows = list(cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name='{ks}' AND table_name='{cf}'"))
        assert len(rows) == 1
        assert rows[0].index_name == 'idx1'


# Scylla allows creating multiple vector indexes with different names on the same column.
# Cassandra does not - it rejects the second index with "Cannot create more than one storage-attached index on the same column".
def test_multiple_vector_indexes_different_names_on_column(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        ks, cf = table.split(".")
        cql.execute(f"CREATE CUSTOM INDEX idx1 ON {table}(v) USING 'vector_index'")
        cql.execute(f"CREATE CUSTOM INDEX idx2 ON {table}(v) USING 'vector_index'")
        # Both indexes should exist in system_schema.indexes
        rows = list(cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name='{ks}' AND table_name='{cf}'"))
        index_names = {row.index_name for row in rows}
        assert 'idx1' in index_names
        assert 'idx2' in index_names


def test_named_vector_index_after_unnamed_on_same_column(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        ks, cf = table.split(".")
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")
        cql.execute(f"CREATE CUSTOM INDEX idx1 ON {table}(v) USING 'vector_index'")
        rows = list(cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name='{ks}' AND table_name='{cf}'"))
        index_names = {row.index_name for row in rows}
        assert 'idx1' in index_names
        assert len(index_names) == 2


def test_unnamed_vector_index_after_named_on_same_column(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX idx1 ON {table}(v) USING 'sai'")
        with pytest.raises(InvalidRequest, match=r"duplicate of existing index"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")

# Validates fix for issue #26672
def test_two_same_name_indexes_on_different_tables_with_if_not_exists(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        schema = "p int primary key, v vector<float, 3>"
        with new_test_table(cql, test_keyspace, schema) as table2:
            ks, cf1 = table.split(".")
            _, cf2 = table2.split(".")
            cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS ann_index ON {table}(v) USING 'sai'")
            # The query below succeeds although silently does not create a new index.
            # This is because the IF NOT EXISTS check looks for an existing index with the same name
            # within the whole keyspace, not just the same table.
            # Issue: VECTOR-641
            cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS ann_index ON {table2}(v) USING 'sai'")
            rows1 = list(cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name='{ks}' AND table_name='{cf1}'"))
            rows2 = list(cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name='{ks}' AND table_name='{cf2}'"))
            assert len(rows1) == 1
            assert rows1[0].index_name == 'ann_index'
            assert len(rows2) == 0

def test_two_same_name_indexes_on_different_tables(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        schema = "p int primary key, v vector<float, 3>"
        with new_test_table(cql, test_keyspace, schema) as table2:
            cql.execute(f"CREATE CUSTOM INDEX ann_index ON {table}(v) USING 'sai'")
            with pytest.raises(InvalidRequest, match="already exists"):
                cql.execute(f"CREATE CUSTOM INDEX ann_index ON {table2}(v) USING 'sai'")


def test_two_same_name_indexes_on_different_columns_with_if_not_exists(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = "p int primary key, v vector<float, 3>, v2 vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        ks, cf = table.split(".")
        cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS ann_index ON {table}(v) USING 'sai'")
        # The query below succeeds although silently does not create a new index.
        # This is because the IF NOT EXISTS check looks for an existing index with the same name
        # within the table, not just the same column.
        # Issue: VECTOR-641
        cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS ann_index ON {table}(v2) USING 'sai'")
        rows = list(cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name='{ks}' AND table_name='{cf}'"))
        assert len(rows) == 1
        assert rows[0].index_name == 'ann_index'


def test_global_and_local_vector_indexes_on_same_column(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, v vector<float, 3>, PRIMARY KEY ((p1, p2))'
    with new_test_table(cql, test_keyspace, schema) as table:
        # Create global index first, then local — should not raise.
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((p1, p2), v) USING 'sai'")

def test_local_and_global_vector_indexes_on_same_column(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, v vector<float, 3>, PRIMARY KEY ((p1, p2))'
    with new_test_table(cql, test_keyspace, schema) as table:
        # Create local index first, then global — should not raise.
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((p1, p2), v) USING 'sai'")
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")

# A local vector index partitioned by a regular column serves that column only
# within an ANN query, so in an ordinary query a restriction on it is filtered
# as if no index covered the column.
def test_local_vector_index_not_used_for_partition_column_restriction(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int PRIMARY KEY, r int, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((r), v) USING 'vector_index'")
        cql.execute(f"INSERT INTO {table} (p, r, v) VALUES (1, 5, [1, 2, 3])")
        with pytest.raises(InvalidRequest, match="might involve data filtering"):
            cql.execute(f"SELECT p, r FROM {table} WHERE p = 1 AND r = 5")
        assert list(cql.execute(f"SELECT p, r FROM {table} WHERE p = 1 AND r = 5 ALLOW FILTERING")) == [(1, 5)]

# Even with both local and global indexes, creating a second index of the
# same locality on the same column should still be rejected as duplicate.
def test_duplicate_global_vector_index_rejected(cql, test_keyspace, skip_on_scylla_vnodes):
    schema = 'p1 int, p2 int, v vector<float, 3>, PRIMARY KEY ((p1, p2))'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")
        with pytest.raises(InvalidRequest, match="duplicate"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")

def test_duplicate_local_vector_index_rejected(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, v vector<float, 3>, PRIMARY KEY ((p1, p2))'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((p1, p2), v) USING 'sai'")
        with pytest.raises(InvalidRequest, match="duplicate"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}((p1, p2), v) USING 'sai'")

def test_duplicate_local_vector_index_if_not_exists(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, v vector<float, 3>, PRIMARY KEY ((p1, p2))'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((p1, p2), v) USING 'sai'")
        cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS ON {table}((p1, p2), v) USING 'sai'")
        # Verify that only one index exists — the IF NOT EXISTS should not create a duplicate.
        ks, cf = table.split(".")
        indexes = list(cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name = '{ks}' AND table_name = '{cf}'"))
        assert len(indexes) == 1

# IF NOT EXISTS with a different locality than the existing index should
# create the second index, not silently skip it.
def test_global_then_local_vector_index_if_not_exists(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p1 int, p2 int, v vector<float, 3>, PRIMARY KEY ((p1, p2))'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")
        cql.execute(f"CREATE CUSTOM INDEX IF NOT EXISTS ON {table}((p1, p2), v) USING 'sai'")
        # Verify both indexes exist.
        indexes = list(cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name = '{test_keyspace}' AND table_name = '{table.split('.')[1]}'"))
        assert len(indexes) == 2


###############################################################################
# SAI (StorageAttachedIndex) compatibility tests
#
# Cassandra SAI is accepted by ScyllaDB for vector columns and translated
# to the native 'vector_index'.  These tests validate all accepted SAI
# class name variants and that non-vector SAI targets are properly rejected.
###############################################################################


def test_sai_vector_index_with_similarity_function(cql, test_keyspace, skip_on_scylla_vnodes):
    """SAI vector index should accept the similarity_function option
    (supported on both ScyllaDB and Cassandra)."""
    schema = 'p int PRIMARY KEY, v vector<float, 3>'
    for func in ['cosine', 'euclidean', 'dot_product']:
        with new_test_table(cql, test_keyspace, schema) as table:
            cql.execute(
                f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai' "
                f"WITH OPTIONS = {{'similarity_function': '{func}'}}"
            )


def test_sai_vector_index_if_not_exists(cql, test_keyspace, skip_on_scylla_vnodes):
    """IF NOT EXISTS should work with SAI class name."""
    schema = 'p int PRIMARY KEY, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        idx = unique_name()
        cql.execute(
            f"CREATE CUSTOM INDEX IF NOT EXISTS {idx} ON {table}(v) USING 'sai'"
        )
        # Creating the same index again with IF NOT EXISTS should not fail
        cql.execute(
            f"CREATE CUSTOM INDEX IF NOT EXISTS {idx} ON {table}(v) USING 'sai'"
        )


def test_sai_fully_qualified_class_name(cql, test_keyspace, skip_on_scylla_vnodes):
    """The fully qualified Cassandra SAI class name should be accepted."""
    schema = 'p int PRIMARY KEY, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(
            f"CREATE CUSTOM INDEX ON {table}(v) "
            f"USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'"
        )


def test_sai_short_class_name(cql, test_keyspace, skip_on_scylla_vnodes):
    """The short class name 'StorageAttachedIndex' should also be accepted."""
    schema = 'p int PRIMARY KEY, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'StorageAttachedIndex'")


def test_sai_short_class_uppercase_name(cql, test_keyspace, skip_on_scylla_vnodes):
    """The short class name 'StorageAttachedIndex' should also be accepted."""
    schema = 'p int PRIMARY KEY, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'SAI'")


def test_sai_short_class_name_case_insensitive(cql, test_keyspace, skip_on_scylla_vnodes):
    """Short SAI class name matching should be case-insensitive."""
    schema = 'p int PRIMARY KEY, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(
            f"CREATE CUSTOM INDEX ON {table}(v) "
            f"USING 'STORAGEATTACHEDINDEX'"
        )


def test_sai_fqn_requires_exact_case(cql, test_keyspace, skip_on_scylla_vnodes):
    """The fully qualified SAI class name requires exact casing.
    Only 'org.apache.cassandra.index.sai.StorageAttachedIndex' is accepted."""
    schema = 'p int PRIMARY KEY, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises((InvalidRequest, ConfigurationException), match=r"Non-supported custom class|Unable to find"):
            cql.execute(
                f"CREATE CUSTOM INDEX ON {table}(v) "
                f"USING 'org.apache.cassandra.index.sai.STORAGEATTACHEDINDEX'"
            )


def test_sai_local_index_with_vector_column(cql, test_keyspace, scylla_only, skip_without_tablets):
    """SAI with a multi-column (local index) target like ((p), v) should
    succeed — vector_index supports local indexes.
    Cassandra SAI does not support this multi-column syntax."""
    schema = 'p int, q int, v vector<float, 3>, PRIMARY KEY (p, q)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((p), v) USING 'sai'")


# --- SAI on non-vector columns: rejected by ScyllaDB, accepted by Cassandra ---
#
# Cassandra SAI natively supports indexing regular and collection columns.
# ScyllaDB only accepts SAI for vector columns and rejects non-vector targets
# with an explicit error.  These tests validate the ScyllaDB rejection; they
# would pass on Cassandra but are expected to fail on ScyllaDB (scylla_only).


def test_sai_on_regular_column_rejected(cql, test_keyspace, scylla_only):
    """SAI on a regular (non-vector) column is rejected by ScyllaDB.
    On Cassandra this would succeed since SAI supports arbitrary columns."""
    schema = 'p int PRIMARY KEY, x text'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match='SAI.*only supported on vector columns'):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(x) USING 'sai'")


def test_sai_entries_on_map_rejected_without_flag(cql, test_keyspace, scylla_only):
    """Without enable_cassio_compatibility, SAI ENTRIES on map is rejected
    with a helpful message suggesting to enable the flag."""
    schema = 'p int PRIMARY KEY, m map<text, text>'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match='enable_cassio_compatibility'):
            cql.execute(
                f"CREATE CUSTOM INDEX ON {table}(ENTRIES(m)) USING 'sai'"
            )


def test_sai_entries_on_map_creates_regular_index(cql, test_keyspace, scylla_only):
    """SAI ENTRIES index on a MAP column (CassIO metadata pattern) is rewritten
    to a regular secondary index on ScyllaDB with a compatibility warning."""
    schema = 'p int PRIMARY KEY, metadata_s map<text, text>'
    with config_value_context(cql, 'enable_cassio_compatibility', 'true'):
        with new_test_table(cql, test_keyspace, schema) as table:
            idx = unique_name()
            result = cql.execute(
                f"CREATE CUSTOM INDEX {idx} ON {table}(ENTRIES(metadata_s)) "
                f"USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'"
            )
            # Verify a compatibility warning was returned.
            warnings = result.response_future.warnings
            assert warnings is not None
            warning_text = '\n'.join(warnings)
            assert 'SAI' in warning_text
            assert 'regular secondary index' in warning_text
            # Verify the index was actually created.
            ks, tbl = table.split('.')
            rows = list(cql.execute(
                "SELECT index_name FROM system_schema.indexes "
                "WHERE keyspace_name = %s AND table_name = %s AND index_name = %s",
                (ks.replace('"', ''), tbl.replace('"', ''), idx)
            ))
            assert len(rows) == 1


def test_sai_entries_on_map_short_name(cql, test_keyspace, scylla_only):
    """Same as above but using the short 'sai' class name alias."""
    schema = 'p int PRIMARY KEY, m map<text, text>'
    with config_value_context(cql, 'enable_cassio_compatibility', 'true'):
        with new_test_table(cql, test_keyspace, schema) as table:
            result = cql.execute(
                f"CREATE CUSTOM INDEX ON {table}(ENTRIES(m)) USING 'sai'"
            )
            warnings = result.response_future.warnings
            assert warnings is not None
            assert any('SAI' in w for w in warnings)


def test_sai_entries_on_map_with_options_rejected(cql, test_keyspace, scylla_only):
    """SAI ENTRIES on map with WITH OPTIONS should be rejected — regular secondary
    indexes do not support custom options and CassIO never passes them."""
    schema = 'p int PRIMARY KEY, m map<text, text>'
    with config_value_context(cql, 'enable_cassio_compatibility', 'true'):
        with new_test_table(cql, test_keyspace, schema) as table:
            # Non-empty options
            with pytest.raises(InvalidRequest, match='cannot be rewritten.*WITH OPTIONS'):
                cql.execute(
                    f"CREATE CUSTOM INDEX ON {table}(ENTRIES(m)) "
                    f"USING 'sai' WITH OPTIONS = {{'some_option': 'value'}}"
                )
            # Empty options map — still rejected because OPTIONS property is present
            with pytest.raises(InvalidRequest, match='cannot be rewritten.*WITH OPTIONS'):
                cql.execute(
                    f"CREATE CUSTOM INDEX ON {table}(ENTRIES(m)) "
                    f"USING 'sai' WITH OPTIONS = {{}}"
                )


# Like the other tests here which create a vector index, this test needs
# tablets: Scylla requires a vector index's base table to use tablets - its
# vector search is not supported on vnodes (see docs/dev/vector_search.md).
def test_cassio_setup_mode_sync_simulation(cql, test_keyspace, skip_without_tablets):
    """Replay the exact DDL sequence that CassIO runs during SetupMode.SYNC
    for LangChain vector stores (SCYLLADB-2113). This validates end-to-end
    that the SAI rewrite allows the full CassIO setup flow to succeed."""
    # CassIO creates a table with metadata_s MAP<TEXT,TEXT> and a vector column,
    # then creates: (1) SAI index on vector, (2) SAI ENTRIES index on metadata_s.
    schema = (
        'row_id TEXT PRIMARY KEY, '
        'body_blob TEXT, '
        'attributes_blob TEXT, '
        'metadata_s map<text, text>, '
        'vector vector<float, 384>'
    )
    with config_value_context(cql, 'enable_cassio_compatibility', 'true'):
        with new_test_table(cql, test_keyspace, schema) as table:
            # (1) CassIO vector SAI index — rewritten to vector_index
            cql.execute(
                f"CREATE CUSTOM INDEX IF NOT EXISTS ON {table}(vector) "
                f"USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' "
                f"WITH OPTIONS = {{'similarity_function': 'cosine'}}"
            )
            # (2) CassIO metadata SAI ENTRIES index — rewritten to regular index
            idx_name = unique_name()
            result = cql.execute(
                f"CREATE CUSTOM INDEX IF NOT EXISTS {idx_name} ON {table}"
                f"(ENTRIES(metadata_s)) "
                f"USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'"
            )
            # Verify warning about SAI rewrite
            warnings = result.response_future.warnings
            assert warnings is not None
            assert any('SAI' in w and 'regular secondary index' in w for w in warnings)
            # Verify both indexes exist in schema
            ks, tbl = table.split('.')
            ks = ks.replace('"', '')
            tbl = tbl.replace('"', '')
            rows = list(cql.execute(
                "SELECT index_name FROM system_schema.indexes "
                "WHERE keyspace_name = %s AND table_name = %s",
                (ks, tbl)
            ))
            assert len(rows) == 2, f"Expected 2 indexes, got {len(rows)}: {rows}"


def test_sai_on_nonexistent_column(cql, test_keyspace, skip_on_scylla_vnodes):
    """SAI on a non-existent column should fail with an appropriate error."""
    schema = 'p int PRIMARY KEY, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match='No column definition found|Undefined column name|SAI.*only supported on vector columns'):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(nonexistent) USING 'sai'")


def test_sai_vector_index_with_source_model(cql, test_keyspace, scylla_only, skip_without_tablets):
    """The source_model option (used by Cassandra client libraries like CassIO
    to tag the embedding model) is rejected by Cassandra SAI as an unrecognized
    property. ScyllaDB accepts and preserves it in DESCRIBE output for
    compatibility with those libraries."""
    schema = 'p int PRIMARY KEY, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        idx = unique_name()
        cql.execute(
            f"CREATE CUSTOM INDEX {idx} ON {table}(v) USING 'sai' "
            f"WITH OPTIONS = {{'similarity_function': 'COSINE', "
            f"'source_model': 'ada002'}}"
        )
        desc = cql.execute(f"DESC INDEX {test_keyspace}.{idx}").one().create_statement
        # ScyllaDB preserves all user-provided options in DESCRIBE output.
        assert "'source_model': 'ada002'" in desc
        assert "'similarity_function'" in desc


###############################################################################
# Tests for CDC with vector indexes
#
# The following tests verify that the constraints between Vector Search
# and CDC settings are properly enforced.
#
# If a vector index is created, CDC may only be enabled with options meeting
# the Vector Search requirements:
#   - CDC's TTL must be at least 24 hours (86400 seconds) OR set to 0 (infinite).
#   - CDC's delta mode must be set to 'full' or CDC's postimage must be enabled.
#
# We test that:
#   * Enabling CDC with default or valid options succeeds.
#   * Enabling CDC with invalid TTL (< 24h) or invalid delta and postimage
#     disabled is rejected.
#   * Preimage options can be freely toggled.
#   * Disabling CDC is not allowed when a vector index already exists.
#
# We also verify that creating a vector index is forbidden if CDC is enabled
# but uses invalid options, and allowed when CDC is either not enabled or
# configured to satisfy the minimal Vector Search requirements.
###############################################################################


VS_TTL_SECONDS = 86400  # 24 hours


def alter_cdc(cql, table, options):
    try:
        cql.execute(f"ALTER TABLE {table} WITH cdc = {options}")
    except InvalidRequest as e:
        with pytest.raises(InvalidRequest, match="CDC log must meet the minimal requirements"):
            raise e
        return False
    return True


def create_index(cql, test_keyspace, table, column):
    idx_name = f"{column}_idx_{unique_name()}"
    query = f"CREATE INDEX {idx_name} ON {table} ({column}) USING 'vector_index'"
    try:
        cql.execute(query)
    except InvalidRequest as e:
        with pytest.raises(InvalidRequest, match="CDC log must meet the minimal requirements"):
            raise e
        return False
    cql.execute(f"DROP INDEX {test_keyspace}.{idx_name}")
    return True


def test_try_create_cdc_with_vector_search_enabled(scylla_only, cql, test_keyspace, skip_without_tablets):
    schema = "pk int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        # The vector index requires CDC to be enabled with specific options:
        # - TTL must be at least 24 hours (86400 seconds)
        # - delta mode must be set to 'full' or postimage must be enabled.

        # Enable Vector Search by creating a vector index.
        cql.execute(f"CREATE INDEX v_idx ON {table} (v) USING 'vector_index'")

        # Allow creating CDC log table with default options.
        assert alter_cdc(cql, table, {'enabled': True})

        # Disallow changing CDC's TTL to less than 24 hours.
        assert not alter_cdc(cql, table, {'enabled': True, 'ttl': 1})
        assert alter_cdc(cql, table, {'enabled': True, 'ttl': 86400})

        # Allow changing CDC's TTL to 0 (infinite).
        assert alter_cdc(cql, table, {'enabled': True, 'ttl': 0})

        # Disallow changing CDC's delta to 'keys' if postimage is disabled.
        assert not alter_cdc(cql, table, {'enabled': True, 'delta': 'keys'})
        assert alter_cdc(cql, table, {'enabled': True, 'delta': 'full'})

        # Allow creating CDC with postimage enabled instead of delta set to 'full'.
        assert alter_cdc(cql, table, {'enabled': True, 'postimage': True, 'delta': 'keys'})

        # Allow changing CDC's preimage and enabling postimage freely.
        assert alter_cdc(cql, table, {'enabled': True, 'preimage': True})
        assert alter_cdc(cql, table, {'enabled': True, 'preimage': False})
        assert alter_cdc(cql, table, {'enabled': True, 'postimage': True})
        assert alter_cdc(cql, table, {'enabled': True, 'preimage': True, 'postimage': True})

        # Disallow changing CDC's postimage to false when delta is 'keys'.
        assert not alter_cdc(cql, table, {'enabled': True, 'delta': 'keys', 'postimage': False})


def test_try_disable_cdc_with_vector_search_enabled(scylla_only, cql, test_keyspace, skip_without_tablets):
    schema = "pk int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        # Enable Vector Search by creating a vector index.
        cql.execute(f"CREATE INDEX v_idx ON {table} (v) USING 'vector_index'")

        # Disallow disabling CDC when Vector Search is enabled.
        with pytest.raises(InvalidRequest, match="Cannot disable CDC when Vector Search is enabled on the table"):
            cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': False}}")


def test_try_enable_vector_search_with_cdc_enabled(scylla_only, cql, test_keyspace, skip_without_tablets):
    schema = "pk int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        # The vector index requires CDC to be enabled with specific options:
        # - TTL must be at least 24 hours (86400 seconds)
        # - delta mode must be set to 'full' or postimage must be enabled.

        # Disallow creating the vector index when CDC's TTL is less than 24h.
        assert alter_cdc(cql, table, {'enabled': True, 'ttl': 1})
        assert not create_index(cql, test_keyspace, table, "v")

        # Allow creating the vector index when CDC's TTL is 0 (infinite).
        assert alter_cdc(cql, table, {'enabled': True, 'ttl': 0})
        assert create_index(cql, test_keyspace, table, "v")

        # Disallow creating the vector index when CDC's delta is set to 'keys'.
        assert alter_cdc(cql, table, {'enabled': True, 'delta': 'keys'})
        assert not create_index(cql, test_keyspace, table, "v")

        # Allow creating the vector index when CDC's postimage is enabled instead of delta set to 'full'.
        assert alter_cdc(cql, table, {'enabled': True, 'delta': 'keys', 'postimage': True})
        assert create_index(cql, test_keyspace, table, "v")

        # Allow creating the vector index when CDC's options fulfill the minimal requirements of Vector Search.
        assert alter_cdc(cql, table, {'enabled': True, 'ttl': 172800, 'delta': 'full', 'preimage': True, 'postimage': True})
        assert create_index(cql, test_keyspace, table, "v")


# Verify that if CDC was first enabled and then disabled, creating a vector
# index is still allowed. A disabled CDC is treated the same as a table that
# never had CDC enabled: the vector index auto-enables CDC in both cases.
# Reproduces SCYLLADB-2005.
def test_vector_search_after_enable_then_disable_cdc(scylla_only, cql, test_keyspace, skip_without_tablets):
    schema = "pk int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        # Enable CDC, then disable it again.
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': True}}")
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': False}}")
        # Sanity check: check that it is allowed to enable CDC again after
        # disabling it. And then disable it back again ;-)
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': True}}")
        cql.execute(f"ALTER TABLE {table} WITH cdc = {{'enabled': False}}")
        # CDC is now off. Creating a vector index should succeed - it will
        # auto-enable CDC just as it would on a table that never had CDC set.
        cql.execute(f"CREATE INDEX v_idx ON {table} (v) USING 'vector_index'")

# When a vector index is created on a table, writes to it should appear in the
# CDC log, even though CDC was never explicitly enabled. This should be true
# both for regular writes and writes using LWT.
# This is a regression test for SCYLLADB-1342, where LWT writes forgot to update
# the CDC log.
def test_vector_index_writes_appear_in_cdc_log(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        _, table_name = table.split('.')
        cdc_log_table = f"{test_keyspace}.{table_name}_scylla_cdc_log"

        # Creating a vector index auto-enables CDC on the table.
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")

        # Confirm that traditional CDC was *not* enabled, but the CDC log
        # table was created (SELECT from it generates no error).
        cdc_opts = cql.execute(f"SELECT cdc FROM system_schema.scylla_tables WHERE keyspace_name = '{test_keyspace}' AND table_name = '{table_name}'").one().cdc
        assert not cdc_opts or cdc_opts.get('enabled') != 'true'
        cql.execute(f"SELECT * FROM {cdc_log_table}")

        # A regular write should appear in the CDC log
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, [1.0, 2.0, 3.0])")
        rows_after_regular = list(cql.execute(f"SELECT * FROM {cdc_log_table}"))
        assert len(rows_after_regular) > 0

        # A successful LWT write should appear in the CDC log (reproduces
        # SCYLLADB-1342)
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (2, [4.0, 5.0, 6.0]) IF NOT EXISTS")
        rows_after_lwt = list(cql.execute(f"SELECT * FROM {cdc_log_table} ALLOW FILTERING"))
        assert len(rows_after_lwt) > len(rows_after_regular)

        # An unsuccessful LWT write should not appear in the CDC log.
        # p=2 already exists, so this IF NOT EXISTS will not be applied.
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (2, [7.0, 8.0, 9.0]) IF NOT EXISTS")
        rows_after_failed_lwt = list(cql.execute(f"SELECT * FROM {cdc_log_table} ALLOW FILTERING"))
        assert len(rows_after_failed_lwt) == len(rows_after_lwt)

        # Above we tested sucessful LWT writes using INSERT. Verify the same
        # also for UPDATE and DELETE.
        # A successful LWT UPDATE (p=1 exists) should appear in the CDC log.
        cql.execute(f"UPDATE {table} SET v = [0.1, 0.2, 0.3] WHERE p = 1 IF EXISTS")
        rows_after_lwt_update = list(cql.execute(f"SELECT * FROM {cdc_log_table} ALLOW FILTERING"))
        assert len(rows_after_lwt_update) > len(rows_after_failed_lwt)

        # A successful LWT DELETE (p=2 exists) should appear in the CDC log.
        cql.execute(f"DELETE FROM {table} WHERE p = 2 IF EXISTS")
        rows_after_lwt_delete = list(cql.execute(f"SELECT * FROM {cdc_log_table} ALLOW FILTERING"))
        assert len(rows_after_lwt_delete) > len(rows_after_lwt_update)


# Validates fix for VECTOR-374: ANN query with PK restriction used to be
# rejected even though the restriction is on a partition-key column.
def test_ann_query_with_pk_restriction(cql, test_keyspace, skip_without_tablets):
    schema = 'p int primary key, q int, v vector<float, 3>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")

# Test that vector index creation is rejected when the primary key has
# more than 255 columns, which is the limit of the vector-store InvariantKey
# (VECTOR-553).
def test_create_vector_index_rejects_too_many_partition_key_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    pk_cols = ', '.join([f'p{i} int' for i in range(256)])
    pk_names = ', '.join([f'p{i}' for i in range(256)])
    schema = f'{pk_cols}, v vector<float, 3>, PRIMARY KEY (({pk_names}))'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match="Vector index requires at most 255 primary key columns"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")

def test_create_vector_index_rejects_too_many_pk_and_ck_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    pk_cols = ', '.join([f'p{i} int' for i in range(128)])
    pk_names = ', '.join([f'p{i}' for i in range(128)])
    ck_cols = ', '.join([f'c{i} int' for i in range(128)])
    ck_names = ', '.join([f'c{i}' for i in range(128)])
    schema = f'{pk_cols}, {ck_cols}, v vector<float, 3>, PRIMARY KEY (({pk_names}), {ck_names})'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match="Vector index requires at most 255 primary key columns"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")

def test_create_vector_index_accepts_255_key_columns(cql, test_keyspace, scylla_only, skip_without_tablets):
    pk_cols = ', '.join([f'p{i} int' for i in range(255)])
    pk_names = ', '.join([f'p{i}' for i in range(255)])
    schema = f'{pk_cols}, v vector<float, 3>, PRIMARY KEY (({pk_names}))'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")

# Tests for vector_index-specific CREATE INDEX options: quantization, oversampling, rescoring.
# All tests use scylla_only because these options are ScyllaDB-specific.
def test_vector_index_option_quantization_validation(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int primary key, v vector<float, 2>'
    with new_test_table(cql, test_keyspace, schema) as table:
        for quantization in ['f32', 'f16', 'bf16', 'i8', 'b1', 'F32', 'F16', 'BF16', 'I8', 'B1']:
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index' WITH OPTIONS = {{'quantization': '{quantization}'}}")
        with pytest.raises(InvalidRequest, match="Invalid value in option 'quantization' for vector index"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index' WITH OPTIONS = {{'quantization': 'invalid_value'}}")

def test_vector_index_option_oversampling_validation(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int primary key, v vector<float, 2>'
    with new_test_table(cql, test_keyspace, schema) as table:
        for factor in ['1.0', '50.5', '100.0', '10', '1e1', '1000000e-4', '0x10', '  9  ']:
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index' WITH OPTIONS = {{'oversampling': {factor}}}")
        for factor in ['0.9', '100.1', '0', '-5', "'abc'", "'   '", "NaN", "INFINITY"]:
            with pytest.raises(InvalidRequest, match="Invalid value in option 'oversampling' for vector index"):
                cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index' WITH OPTIONS = {{'oversampling': {factor}}}")

def test_vector_index_option_rescoring_validation(cql, test_keyspace, scylla_only, skip_without_tablets):
    schema = 'p int primary key, v vector<float, 2>'
    with new_test_table(cql, test_keyspace, schema) as table:
        for rescoring in ['true', 'false', 'True', 'False', 'TRUE', 'FALSE']:
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index' WITH OPTIONS = {{'rescoring': '{rescoring}'}}")
        for rescoring in ['invalid_value', '0', '1', ' true', 'false ']:
            with pytest.raises(InvalidRequest, match="Invalid value in option 'rescoring' for vector index"):
                cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index' WITH OPTIONS = {{'rescoring': '{rescoring}'}}")

# Reproduces VECTOR-1048: after a table is dropped and re-created with the
# same name, the vector store may check the new table's vector index against
# the dropped table's schema, which it still has cached. If the old schema
# isn't supported by the vector store - here, it has a vector clustering key
# (VECTOR-687) - the new index is skipped, and never retried, so it is never
# served. This test needs a vector store (test/cqlpy/run --vs), and
# deliberately re-creates a table with the same name.
# The bug depends on a race inside the vector store - whether its driver
# refreshes the cached schema before the vector store looks at the new
# index - which the test cannot control, so the test doesn't always fail
# (it failed in 4 of 5 runs). So the xfail is not strict.
@pytest.mark.xfail(reason="VECTOR-1048", strict=False)
def test_vector_index_on_recreated_table(cql, test_keyspace, skip_on_scylla_vnodes, needs_vector_store):
    table = test_keyspace + "." + unique_name()
    cql.execute(f"CREATE TABLE {table} (pk int, ck vector<float, 2>, PRIMARY KEY (pk, ck))")
    try:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(ck) USING 'sai'")
        # Wait until the vector store has seen the first table: It lists all
        # indexes whenever the schema changes, so once it serves an index
        # created after ours, it has also seen ours.
        with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v vector<float, 2>") as other_table:
            cql.execute(f"CREATE CUSTOM INDEX ON {other_table}(v) USING 'sai'")
            wait_for_vector_index(cql, test_keyspace, other_table.split('.')[1] + '_v_idx')
    finally:
        cql.execute(f"DROP TABLE {table}")
    cql.execute(f"CREATE TABLE {table} (pk int, ck int, v vector<float, 2>, PRIMARY KEY (pk, ck))")
    try:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")
        cql.execute(f"INSERT INTO {table} (pk, ck, v) VALUES (1, 2, [1.0, 2.0])")
        wait_for_vector_index(cql, test_keyspace, table.split('.')[1] + '_v_idx', 1)
        assert list(cql.execute(f"SELECT pk, ck FROM {table} ORDER BY v ANN OF [1.0, 2.0] LIMIT 1")) == [(1, 2)]
    finally:
        cql.execute(f"DROP TABLE {table}")

# Reproduces VECTOR-1051: An ANN search restricted to one partition, with
# ALLOW FILTERING, on a global vector index, may silently miss the
# partition's rows - even return no rows at all for a partition which has
# a row. The vector store applies the restriction as a filter during the
# approximate graph search, which may end before it finds the few vectors
# which pass such a selective filter. In this test, each of 500 partitions
# has one row, and searching each partition should find its row. This test
# needs a vector store (test/cqlpy/run --vs).
# Each search misses with only a small probability, so the test doesn't
# always fail (it failed in 7 of 8 runs), and the xfail is not strict.
@pytest.mark.xfail(reason="VECTOR-1051", strict=False)
def test_vector_search_restricted_to_partition(cql, test_keyspace, skip_on_scylla_vnodes, needs_vector_store):
    rand = random.Random(1)
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v vector<float, 50>") as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'sai'")
        n = 500
        insert = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
        for pk in range(n):
            cql.execute(insert, [pk, [rand.uniform(-1, 1) for _ in range(50)]])
        wait_for_vector_index(cql, test_keyspace, table.split('.')[1] + '_v_idx', n)
        search = cql.prepare(f"SELECT pk FROM {table} WHERE pk = ? ORDER BY v ANN OF ? LIMIT 10 ALLOW FILTERING")
        missed = [pk for pk in range(n)
                  if list(cql.execute(search, [pk, [rand.uniform(-1, 1) for _ in range(50)]])) != [(pk,)]]
        assert not missed, f"{len(missed)} of {n} searches missed their partition's row"
