# Copyright 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests involving the "vector" column type.

import pytest
from .util import new_test_table, is_scylla, unique_name
from . import nodetool
from cassandra.protocol import InvalidRequest, SyntaxException


def test_vector_of_set_using_arguments_binding(cql, test_keyspace):
    """
    Tests that inserting and reading a vector of sets using argument binding
    succeeds.

    This test reproduces a problem where deserializing a value of a
    vector of sets incorrectly throws std::bad_cast exception.

    See issue #26704.
    """
    with new_test_table(cql, test_keyspace, "p int primary key, v vector<set<int>,2>") as table:
        prepared = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        value_to_insert = [{1, 2, 3}, {4, 5, 6}]

        cql.execute(prepared, [0, value_to_insert])
        row = cql.execute(f"SELECT v FROM {table}").one()

        assert row is not None
        assert row.v == value_to_insert


# This is an artificial limit set to the value matching the OpenSearch implementation of Vector Search.
# Cassandra itself does not have a hard limit on the dimension of vectors, except mentioning 2^13 as a recommended maximum in the documentation.
# Instead, we test with Java's Integer.MAX_VALUE (2^31 - 1).
@pytest.fixture(scope="module")
def MAX_VECTOR_DIMENSION(cql):
    return 16000 if is_scylla(cql) else 2**31 - 1


def test_vector_dimension_upper_bound_is_allowed(cql, test_keyspace, MAX_VECTOR_DIMENSION):
    with new_test_table(cql, test_keyspace, f"pk int primary key, v vector<float, {MAX_VECTOR_DIMENSION}>"):
        pass


def test_vector_dimension_above_upper_bound_is_rejected(cql, test_keyspace, MAX_VECTOR_DIMENSION):
    with pytest.raises(InvalidRequest, match=f"Vectors must have a dimension less than or equal to {MAX_VECTOR_DIMENSION}") if is_scylla(cql) else pytest.raises(SyntaxException, match="NumberFormatException"):
        with new_test_table(cql, test_keyspace, f"pk int primary key, v vector<float, {MAX_VECTOR_DIMENSION + 1}>"):
            pass


def test_vector_dimension_zero_is_rejected(cql, test_keyspace):
    with pytest.raises(InvalidRequest, match="Vectors must have a dimension greater than 0" if is_scylla(cql) else "vectors may only have positive dimensions"):
        with new_test_table(cql, test_keyspace, "pk int primary key, v vector<float, 0>"):
            pass


def test_vector_dimension_negative_is_rejected(cql, test_keyspace):
    with pytest.raises(InvalidRequest, match="Vectors must have a dimension greater than 0" if is_scylla(cql) else "vectors may only have positive dimensions"):
        with new_test_table(cql, test_keyspace, "pk int primary key, v vector<float, -18>"):
            pass


@pytest.mark.parametrize("invalid_dimension", ["dog", "123x", "1.5"])
def test_vector_dimension_non_integer_is_rejected(cql, test_keyspace, invalid_dimension):
    with pytest.raises(SyntaxException):
        with new_test_table(cql, test_keyspace, f"pk int primary key, v vector<float, {invalid_dimension}>"):
            pass

# When a column is dropped, its type is recorded with its user types replaced
# by tuples, so the user type can later be dropped. Reproduces SCYLLADB-5423,
# where a dropped vector of a user type was recorded with the user type's
# name. So after the user type was dropped, the next schema change of the
# table failed to parse the recorded type - which stopped group 0, so every
# later schema change, of any table, failed too.
def test_drop_type_used_by_dropped_vector_column(cql, test_keyspace):
    udt = f'{test_keyspace}.{unique_name()}'
    cql.execute(f'CREATE TYPE {udt} (a int, b text)')
    try:
        with new_test_table(cql, test_keyspace, f'p int PRIMARY KEY, v vector<frozen<{udt}>, 2>') as table:
            cql.execute(f'ALTER TABLE {table} DROP v')
            cql.execute(f'DROP TYPE {udt}')
            cql.execute(f'ALTER TABLE {table} ADD z int')
            cql.execute(f'INSERT INTO {table} (p, z) VALUES (1, 2)')
            assert list(cql.execute(f'SELECT p, z FROM {table}')) == [(1, 2)]
    finally:
        cql.execute(f'DROP TYPE IF EXISTS {udt}')

# Bind the given already-serialized values. The Python driver itself cannot
# send an empty value for a type like int.
def execute_with_raw_values(cql, stmt, values):
    bound = cql.prepare(stmt).bind([None] * len(values))
    bound.values = values
    cql.execute(bound)


# An empty element makes a vector of fixed-length elements too short, and flushing
# such a vector wrote an unreadable sstable. Reproduces SCYLLADB-7629.
@pytest.mark.parametrize("element_type,good,empty", [
    ("int", "1", "blobasint(0x)"),
    ("bigint", "1", "blobasbigint(0x)"),
    ("float", "1", "blobasfloat(0x)"),
    ("double", "1", "blobasdouble(0x)"),
    ("boolean", "true", "blobasboolean(0x)"),
    ("timestamp", "'2020-01-01'", "''"),
    ("uuid", "50554d6e-29bb-11e5-b345-feff819cdc9f", "blobasuuid(0x)"),
    ("frozen<vector<int, 2>>", "[1, 2]", "[1, blobasint(0x)]"),
])
def test_vector_empty_fixed_length_element_is_rejected(cql, test_keyspace, element_type, good, empty):
    with new_test_table(cql, test_keyspace, f"p int primary key, v vector<{element_type}, 2>") as table:
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (0, [{good}, {good}])")
        for vector in [f"[{good}, {empty}]", f"[{empty}, {good}]", f"[{empty}, {empty}]"]:
            with pytest.raises(InvalidRequest, match="(?i)empty|null"):
                cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, {vector})")
        assert [(0,)] == list(cql.execute(f"SELECT p FROM {table}"))


# Like the previous test, but the empty element is a bound value.
# Reproduces SCYLLADB-7629.
def test_vector_empty_fixed_length_bound_element_is_rejected(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, v vector<int, 2>") as table:
        stmt = f"INSERT INTO {table} (p, v) VALUES (1, [1, ?])"
        with pytest.raises(InvalidRequest, match="(?i)empty|null"):
            execute_with_raw_values(cql, stmt, [b""])
        execute_with_raw_values(cql, stmt, [b"\0\0\0\2"])
        assert [([1, 2],)] == list(cql.execute(f"SELECT v FROM {table}"))


# Like the previous tests, but the empty element comes from INSERT JSON, where
# an empty string is accepted as an empty float.
# Reproduces SCYLLADB-7629.
def test_vector_empty_fixed_length_json_element_is_rejected(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, v vector<float, 2>") as table:
        with pytest.raises(InvalidRequest):
            cql.execute(f"INSERT INTO {table} JSON '{{\"p\": 1, \"v\": [1, \"\"]}}'")
        cql.execute(f"INSERT INTO {table} JSON '{{\"p\": 1, \"v\": [1, 2]}}'")
        assert [([1, 2],)] == list(cql.execute(f"SELECT v FROM {table}"))


# A vector whose elements have a variable length stores the length of each
# element, so it can have empty elements, also after it is written to disk.
def test_vector_empty_variable_length_element(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, v vector<text, 3>, w int") as table:
        cql.execute(f"INSERT INTO {table} (p, v, w) VALUES (1, ['a', '', 'c'], 2)")
        nodetool.flush(cql, table)
        assert [(["a", "", "c"], 2)] == list(cql.execute(f"SELECT v, w FROM {table}"))
