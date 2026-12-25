# Copyright 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests involving the "vector" column type.

import json

import pytest
from . import nodetool
from .util import new_test_table, is_scylla, unique_name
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


# An empty string or blob is an ordinary value and not a null, so it can also be
# an element of a vector. A literal, a bound value and JSON must all accept it,
# also in a clustering key, whose vectors are compared.
# Reproduces SCYLLADB-7779.
@pytest.mark.parametrize("order", ["ASC", "DESC"])
@pytest.mark.parametrize("element_type,empty,nonempty", [("text", "", "a"), ("blob", b"", b"a")])
def test_vector_empty_element_in_clustering_key(cql, test_keyspace, element_type, empty, nonempty, order):
    vectors = [[empty, empty], [empty, nonempty], [nonempty, empty], [nonempty, nonempty]]
    if order == "DESC":
        vectors.reverse()
    def literal(v):
        return "[" + ", ".join(f"0x{e.hex()}" if isinstance(e, bytes) else f"'{e}'" for e in v) + "]"
    def to_json(v):
        return json.dumps([f"0x{e.hex()}" if isinstance(e, bytes) else e for e in v])
    with new_test_table(cql, test_keyspace, f"p int, v vector<{element_type}, 2>, PRIMARY KEY (p, v)",
                        f"WITH CLUSTERING ORDER BY (v {order})") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (1, ?)")
        insert_json = cql.prepare(f"INSERT INTO {table} JSON ?")
        for v in vectors:
            cql.execute(f"INSERT INTO {table} (p, v) VALUES (0, {literal(v)})")
            cql.execute(insert, [v])
            cql.execute(insert_json, [f'{{"p": 2, "v": {to_json(v)}}}'])
        select = cql.prepare(f"SELECT v FROM {table} WHERE p = ? AND v = ?")
        def check():
            for p in range(3):
                assert [list(row.v) for row in cql.execute(f"SELECT v FROM {table} WHERE p = {p}")] == vectors
                for v in vectors:
                    assert [list(row.v) for row in cql.execute(select, [p, v])] == [v]
        check()
        nodetool.flush(cql, table)
        check()


# The elements of a vector<timestamp> have a fixed length, and are stored without
# it, so an empty element can't be stored. It must be refused, and not make the
# vector too short to be read.
def test_vector_empty_element_of_fixed_length(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v vector<timestamp, 2>") as table:
        with pytest.raises(InvalidRequest):
            cql.execute(f"INSERT INTO {table} (p, v) VALUES (0, ['2026-01-01', ''])")
        with pytest.raises(InvalidRequest):
            cql.execute(f"INSERT INTO {table} JSON '{{\"p\": 0, \"v\": [\"2026-01-01\", \"\"]}}'")
        assert list(cql.execute(f"SELECT * FROM {table}")) == []
