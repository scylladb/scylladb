# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for the values that INSERT and UPDATE can write.
#
# Such a value cannot be anything that only makes sense when reading a row: a
# column, WRITETIME(), TTL() or an aggregate. For Cassandra these are syntax
# errors. Scylla parses them, because it has one grammar for values and
# selectors, and rejects them when the statement is prepared.
#############################################################################

import pytest
from cassandra.protocol import InvalidRequest, SyntaxException
from .util import new_test_table, unique_key_int

@pytest.fixture(scope="module")
def table1(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "k int PRIMARY KEY, a ascii, t text") as table:
        yield table

def test_insert_value_cannot_be_a_column(cql, table1):
    k = unique_key_int()
    with pytest.raises((InvalidRequest, SyntaxException), match='Cannot resolve column|no viable alternative|failed predicate'):
        cql.execute(f"INSERT INTO {table1} (k, t) VALUES ({k}, a)")
    with pytest.raises((InvalidRequest, SyntaxException), match='Cannot resolve column|no viable alternative|failed predicate'):
        cql.execute(f"UPDATE {table1} SET t = a WHERE k = {k}")

# The value of a key column is prepared separately from the other values.
def test_insert_key_value_cannot_be_a_column(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int, c int, v int, PRIMARY KEY (p, c)') as table:
        for values in ['v, 1, 1', '1, p, 1', 'TTL(v), 1, 1', '1, TTL(v), 1']:
            with pytest.raises((InvalidRequest, SyntaxException), match='Cannot resolve column|no viable alternative|failed predicate'):
                cql.execute(f"INSERT INTO {table} (p, c, v) VALUES ({values})")

def test_insert_value_cannot_be_a_row_attribute(cql, table1):
    k = unique_key_int()
    with pytest.raises((InvalidRequest, SyntaxException)):
        cql.execute(f"INSERT INTO {table1} (k, t) VALUES ({k}, WRITETIME(a))")
    with pytest.raises((InvalidRequest, SyntaxException)):
        cql.execute(f"INSERT INTO {table1} (k, t) VALUES ({k}, TTL(a))")

def test_insert_value_cannot_be_an_aggregate(cql, table1):
    k = unique_key_int()
    with pytest.raises((InvalidRequest, SyntaxException)):
        cql.execute(f"INSERT INTO {table1} (k, t) VALUES ({k}, COUNT(*))")
