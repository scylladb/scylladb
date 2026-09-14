# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests involving the "tuple" column type.
#
# There are additional tests involving tuples in the context of other features
# (describe, aggregates, filtering, json, etc.) in other files. We also have
# many tests for tuples ported from Cassandra in cassandra_tests/. Here we only
# have a few tests that didn't fit elsewhere.
#############################################################################

import time
import pytest
from cassandra.protocol import InvalidRequest, SyntaxException
from .util import eventually, new_test_table, unique_key_int, new_function, new_aggregate, new_materialized_view, new_cql, is_scylla

@pytest.fixture(scope="module")
def table1(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, t tuple<int, int>') as table:
        yield table

# Unlike UDTs, tuples are always frozen, meaning that individual fields cannot
# be updated separately. So there is no point in allowing writetime() or ttl()
# on individual fields of a tuple - so we do reject them, and we'll test this
# here. Additionally, we check that writetime() and ttl() on the entire tuple
# column is allowed.
def test_writetime_on_tuple(cql, table1):
    # Subscript on a tuple is not valid for WRITETIME, since tuple is not
    # a map or set.
    with pytest.raises(InvalidRequest, match=' t '):
        cql.execute(f"SELECT WRITETIME(t[0]) FROM {table1}")
    # Field selection on a tuple is also not valid: tuples are not user
    # types, so the field_selection preparation itself rejects it.
    with pytest.raises(InvalidRequest, match='user type'):
        cql.execute(f"SELECT WRITETIME(t.a) FROM {table1}")
    # But WRITETIME() on the entire tuple column is allowed: it returns
    # the single timestamp of the whole (frozen) tuple cell.
    p = unique_key_int()
    timestamp = int(time.time() * 1000000) - 1234
    cql.execute(f"INSERT INTO {table1}(p, t) VALUES ({p}, (1, 2)) USING TIMESTAMP {timestamp}")
    assert list(cql.execute(f"SELECT WRITETIME(t) FROM {table1} WHERE p={p}")) == [(timestamp,)]

def test_ttl_on_tuple(cql, table1):
    # Subscript on a tuple is not valid for TTL, since tuple is not
    # a map or set.
    with pytest.raises(InvalidRequest, match=' t '):
        cql.execute(f"SELECT TTL(t[0]) FROM {table1}")
    # Field selection on a tuple is also not valid: tuples are not user
    # types, so the field_selection preparation itself rejects it.
    with pytest.raises(InvalidRequest, match='user type'):
        cql.execute(f"SELECT TTL(t.a) FROM {table1}")
    # But TTL() on the entire tuple column is allowed: it returns
    # the single timestamp of the whole (frozen) tuple cell.
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table1}(p, t) VALUES ({p}, (1, 2)) USING TTL 1000")
    ret = list(cql.execute(f"SELECT TTL(t) FROM {table1} WHERE p={p}"))
    # TTL() returns the remaining TTL, which may be slightly less than 1000 by the time we read it, so we check that it's between 900 and 1000.
    assert len(ret) == 1 and len(ret[0]) == 1 and 900 <= ret[0][0] <= 1000

# In CQL, "(x)" can be either a parenthesized term or a one-element tuple,
# and the parser can't tell them apart. Cassandra decides by the type of the
# value's receiver: For a tuple receiver it is a one-element tuple, but for
# any other type it is just x. So "(3)" can be written into an int column,
# and compared to one.
# Reproduces SCYLLADB-5192 (a parenthesized value is treated as a one-element
# tuple even where a non-tuple value is expected).
@pytest.mark.xfail(reason="SCYLLADB-5192")
def test_parenthesized_value_not_tuple(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v int, l list<int>') as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, v, l) VALUES ({p}, (3), [3])")
        assert list(cql.execute(f"SELECT v FROM {table} WHERE p = ({p})")) == [(3,)]
        assert list(cql.execute(f"SELECT p FROM {table} WHERE p = {p} AND v = (3) ALLOW FILTERING")) == [(p,)]
        assert list(cql.execute(f"SELECT p FROM {table} WHERE p = {p} AND l CONTAINS (3) ALLOW FILTERING")) == [(p,)]

# Same as test_parenthesized_value_not_tuple, but for a tuple receiver,
# "(x)" is a one-element tuple, on both Cassandra and Scylla.
def test_parenthesized_value_is_tuple(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, t tuple<int>') as table:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table}(p, t) VALUES ({p}, (3))")
        assert list(cql.execute(f"SELECT t FROM {table} WHERE p = {p}")) == [((3,),)]
        assert list(cql.execute(f"SELECT p FROM {table} WHERE p = {p} AND t = (3) ALLOW FILTERING")) == [(p,)]

@pytest.fixture(scope="module")
def table2(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, t1 tuple<int>, t2 tuple<int, int>') as table:
        yield table

# Test that "tuple(x)" works and means a tuple with a single element x. In
# Cassandra, the syntax "(x)" is the way to write a single-element tuple, but
# this syntax becomes ambiguous once general expressions are supported (is
# "(a+b)" parentheses on an expression, or a tuple with a single element?), so
# Scylla introduced the syntax "tuple(x)" to specify a single-element tuple.
# This is a Scylla-only extension, so this test is scylla_only.
def test_tuple_constructor(cql, table2, scylla_only):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table2}(p, t1, t2) VALUES ({p}, tuple(1), tuple(2, 3))")
    assert list(cql.execute(f"SELECT t1, t2 FROM {table2} WHERE p={p}")) == [((1,), (2, 3))]
    # It is the same tuple the parentheses build.
    assert list(cql.execute(f"SELECT t1, t2 FROM {table2} WHERE t1 = tuple(1) AND t2 = (2, 3) ALLOW FILTERING")) == [((1,), (2, 3))]
    # Spelling is not case-sensitive, as for any other unquoted name.
    assert list(cql.execute(f"SELECT TUPLE(1) FROM {table2} WHERE p={p}")) == [((1,),)]

# Make "(x)" a one-element tuple, as it is in Cassandra, regardless of the
# default of Scylla's cluster configuration option. Does nothing on Cassandra.
@pytest.fixture
def parentheses_make_a_tuple(cql):
    if not is_scylla(cql):
        yield
        return
    cql.execute("ALTER CLUSTER WITH cql_parentheses_around_a_single_term_make_a_tuple = true")
    try:
        # The node applies a change of the option asynchronously.
        def check():
            assert list(cql.execute("SELECT (1) FROM system.local")) == [((1,),)]
        eventually(check)
        yield
    finally:
        cql.execute("ALTER CLUSTER WITH cql_parentheses_around_a_single_term_make_a_tuple = NULL")

# Setting cql_parentheses_around_a_single_term_make_a_tuple to true is meant to
# be compatible with Cassandra, so this test should pass on both.
def test_parentheses_around_a_single_term_compatible(cql, test_keyspace, parentheses_make_a_tuple):
    schema = 'p int, c int, t tuple<int>, n tuple<frozen<tuple<int>>>, l list<frozen<tuple<int>>>, m map<frozen<tuple<int>>, int>, PRIMARY KEY (p, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"INSERT INTO {table} (p, c, t, n, l, m) VALUES (1, 2, (3), ((4)), [(5), (6)], {{(7): 8}})")
        assert list(cql.execute(f"SELECT t, n, l, m FROM {table}")) == [((3,), ((4,),), [(5,), (6,)], {(7,): 8})]
        for where in ['t = (3)', 't > (2)', 'l CONTAINS (5)', 'm CONTAINS KEY (7)', 'p = 1 AND (c) = (2)', 'p = 1 AND (c) > (1)', 'p = 1 AND (c) IN ((1), (2))']:
            assert list(cql.execute(f"SELECT c FROM {table} WHERE {where} ALLOW FILTERING")) == [(2,)]
        assert list(cql.execute(f"SELECT c FROM {table} WHERE t = (4) ALLOW FILTERING")) == []

# Which of the two readings of "(x)" is in force is a cluster configuration
# option, so that the reading CQL has always had can be kept.
def test_parentheses_around_a_single_term(cql, table2, scylla_only):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table2}(p) VALUES ({p})")
    # The node applies a change of the option asynchronously.
    def eventually_parenthesized_1_is(expected):
        def check():
            assert list(cql.execute(f"SELECT (1) FROM {table2} WHERE p={p}")) == [(expected,)]
        eventually(check)
    # By default "(1)" is the one-element tuple...
    assert list(cql.execute(f"SELECT (1) FROM {table2} WHERE p={p}")) == [((1,),)]
    cql.execute("ALTER CLUSTER WITH cql_parentheses_around_a_single_term_make_a_tuple = false")
    try:
        # ... and read the other way it is simply 1.
        eventually_parenthesized_1_is(1)
        # The constructor builds the tuple in either reading, and parentheses
        # around two or more terms are a tuple in either reading.
        assert list(cql.execute(f"SELECT tuple(1) FROM {table2} WHERE p={p}")) == [((1,),)]
        assert list(cql.execute(f"SELECT (1, 2) FROM {table2} WHERE p={p}")) == [((1, 2),)]
        # GROUP is the next clause, not a column to cast to the type in the parentheses.
        assert list(cql.execute(f"SELECT p FROM {table2} WHERE p=({p}) GROUP BY p")) == [(p,)]
    finally:
        cql.execute("ALTER CLUSTER WITH cql_parentheses_around_a_single_term_make_a_tuple = NULL")
        # The tests that follow expect the default reading.
        eventually_parenthesized_1_is((1,))

# On the left-hand side of a relation, tuple(...) lists the columns that the
# relation restricts, so all its elements must be columns. "tuple(...)" is a
# Scylla-only extension, so this test is scylla_only.
def test_tuple_constructor_in_relation_needs_columns(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c int, m map<int, int>, PRIMARY KEY (p, c)') as table:
        cql.execute(f"INSERT INTO {table}(p, c) VALUES (1, 2)")
        assert list(cql.execute(f"SELECT c FROM {table} WHERE p = 1 AND tuple(c) = tuple(2)")) == [(2,)]
        for lhs, rhs in [('tuple(c, (int)1)', '(2, 1)'),
                         ('tuple((int)1)', 'tuple(1)'),
                         ('tuple(c, m[1])', '(2, 1)'),
                         ('tuple(tuple(c))', 'tuple(tuple(2))'),
                         ('tuple(c, blobasint(0x00000001))', '(2, 1)')]:
            with pytest.raises(InvalidRequest, match='[Oo]nly columns'):
                cql.execute(f"SELECT c FROM {table} WHERE p = 1 AND {lhs} = {rhs} ALLOW FILTERING")
            with pytest.raises(InvalidRequest, match='[Oo]nly columns'):
                cql.execute(f"SELECT c FROM {table} WHERE p = 1 AND {lhs} IN ({rhs}) ALLOW FILTERING")

# A tuple has at least one element; "tuple()" is not an empty one. Cassandra
# doesn't have this syntax, and looks for a function named "tuple".
def test_tuple_constructor_needs_an_element(cql, table2, scylla_only):
    with pytest.raises(SyntaxException):
        cql.execute(f"SELECT tuple() FROM {table2}")

# Only the unquoted keyword is the constructor. A user-defined function named
# "tuple" (or "TUPLE") is still called by quoting its name, or by qualifying it
# with its keyspace.
def test_tuple_constructor_and_function_named_tuple(scylla_only, cql, test_keyspace, table2):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table2}(p, t1) VALUES ({p}, (7))")
    with new_function(cql, test_keyspace, "(x tuple<int>) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return x[1] + 100'", name="tuple"), \
         new_function(cql, test_keyspace, "(x tuple<int>) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return x[1] + 200'", name='"TUPLE"'), \
         new_cql(cql) as ncql:
        ncql.execute(f"USE {test_keyspace}")
        def select(selector):
            return list(ncql.execute(f"SELECT {selector} FROM {table2} WHERE p={p}"))[0][0]
        assert select("tuple(t1)") == ((7,),)
        assert select("TUPLE(t1)") == ((7,),)
        assert select('"tuple"(t1)') == 107
        assert select('"TUPLE"(t1)') == 207
        assert select(f"{test_keyspace}.tuple(t1)") == 107
        assert select(f'{test_keyspace}."TUPLE"(t1)') == 207
        # In a relation too, the quoted name is a function call, not the constructor
        # (and function calls other than token() are not supported there).
        with pytest.raises(InvalidRequest, match='Only the token function'):
            ncql.execute(f'SELECT p FROM {table2} WHERE "tuple"(t1) = 107 ALLOW FILTERING')

# The CQL text the database stores for itself - a view's WHERE clause, an
# aggregate's INITCOND - spells a one-element tuple tuple(x), so that it means
# the same thing however the cluster reads "(x)".  Both are written by the
# database's own printers, and both are read back when the schema is loaded.
def test_one_element_tuple_in_stored_view_where_clause(cql, test_keyspace, scylla_only, parentheses_make_a_tuple):
    schema = "p int, c int, v int, PRIMARY KEY (p, c)"
    with new_test_table(cql, test_keyspace, schema) as table:
        where = "p IS NOT NULL AND (c) > (1)"
        with new_materialized_view(cql, table, "*", "c, p", where) as mv:
            mv_name = mv.split(".")[1]
            stored = cql.execute(f"SELECT where_clause FROM system_schema.views WHERE keyspace_name = '{test_keyspace}' AND view_name = '{mv_name}'").one().where_clause
            assert stored == "p IS NOT null AND tuple(c) > tuple(1)"
            desc = cql.execute(f"DESCRIBE MATERIALIZED VIEW {mv}").one().create_statement
            assert "tuple(c) > tuple(1)" in desc
            # The view is whole: its WHERE clause was read back to build it.
            cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (1, 2, 3)")
            cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (1, 0, 3)")
            assert sorted(r.c for r in cql.execute(f"SELECT c FROM {mv}")) == [2]

def test_one_element_tuple_in_stored_aggregate_initcond(cql, test_keyspace, scylla_only, parentheses_make_a_tuple):
    sfunc_body = "(acc tuple<int>, v int) CALLED ON NULL INPUT RETURNS tuple<int> LANGUAGE lua AS 'return acc'"
    with new_function(cql, test_keyspace, sfunc_body) as sfunc:
        with new_aggregate(cql, test_keyspace, f"(int) SFUNC {sfunc} STYPE tuple<int> INITCOND (7)") as agg:
            stored = cql.execute(f"SELECT initcond FROM system_schema.aggregates WHERE keyspace_name = '{test_keyspace}' AND aggregate_name = '{agg}'").one().initcond
            assert stored == "tuple(7)"
            desc = cql.execute(f"DESCRIBE AGGREGATE {test_keyspace}.{agg}").one().create_statement
            assert "INITCOND tuple(7)" in desc

# "(a) b" is a type hint, or C-style cast, and GROUP, PER and BYPASS are not
# reserved words, so any of them could be a column b to cast. When it opens the
# next clause of the SELECT it must be read as that, and not as the operand of
# a cast to the "type" (1, 2).
def test_clause_after_tuple_literal(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int, c frozen<tuple<int, int>>, v int, PRIMARY KEY (p, c)') as table:
        cql.execute(f'INSERT INTO {table} (p, c, v) VALUES (1, (1, 2), 3)')
        for relation in ['c = (1, 2)', 'c > (0, 0)']:
            for clause in ['GROUP BY p', 'PER PARTITION LIMIT 1']:
                assert list(cql.execute(f'SELECT p, v FROM {table} WHERE p = 1 AND {relation} {clause}')) == [(1, 3)]

# The same for BYPASS CACHE, which is a Scylla extension.
def test_bypass_cache_after_parentheses(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c frozen<tuple<int, int>>, v int, PRIMARY KEY (p, c)') as table:
        cql.execute(f'INSERT INTO {table} (p, c, v) VALUES (1, (1, 2), 3)')
        assert list(cql.execute(f'SELECT p, v FROM {table} WHERE p = 1 AND c = (1, 2) BYPASS CACHE')) == [(1, 3)]
        # Here the parentheses hold what could be the name of a type. This is
        # rejected, but for comparing with a column and not as a syntax error.
        for clause in ['BYPASS CACHE', 'GROUP BY p', 'PER PARTITION LIMIT 1']:
            with pytest.raises(InvalidRequest, match='cannot be used as a value'):
                cql.execute(f'SELECT p, v FROM {table} WHERE p = 1 AND c = (v) {clause}')

# The same for BYPASS LARGE_DATA_GUARDRAILS, a Scylla extension of DELETE.
def test_bypass_large_data_guardrails_after_parentheses(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c frozen<tuple<int, int>>, v int, PRIMARY KEY (p, c)') as table:
        for relation in ['c = (1, 2)', '(c) = ((1, 2))', 'c IN ((1, 2))', 'c > (0, 0)', 'c = (1, 2) IF EXISTS', 'c = (1, 2) IF v = (int)3']:
            cql.execute(f'INSERT INTO {table} (p, c, v) VALUES (1, (1, 2), 3)')
            cql.execute(f'DELETE FROM {table} WHERE p = 1 AND {relation} BYPASS LARGE_DATA_GUARDRAILS')
            assert list(cql.execute(f'SELECT p FROM {table}')) == []
    with new_test_table(cql, test_keyspace, 'p frozen<tuple<int>> PRIMARY KEY, t tuple<int>') as table:
        for condition in ['', 'IF t = tuple(2)', 'IF t = (2)']:
            cql.execute(f'INSERT INTO {table} (p, t) VALUES ((1), (2))')
            cql.execute(f'DELETE FROM {table} WHERE p = (1) {condition} BYPASS LARGE_DATA_GUARDRAILS')
            assert list(cql.execute(f'SELECT p FROM {table}')) == []
        cql.execute(f'INSERT INTO {table} (p, t) VALUES ((1), (2))')
        delete = f'DELETE FROM {table} WHERE p = (1) BYPASS LARGE_DATA_GUARDRAILS'
        cql.execute(f'BEGIN BATCH {delete} {delete}; APPLY BATCH')
        assert list(cql.execute(f'SELECT p FROM {table}')) == []

# A parenthesized term with nothing after it is a one-element tuple, not a type
# name waiting for an operand. Cassandra doesn't infer the type of an untyped
# literal in a select clause, so this test is scylla_only.
def test_one_element_tuple_literal_selector(cql, scylla_only, parentheses_make_a_tuple):
    assert list(cql.execute("SELECT (1)")) == [((1,),)]
    assert list(cql.execute("SELECT ((1))")) == [(((1,),),)]
