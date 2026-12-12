# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests aggregation functions COUNT(), MIN(), MAX(), SUM()
#############################################################################

import pytest
import math
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
from uuid import UUID
from .util import new_test_table, unique_key_int, project, new_type, is_scylla, is_cassandra_older_than
import cassandra.protocol
from cassandra.cqltypes import SetType
from cassandra.util import Date
from cassandra.protocol import InvalidRequest, SyntaxException
from .cassandra_tests.porting import assert_invalid_message

@pytest.fixture(scope="module")
def table1(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, v int, d double, dc decimal, PRIMARY KEY (p, c)") as table:
        yield table

@pytest.fixture(scope="module")
def table2(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int, c int, somecolumn int, "SomeColumn" int, "OtherColumn" int, PRIMARY KEY (p, c)') as table:
        yield table

# When there is no row matching the selection, the count should be 0.
# First check a "=" expression matching no row:
def test_count_empty_eq(cql, table1):
    p = unique_key_int()
    assert [(0,)] == list(cql.execute(f"select count(*) from {table1} where p = {p}"))
    # The aggregation "0" for no results is true for count(), but not all
    # aggregators - min() returns null for no results, while sum() and
    # avg() return 0 for no results (see discussion in issue #13027):
    assert [(None,)] == list(cql.execute(f"select min(v) from {table1} where p = {p}"))
    assert [(0,)] == list(cql.execute(f"select sum(v) from {table1} where p = {p}"))
    assert [(0,)] == list(cql.execute(f"select avg(v) from {table1} where p = {p}"))

# Above in test_count_empty_eq() we tested that aggregates return some value -
# sometimes 0 and sometimes null - when aggregating no data. If we select
# not just the aggregate but also something else like p, the result is even
# more bizarre: we get a null for p. One might argue that if there are no
# rows we should have just got back nothing in return - just like Cassandra
# does for GROUP BY (see below tests for #12477), but Cassandra doesn't do
# this, and this test accepts Cassandra's (and Scylla's) behavior here as
# being correct.
# See issue #13027.
def test_count_and_p_empty_eq(cql, table1):
    p = unique_key_int()
    assert [(None,0)] == list(cql.execute(f"select p, count(*) from {table1} where p = {p}"))
    assert [(None,None)] == list(cql.execute(f"select p, min(v) from {table1} where p = {p}"))
    assert [(None,0)] == list(cql.execute(f"select p, sum(v) from {table1} where p = {p}"))

# The query "p = null" also matches no row so should have a count 0, but
# it's a special case where no partition belongs to the query range so the
# aggregator doesn't need to send the query to any node. This reproduces
# issue #12475.
# This test is scylla_only because Cassandra doesn't support "p = null".
# it does support "p IN ()" with the same effect, though, so that will
# be the next test.
def test_count_empty_eq_null(cql, table1, scylla_only):
    assert [(0,)] == list(cql.execute(f"select count(*) from {table1} where p = null"))
    # A more complex list of aggregators, some return zero and some null
    # for an empty result set:
    assert [(0,0,None,0)] == list(cql.execute(f"select count(*), count(v), min(v), sum(v) from {table1} where p = null"))

# Another special case of a query which matches no partition - an IN with
# an empty list. Reproduces #12475.
def test_count_empty_in(cql, table1):
    assert [(0,)] == list(cql.execute(f"select count(*) from {table1} where p in ()"))
    assert [(0,0,None,0)] == list(cql.execute(f"select count(*), count(v), min(v), sum(v) from {table1} where p in ()"))

# Simple test of counting the number of rows in a single partition
def test_count_in_partition(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"insert into {table1} (p, c, v) values (?, ?, ?)")
    cql.execute(stmt, [p, 1, 1])
    cql.execute(stmt, [p, 2, 2])
    cql.execute(stmt, [p, 3, 3])
    assert [(3,)] == list(cql.execute(f"select count(*) from {table1} where p = {p}"))

# count(1) counts rows like count(*), and its result column is named "count"
# like count(*)'s: Cassandra prepares count(<literal>) as count(*). Scylla once named it
# "system.count(1)", which broke clients reading the column by name
# (lwt_banking_load_test in dtest). The same holds for any non-null constant.
def test_count_1_column_name(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"insert into {table1} (p, c, v) values (?, ?, ?)")
    cql.execute(stmt, [p, 1, 1])
    cql.execute(stmt, [p, 2, None])
    for q in ['count(*)', 'count(1)', 'count(0)', "count('abc')", 'count(true)']:
        row = cql.execute(f"select {q} from {table1} where p = {p}").one()
        assert row._fields == ('count',)
        assert row.count == 2

# SELECT JSON names the key like the result column, so count(1)'s key is "count".
def test_count_1_json_key(cql, table1):
    p = unique_key_int()
    cql.execute(f"insert into {table1} (p, c, v) values ({p}, 1, 1)")
    assert cql.execute(f"select json count(1) from {table1} where p = {p}").one()[0] == '{"count": 1}'

# A count over the whole table takes a different (parallelized) path in Scylla
# than a count in one partition. Its result column is named "count" too.
def test_count_1_column_name_whole_table(cql, table1):
    cql.execute(f"insert into {table1} (p, c, v) values ({unique_key_int()}, 1, 1)")
    row = cql.execute(f"select count(1) from {table1}").one()
    assert row._fields == ('count',)
    assert row.count >= 1

# Using count(v) instead of count(*) allows counting only rows with a non-NULL
# value in v
def test_count_specific_column(cql, test_keyspace, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"insert into {table1} (p, c, v) values (?, ?, ?)")
    cql.execute(stmt, [p, 1, 1])
    cql.execute(stmt, [p, 2, 2])
    cql.execute(stmt, [p, 3, 3])
    cql.execute(stmt, [p, 4, None])
    assert [(4,)] == list(cql.execute(f"select count(*) from {table1} where p = {p}"))
    assert [(3,)] == list(cql.execute(f"select count(v) from {table1} where p = {p}"))
    # Check with non-scalar types too, reproduces #14198
    with new_type(cql, test_keyspace, '(i int, t text)') as udt:
        with new_test_table(cql, test_keyspace, f'p int, c int, fli frozen<list<int>>, tup tuple<int, bigint>, udt {udt}, PRIMARY KEY (p, c)') as table2:
            cql.execute(f'INSERT INTO {table2}(p, c, fli, tup, udt) VALUES({p}, 5, [1, 2], (3, 4), {{i: 3, t: \'text\'}})')
            cql.execute(f'INSERT INTO {table2}(p, c) VALUES({p}, 6)')

            assert [(1,)] == list(cql.execute(f"select count(fli) from {table2} where p = {p}"))
            assert [(1,)] == list(cql.execute(f"select count(tup) from {table2} where p = {p}"))
            assert [(1,)] == list(cql.execute(f"select count(udt) from {table2} where p = {p}"))
            assert [(2,)] == list(cql.execute(f"select count(*) from {table2} where p = {p}"))

# COUNT can be combined with GROUP BY to count separately for each partition
# or row.
def test_count_and_group_by_row(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"insert into {table1} (p, c, v) values (?, ?, ?)")
    cql.execute(stmt, [p, 1, 1])
    cql.execute(stmt, [p, 2, 2])
    cql.execute(stmt, [p, 3, 3])
    cql.execute(stmt, [p, 4, None])
    assert [(p, 1, 1), (p, 2, 1), (p, 3, 1), (p, 4, 0)] == list(cql.execute(f"select p, c, count(v) from {table1} where p = {p} group by p,c"))

def test_count_and_group_by_partition(cql, table1):
    p1 = unique_key_int()
    p2 = unique_key_int()
    stmt = cql.prepare(f"insert into {table1} (p, c, v) values (?, ?, ?)")
    cql.execute(stmt, [p1, 1, 1])
    cql.execute(stmt, [p1, 2, 2])
    cql.execute(stmt, [p2, 3, 3])
    cql.execute(stmt, [p2, 4, None])
    assert [(p1, 2), (p2, 1)] == list(cql.execute(f"select p, count(v) from {table1} where p in ({p1},{p2}) group by p"))

# In the above tests we looked for per-row or per-partition counts and got
# back more than one count. But if our query matches no row, we should get
# back no count.
#
# Reproduces #12477
def test_count_and_group_by_row_none(cql, table1):
    p = unique_key_int()
    assert [] == list(cql.execute(f"select p, c, count(v) from {table1} where p = {p} group by p,c"))

def test_count_and_group_by_partition_none(cql, table1):
    p = unique_key_int()
    assert [] == list(cql.execute(f"select p, count(v) from {table1} where p = {p} group by p"))

# Regression-test for #7729.
def test_timeuuid(cql, test_keyspace):
    schema = "a int, b timeuuid, primary key (a,b)"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'insert into {table} (a, b) values (0, 13814000-1dd2-11ff-8080-808080808080)')
        cql.execute(f'insert into {table} (a, b) values (0, 6b1b3620-33fd-11eb-8080-808080808080)')
        assert project('system_todate_system_min_b',
                       cql.execute(f'select todate(min(b)) from {table} where a = 0')) == [Date('2020-12-01')]
        assert project('system_todate_system_max_b',
                       cql.execute(f'select todate(max(b)) from {table} where a = 0')) == [Date('2038-09-06')]

# Check floating-point aggregations with non-finite results - inf and nan.
# Reproduces issue #13551: sum of +inf and -inf produced an error instead
# of a NaN as in Cassandra (and in older Scylla).
def test_aggregation_inf_nan(cql, table1):
    p = unique_key_int()
    # Add a single infinity value, see we can read it back as infinity,
    # and its sum() is also infinity of course.
    cql.execute(f"insert into {table1} (p, c, d) values ({p}, 1, infinity)")
    assert [(math.inf,)] == list(cql.execute(f"select d from {table1} where p = {p} and c = 1"))
    assert [(math.inf,)] == list(cql.execute(f"select sum(d) from {table1} where p = {p}"))
    # Add a second value, a negative infinity. See we can read it back, and
    # now the sum of +Inf and -Inf should be a NaN.
    # Note that we have to use isnan() to check that the result is a NaN,
    # because equality check doesn't work on NaN:
    cql.execute(f"insert into {table1} (p, c, d) values ({p}, 2, -infinity)")
    assert [(-math.inf,)] == list(cql.execute(f"select d from {table1} where p = {p} and c = 2"))
    assert math.isnan(list(cql.execute(f"select sum(d) from {table1} where p = {p}"))[0][0])

# When averaging "decimal" (arbitrary-precision floating point) values,
# which precision should the output use? The average of 0, 0, 1 is
# 0.3333333333..., but with how many threes?
# The correct answer isn't clear. As explained in #13601 and CASSANDRA-18470,
# both Scylla and Cassandra took the number of significant digits in the
# average from the number of significant digits in the sum. So for example,
# the average of 1 and 2 is 2 (in Scylla, or 1 in Cassandra), but the average
# of 1.0 and 2.0 is 1.5. Similarly the average of 1.1 and 1.2 is 1.2 (or 1.1),
# not 1.15. This is surprising.
#
# Given that there is no way for the user to configure the desired precision,
# I don't know what would be a "correct" solution. I just feel that the
# scenarios tested in this test - averaging 1 and 2 or 1.1 and 1.2 -
# don't do something that any reasonable user might expect, and will need
# to be fixed.
@pytest.mark.xfail(reason="issue #13601")
def test_avg_decimal(cql, table1, cassandra_bug):
    p = unique_key_int()
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 1, 1.0)")
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 2, 2.0)")
    assert [(Decimal('1.5'),)] == list(cql.execute(f"select avg(dc) from {table1} where p = {p}"))
    p = unique_key_int()
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 1, 1)")
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 2, 2.0)")
    assert [(Decimal('1.5'),)] == list(cql.execute(f"select avg(dc) from {table1} where p = {p}"))
    p = unique_key_int()
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 1, 1.0)")
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 2, 2)")
    assert [(Decimal('1.5'),)] == list(cql.execute(f"select avg(dc) from {table1} where p = {p}"))
    p = unique_key_int()
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 1, 1)")
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 2, 2)")
    # Reproduces #13601: the average of 1 and 2 was rounded up to the
    # integer 2 instead of returning 1.5:
    assert [(Decimal('1.5'),)] == list(cql.execute(f"select avg(dc) from {table1} where p = {p}"))
    # Similarly, average of 1.1 and 1.2 was rounded up to 1.2 instead of
    # returning 1.15.
    p = unique_key_int()
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 1, 1.1)")
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 2, 1.2)")
    assert [(Decimal('1.15'),)] == list(cql.execute(f"select avg(dc) from {table1} where p = {p}"))

# Another test for average of "decimal" values: the average of 1, 2, 2, 3.
# In this case the average is an integer, 2, but Cassandra doesn't even
# get this right (see CASSANDRA-18470) because instead of of keeping the
# integer sum and count separately, it tries to update the average and does
# it in a too-low precision. Scylla passes this test correctly.
def test_avg_decimal_2(cql, table1, cassandra_bug):
    p = unique_key_int()
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 1, 1)")
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 2, 2)")
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 3, 2)")
    cql.execute(f"insert into {table1} (p, c, dc) values ({p}, 4, 3)")
    # Reproduces CASSANDRA-18470:
    assert [(Decimal('2'),)] == list(cql.execute(f"select avg(dc) from {table1} where p = {p}"))

def test_reject_aggregates_in_where_clause(cql, table1):
    assert_invalid_message(cql, table1, 'Aggregation',
                           f'SELECT * FROM {table1} WHERE p = sum((int)4)')

# An aggregate function has nothing to aggregate over in an INSERT, so the
# statement must be rejected when it is prepared, rather than fail when the
# aggregate is evaluated. This is as true of a primary-key column as it is of
# a regular one. We deliberately call prepare(), and not execute(), so that
# the test can only pass if it is the preparation that fails.
def test_reject_aggregates_in_insert(cql, table1):
    for insert in [f'INSERT INTO {table1} (p, c) VALUES (sum((int)4), 1)',
                   f'INSERT INTO {table1} (p, c) VALUES (1, sum((int)4))',
                   f'INSERT INTO {table1} (p, c, v) VALUES (1, 1, sum((int)4))']:
        with pytest.raises(InvalidRequest, match='Aggregation'):
            cql.prepare(insert)

# Reproduces #13265
# Aggregates must handle case-sensitive column names correctly.
def test_sum_case_sensitive_column(cql, table2):
    p = unique_key_int()
    cql.execute(f'insert into {table2} (p, c, somecolumn, "SomeColumn", "OtherColumn") VALUES ({p}, 1, 1, 10, 100)')
    cql.execute(f'insert into {table2} (p, c, somecolumn, "SomeColumn", "OtherColumn") VALUES ({p}, 2, 2, 20, 200)')
    cql.execute(f'insert into {table2} (p, c, somecolumn, "SomeColumn", "OtherColumn") VALUES ({p}, 3, 3, 30, 300)')

    assert cql.execute(f'select sum(somecolumn) from {table2} where p = {p}').one()[0] == 6
    assert cql.execute(f'select sum("somecolumn") from {table2} where p = {p}').one()[0] == 6
    assert cql.execute(f'select sum("SomeColumn") from {table2} where p = {p}').one()[0] == 60
    assert cql.execute(f'select sum(SomeColumn) from {table2} where p = {p}').one()[0] == 6
    assert cql.execute(f'select sum("OtherColumn") from {table2} where p = {p}').one()[0] == 600

    assert_invalid_message(cql, table2, 'someColumn',
                           f'select sum("someColumn") from {table2} where p = {p}')
    assert_invalid_message(cql, table2, 'othercolumn',
                           f'select sum(OtherColumn) from {table2} where p = {p}')

# Check that a simple case of summing up a specific int column in a partition
# works correctly
def test_sum_in_partition(cql, table1):
    p = unique_key_int()
    stmt = cql.prepare(f"insert into {table1} (p, c, v) values (?, ?, ?)")
    cql.execute(stmt, [p, 1, 4])
    cql.execute(stmt, [p, 2, 5])
    cql.execute(stmt, [p, 3, 6])
    assert [(15,)] == list(cql.execute(f"select sum(v) from {table1} where p = {p}"))

# Check that you *can't* do "sum(*)" expecting (perhaps) sums of all the
# columns. It's a syntax error: The grammar allows "count(*)" because it has
# a separate rule for # "count", but other functions and aggregators (like
# "sum") don't allow "*" and expect a real column name as a parameter.
def test_sum_star(cql, table1):
    p = unique_key_int()
    with pytest.raises(SyntaxException):
        cql.execute(f"select sum(*) from {table1} where p = {p}")

# An aggregate's argument may use a bind variable, e.g. max(intasblob(?)).
# The argument is evaluated for each row aggregated, and Scylla used to crash
# (null pointer dereference) doing it, with any value bound - so an
# unprivileged user could crash a node with one prepared statement.
# Reproduces SCYLLADB-5622.
def test_aggregate_of_bind_variable(cql, table1):
    p = unique_key_int()
    cql.execute(f"insert into {table1} (p, c, v) values ({p}, 1, 1)")
    cql.execute(f"insert into {table1} (p, c, v) values ({p}, 2, 2)")
    stmt = cql.prepare(f"select max(intasblob(?)), count(intasblob(?)) from {table1} where p = ?")
    assert [(b'\x00\x00\x00\x07', 2)] == list(cql.execute(stmt, [7, 7, p]))
    # With GROUP BY, each group's result is computed when the group ends,
    # not when the query ends.
    stmt = cql.prepare(f"select c, max(intasblob(?)) from {table1} where p = ? group by c")
    assert [(1, b'\x00\x00\x00\x07'), (2, b'\x00\x00\x00\x07')] == list(cql.execute(stmt, [7, p]))

# The result of an aggregate may also be used with a bind variable, e.g.
# max(m)[?], which is evaluated once for each result row, after aggregating
# its rows. Scylla used to crash doing it too.
# Reproduces SCYLLADB-5622.
def test_bind_variable_on_aggregate(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, m frozen<map<int, int>>, PRIMARY KEY (p, c)") as table:
        p = unique_key_int()
        cql.execute(f"insert into {table} (p, c, m) values ({p}, 1, {{1: 10, 2: 20}})")
        cql.execute(f"insert into {table} (p, c, m) values ({p}, 2, {{1: 11}})")
        stmt = cql.prepare(f"select max(m)[?] from {table} where p = ?")
        assert [(11,)] == list(cql.execute(stmt, [1, p]))
        # With GROUP BY, there is a result row for each group.
        stmt = cql.prepare(f"select c, max(m)[?] from {table} where p = ? group by c")
        assert [(1, 10), (2, 11)] == list(cql.execute(stmt, [1, p]))

# Test the built-in aggregate functions min, max, sum, avg and count on a
# whole table of several partitions, on an int and a double column.
# Translated from scylla-dtest's user_functions_test.py::TestUserFunctions::test_default_aggregate.
def test_builtin_aggregates_whole_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'key int PRIMARY KEY, val double') as table:
        for x in range(1, 10):
            cql.execute(f'INSERT INTO {table} (key, val) VALUES ({x}, {float(x)})')
        assert list(cql.execute(f'SELECT min(key) FROM {table}')) == [(1,)]
        assert list(cql.execute(f'SELECT max(val) FROM {table}')) == [(9.0,)]
        assert list(cql.execute(f'SELECT sum(key) FROM {table}')) == [(45,)]
        assert list(cql.execute(f'SELECT avg(val) FROM {table}')) == [(5.0,)]
        assert list(cql.execute(f'SELECT count(*) FROM {table}')) == [(9,)]

# Test min() and max() of sets of various element types, and of a UDT,
# frozen or not, which compare the values lexicographically. Reproduces #6768.
# Translated from scylla-dtest's cql_additional_tests.py::TestCQL::test_min_and_max_on_sets_and_udt,
# which checked a non-frozen UDT.
@pytest.mark.parametrize('frozen', [False, True], ids=['udt', 'frozen_udt'])
def test_min_max_sets_and_udt(cql, test_keyspace, frozen):
    with new_type(cql, test_keyspace, '(first text, second int, third int)') as udt, \
         new_test_table(cql, test_keyspace, f'id int PRIMARY KEY, s1 set<int>, s2 set<blob>, s3 set<ascii>, u {f"frozen<{udt}>" if frozen else udt}') as table:
        cql.execute(f"INSERT INTO {table} (id, s1, s2, s3, u) VALUES (1, {{-1, 1}}, {{0xff, 0x01}}, {{'hi', 'im', 'ascii'}}, {{first: 'a', second: 2, third: 3}})")
        cql.execute(f"INSERT INTO {table} (id, s1, s2, s3, u) VALUES (2, {{-2, 2}}, {{0xfe, 0x02}}, {{'im', 'ascii', 'too'}}, {{first: 'b', second: 5, third: 6}})")
        [row] = cql.execute(f'SELECT max(s3), min(s3) FROM {table}')
        assert row == ({'ascii', 'im', 'too'}, {'ascii', 'hi', 'im'})
        [row] = cql.execute(f'SELECT max(u), min(u) FROM {table}')
        assert (tuple(row[0]), tuple(row[1])) == (('b', 5, 6), ('a', 2, 3))
        [row] = cql.execute(f'SELECT max(s1), max(s2) FROM {table}')
        assert row == ({-1, 1}, {b'\x02', b'\xfe'})

# Test a selection of both aggregates and a regular column - whose value is
# taken from the first row of the aggregated rows.
# Translated from scylla-dtest's cql_additional_tests.py::TestCQL::test_aggregate_and_simple_selection_together.
def test_aggregates_and_column_together(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'a int, b int, c int, PRIMARY KEY (a, c)') as table:
        for a, b, c in [(1, 2, 3), (2, 4, 6), (3, 6, 9), (3, 8, 10)]:
            cql.execute(f'INSERT INTO {table} (a, b, c) VALUES ({a}, {b}, {c})')
        # The rows with b > 2 are, in partition order, those of a=2 and a=3,
        # but the order of the partitions depends on their tokens. So check
        # the column's value against the first row of the same query.
        first = list(cql.execute(f'SELECT a FROM {table} WHERE b > 2 ALLOW FILTERING'))[0].a
        assert list(cql.execute(f'SELECT sum(c), avg(b), min(c), a FROM {table} WHERE b > 2 ALLOW FILTERING')) == [(25, 6, 6, first)]
        assert list(cql.execute(f'SELECT count(c), max(b) FROM {table} WHERE a = 3')) == [(2, 8)]

# A table with one column of each type that avg/sum/min/max accept. g_0 and
# g_2 are decimals of scale 0 and 2, to check the scale of the result.
@contextmanager
def new_types_table(cql, keyspace):
    with new_test_table(cql, keyspace, 'a tinyint PRIMARY KEY, b smallint, c int, d bigint, e float, f double, g_0 decimal, '
                        'g_2 decimal, h varint, t text, dt date, tm timestamp, tu timeuuid, bl blob, bo boolean') as table:
        cql.execute(f"INSERT INTO {table} (a, b, c, d, e, f, g_0, g_2, h, t, dt, tm, tu, bl, bo) VALUES "
                    "(1, 1, 1, 1, 1, 1, 1, 1.00, 1, 'a', '2017-12-02', '2017-12-02T03:00:00', b650cbe0-f914-11e7-8892-000000000004, 0x0101, false)")
        cql.execute(f"INSERT INTO {table} (a, b, c, d, e, f, g_0, g_2, h, t, dt, tm, tu, bl, bo) VALUES "
                    "(2, 2, 2, 2, 2, 2, 2, 2.00, 2, 'b', '2016-12-02', '2016-12-02T06:00:00', D2177dD0-EAa2-11de-a572-001B779C76e3, 0x01, true)")
        yield table

def column_types(rs):
    return [t.cql_parameterized_type() for t in rs.column_types]

# avg() keeps an integer column's type (truncating) and a decimal's scale.
# *AsBlob() checks the exact decimal and varint bytes the driver would hide.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_aggregate_avg_all_types(cql, test_keyspace):
    with new_types_table(cql, test_keyspace) as table:
        rs = cql.execute(f'SELECT avg(a), avg(b), avg(c), avg(d), avg(e), avg(f), avg(g_0), avg(g_2), avg(h), '
                         f'decimalAsBlob(avg(g_0)), decimalAsBlob(avg(g_2)), varintAsBlob(avg(h)) FROM {table}')
        assert column_types(rs) == ['tinyint', 'smallint', 'int', 'bigint', 'float', 'double', 'decimal', 'decimal', 'varint',
                                    'blob', 'blob', 'blob']
        [row] = rs
        assert row == (1, 1, 1, 1, 1.5, 1.5, Decimal('2'), Decimal('1.50'), 1,
                       bytes.fromhex('0000000002'), bytes.fromhex('000000020096'), bytes.fromhex('01'))
        assert row[6].as_tuple() == Decimal('2').as_tuple()
        assert row[7].as_tuple() == Decimal('1.50').as_tuple()

@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_aggregate_sum_all_types(cql, test_keyspace):
    with new_types_table(cql, test_keyspace) as table:
        rs = cql.execute(f'SELECT sum(a), sum(b), sum(c), sum(d), sum(e), sum(f), sum(g_0), sum(g_2), sum(h), '
                         f'decimalAsBlob(sum(g_0)), decimalAsBlob(sum(g_2)), varintAsBlob(sum(h)) FROM {table}')
        assert column_types(rs) == ['tinyint', 'smallint', 'int', 'bigint', 'float', 'double', 'decimal', 'decimal', 'varint',
                                    'blob', 'blob', 'blob']
        [row] = rs
        assert row == (3, 3, 3, 3, 3.0, 3.0, Decimal('3'), Decimal('3.00'), 3,
                       bytes.fromhex('0000000003'), bytes.fromhex('00000002012c'), bytes.fromhex('03'))
        assert row[6].as_tuple() == Decimal('3').as_tuple()
        assert row[7].as_tuple() == Decimal('3.00').as_tuple()

ALL_TYPES = ['tinyint', 'smallint', 'int', 'bigint', 'float', 'double', 'decimal', 'decimal', 'varint',
             'varchar', 'date', 'timestamp', 'timeuuid', 'blob', 'boolean', 'blob', 'blob', 'blob']

# Cassandra 5.0 reports max/min(timeuuid) as its internal LegacyTimeUUIDType,
# which the driver leaves undecoded. Older Cassandra reports a plain timeuuid.
def minmax_types(cql, rs):
    types = column_types(rs)
    return types if is_scylla(cql) else [
        'timeuuid' if t == "'org.apache.cassandra.db.marshal.LegacyTimeUUIDType'" else t for t in types]

def minmax_row(cql, rs):
    [row] = rs
    return row if is_scylla(cql) or not isinstance(row[12], bytes) else (*row[:12], UUID(bytes=row[12]), *row[13:])

@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_aggregate_max_all_types(cql, test_keyspace):
    with new_types_table(cql, test_keyspace) as table:
        # A timestamp without a time zone is parsed in Scylla's local time zone.
        tm = cql.execute(f'SELECT tm FROM {table} WHERE a = 1').one().tm
        rs = cql.execute(f'SELECT max(a), max(b), max(c), max(d), max(e), max(f), max(g_0), max(g_2), max(h), '
                         f'max(t), max(dt), max(tm), max(tu), max(bl), max(bo), '
                         f'decimalAsBlob(max(g_0)), decimalAsBlob(max(g_2)), varintAsBlob(max(h)) FROM {table}')
        assert minmax_types(cql, rs) == ALL_TYPES
        row = minmax_row(cql, rs)
        assert row == (2, 2, 2, 2, 2.0, 2.0, Decimal('2'), Decimal('2.00'), 2,
                       'b', Date('2017-12-02'), tm, UUID('b650cbe0-f914-11e7-8892-000000000004'), b'\x01\x01', True,
                       bytes.fromhex('0000000002'), bytes.fromhex('0000000200c8'), bytes.fromhex('02'))
        assert row[6].as_tuple() == Decimal('2').as_tuple()
        assert row[7].as_tuple() == Decimal('2.00').as_tuple()

@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_aggregate_min_all_types(cql, test_keyspace):
    with new_types_table(cql, test_keyspace) as table:
        tm = cql.execute(f'SELECT tm FROM {table} WHERE a = 2').one().tm
        rs = cql.execute(f'SELECT min(a), min(b), min(c), min(d), min(e), min(f), min(g_0), min(g_2), min(h), '
                         f'min(t), min(dt), min(tm), min(tu), min(bl), min(bo), '
                         f'decimalAsBlob(min(g_0)), decimalAsBlob(min(g_2)), varintAsBlob(min(h)) FROM {table}')
        assert minmax_types(cql, rs) == ALL_TYPES
        row = minmax_row(cql, rs)
        assert row == (1, 1, 1, 1, 1.0, 1.0, Decimal('1'), Decimal('1.00'), 1,
                       'a', Date('2016-12-02'), tm, UUID('d2177dd0-eaa2-11de-a572-001b779c76e3'), b'\x01', False,
                       bytes.fromhex('0000000001'), bytes.fromhex('0000000264'), bytes.fromhex('01'))
        assert row[6].as_tuple() == Decimal('1').as_tuple()
        assert row[7].as_tuple() == Decimal('1.00').as_tuple()

# count() of a column counts only its non-null values.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_aggregate_count_null_values(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'a int PRIMARY KEY, b int, c int, bl blob, bo boolean') as table:
        cql.execute(f'INSERT INTO {table} (a, b, bl, bo) VALUES (1, 1, 0x01, false)')
        cql.execute(f'INSERT INTO {table} (a, c, bo) VALUES (2, 2, true)')
        cql.execute(f'INSERT INTO {table} (a, c, bl) VALUES (3, 3, 0x03)')
        for what, expected in [('count(*)', [3]), ('count(a)', [3]), ('count(b)', [1]), ('count(c)', [2]), ('count(bo)', [2]),
                               ('count(a), count(b), count(c), count(bl), count(bo), count(*)', [3, 1, 2, 2, 2, 3])]:
            rs = cql.execute(f'SELECT {what} FROM {table}')
            assert column_types(rs) == ['bigint'] * len(expected)
            assert list(rs) == [tuple(expected)]
        # LIMIT limits the result rows, not the rows being counted.
        rs = cql.execute(f'SELECT count(a), count(b), count(c), count(bo), count(*) FROM {table} LIMIT 1')
        assert column_types(rs) == ['bigint'] * 5
        assert list(rs) == [(3, 1, 2, 2, 3)]

# min() and max() of a reversed (DESC) clustering column use the column's
# natural order, and return the non-reversed type.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_aggregate_minmax_reversed_type(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int, c timestamp, v int, PRIMARY KEY (p, c)',
                        'WITH CLUSTERING ORDER BY (c DESC)') as table:
        cql.execute(f'INSERT INTO {table} (p, c, v) VALUES (1, 1, 1)')
        cql.execute(f'INSERT INTO {table} (p, c, v) VALUES (1, 2, 1)')
        rs = cql.execute(f'SELECT min(c) FROM {table}')
        assert column_types(rs) == ['timestamp']
        assert list(rs) == [(datetime(1970, 1, 1, 0, 0, 0, 1000),)]
        rs = cql.execute(f'SELECT max(c) FROM {table}')
        assert column_types(rs) == ['timestamp']
        assert list(rs) == [(datetime(1970, 1, 1, 0, 0, 0, 2000),)]

# The driver returns sets re-sorted by Python, hiding the element order that
# Scylla sent, so return set cells undecoded (needs the pure-Python handler).
@contextmanager
def raw_set_cells(cql):
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(cql, 'client_protocol_handler', cassandra.protocol._ProtocolHandler)
        mp.setattr(SetType, 'from_binary', classmethod(lambda cls, byts, protocol_version: byts))
        yield

# min()/max() of a set compare sets lexicographically and return the elements
# in the set's (signed int, unsigned blob) order. Reproduces #6768.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
def test_aggregate_minmax_set_bytes(cql, test_keyspace):
    if is_cassandra_older_than(cql, (5, 0)):
        pytest.skip('Cassandra supports min()/max() of a set only since 5.0')
    with new_test_table(cql, test_keyspace, 'id int PRIMARY KEY, s1 set<int>, s2 set<blob>') as table:
        cql.execute(f'INSERT INTO {table} (id, s1, s2) VALUES (1, {{-1, 1}}, {{0xff, 0x01}})')
        cql.execute(f'INSERT INTO {table} (id, s1, s2) VALUES (2, {{-2, 2}}, {{0xfe, 0x02}})')
        with raw_set_cells(cql):
            rs = cql.execute(f'SELECT max(s1), max(s2) FROM {table}')
            assert column_types(rs) == ['set<int>', 'set<blob>']
            # {-1, 1} and {0x02, 0xfe}
            assert list(rs) == [(bytes.fromhex('00000002' '00000004ffffffff' '0000000400000001'),
                                 bytes.fromhex('00000002' '0000000102' '00000001fe'))]
            rs = cql.execute(f'SELECT min(s1), min(s2) FROM {table}')
            assert column_types(rs) == ['set<int>', 'set<blob>']
            # {-2, 2} and {0x01, 0xff}
            assert list(rs) == [(bytes.fromhex('00000002' '00000004fffffffe' '0000000400000002'),
                                 bytes.fromhex('00000002' '0000000101' '00000001ff'))]
