# Copyright 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for SELECT's GROUP BY feature
#############################################################################

import pytest
from . import rest_api
from .util import new_test_table, is_scylla
from cassandra.protocol import InvalidRequest
from cassandra.query import SimpleStatement

# table1 has some pre-set data which the tests below SELECT on (the tests
# shouldn't write to it).
@pytest.fixture(scope="module")
def table1(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c1 int, c2 int, v int, PRIMARY KEY (p, c1, c2)",
                        extra="WITH default_time_to_live = 1000000") as table:
        stmt = cql.prepare(f'INSERT INTO {table} (p, c1, c2, v) VALUES (?, ?, ?, ?) USING TIMESTAMP ?')
        cql.execute(stmt, [0, 0, 0, 1, 100000001])
        cql.execute(stmt, [0, 0, 1, 2, 100000002])
        cql.execute(stmt, [0, 1, 0, 3, 100000003])
        cql.execute(stmt, [0, 1, 1, 4, 100000004])
        cql.execute(stmt, [1, 0, 0, 5, 100000005])
        cql.execute(stmt, [1, 0, 1, 6, 100000006])
        cql.execute(stmt, [1, 1, 0, 7, 100000007])
        cql.execute(stmt, [1, 1, 1, 8, 100000008])
        # FIXME: I would like to make the table read-only to prevent tests
        # from messing with it accidentally.
        yield table

### GROUP BY without aggregation:

# GROUP BY partition key picks a single row from each partition, the
# first row (in the clustering order).
def test_group_by_partition(cql, table1):
    assert {(0,0,0,1), (1,0,0,5)} == set(cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p'))

# Adding a LIMIT should be honored.
# Reproduces #17237 - more results than the limit were generated.
def test_group_by_partition_with_limit(cql, table1):
    # "LIMIT 1" should return only one of the two matches (0,0,0,1) and
    # (1,0,0,5). The partition key 1 happens to be the first one in
    # murmur3 order, so this is what should be returned.
    assert {(1,0,0,5)} == set(cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p LIMIT 1'))

def test_group_by_partition_count_with_limit(cql, test_keyspace):
    def execute_query(qry):
        # Test with a fetch size smaller than the number of rows in the result set
        stmt = cql.prepare(qry)
        stmt.fetch_size = 3
        return list(cql.execute(stmt))
    with new_test_table(cql, test_keyspace, "a int, b int, c int, PRIMARY KEY (a, b)") as table:
        # Insert a number rows into the table. 29, 31, 37, 41 as well as
        # 293, 317, 379, 419 are prime numbers and essentially magic numbers,
        # but they guaranteed to have no common factors with each other and
        # with LIMIT values we are going to use. They are also high enough to
        # avoid accidental collisions with the LIMIT values.
        for i in range(29):
            cql.execute(f"INSERT INTO {table} (a,b,c) VALUES (293,{i+1},293);");
        for i in range(31):
            cql.execute(f"INSERT INTO {table} (a,b,c) VALUES (317,{i+1},317);");
        for i in range(37):
            cql.execute(f"INSERT INTO {table} (a,b,c) VALUES (379,{i+1},379);");
        for i in range(41):
            cql.execute(f"INSERT INTO {table} (a,b,c) VALUES (419,{i+1},419);");

        assert [379, 293, 419, 317] == list(map(lambda x: x[0], execute_query(f'SELECT a FROM {table} GROUP BY a')))

        # Testing up to 5 to ensure that the correct results are returned if fewer
        # results are generated than the LIMIT
        for i in range(1,6):
            query_result = [x[0] for x in execute_query(f'SELECT a FROM {table} GROUP BY a LIMIT {i}')]
            assert query_result == [379, 293, 419, 317][:i]

        assert [37, 29, 41, 31] == [x[0] for x in execute_query(f'SELECT COUNT(a) FROM {table} GROUP BY a')]

        for i in range(1,5):
            assert [37, 29, 41, 31][:i] == [x[0] for x in execute_query(f'SELECT COUNT(a) FROM {table} GROUP BY a LIMIT {i}')]

# Try the same restricting the scan to a single partition instead of a
# whole-table scan. We should get just one row (the first row in the
# clustering order).
def test_group_by_partition_one_partition(cql, table1):
    assert {(0,0,0,1)} == set(cql.execute(f'SELECT p,c1,c2,v FROM {table1} WHERE p=0 GROUP BY p'))

# Same as previous test, but use ""SELECT *" instead of "SELECT p,c1,c2,v".
# This shouldn't make any difference, but reproduces bug #16531 where it did.
def test_group_by_partition_one_partition_star(cql, table1):
    assert {(0,0,0,1)} == set(cql.execute(f'SELECT * FROM {table1} WHERE p=0 GROUP BY p'))
    # Try the same with filtering, the GROUP BY should return the first row that
    # matches that filter.
    assert {(0,0,1,2)} == set(cql.execute(f'SELECT * FROM {table1} WHERE p=0 AND c2>0 GROUP BY p ALLOW FILTERING'))

# And if filtering excludes some rows, the GROUP BY should return the first
# row that matches the filter.
def test_group_by_partition_with_filtering(cql, table1):
    assert {(0,0,1,2), (1,0,1,6)} == set(cql.execute(f'SELECT p,c1,c2,v FROM {table1} WHERE c2>0 GROUP BY p ALLOW FILTERING'))

# Similarly, GROUP BY a partition key plus just a prefix of the clustering
# key retrieves the first row in each of the clustering ranges
def test_group_by_clustering_prefix(cql, table1):
    assert {(0,0,0,1), (0,1,0,3), (1,0,0,5), (1,1,0,7)} == set(cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p,c1'))
    # Try the same restricting the scan to a single partition instead of
    # a whole-table scan
    assert [(0,0,0,1), (0,1,0,3)] == list(cql.execute(f'SELECT p,c1,c2,v FROM {table1} WHERE p=0 GROUP BY p,c1'))

# Adding a LIMIT should be honored.
# Reproduces #5362 - fewer results than the limit were generated.
def test_group_by_clustering_prefix_with_limit(cql, table1):
    results = list(cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p,c1'))
    assert len(results) == 4
    for i in range(1,4):
        assert results[:i] == list(cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p,c1 LIMIT {i}'))

# Same as the above test, but also add paging, and check that the LIMIT
# is handled correctly (limits the total number of returned results)
@pytest.mark.xfail(reason="issue #5362")
def test_group_by_clustering_prefix_with_limit_and_paging(cql, table1):
    results = list(cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p,c1'))
    assert len(results) == 4
    stmt = cql.prepare(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p,c1 LIMIT ?')
    page_size = 1
    stmt.fetch_size = page_size
    for i in range(1,4):
        r = cql.execute(stmt, [i])
        # First page should only have page_size rows. Then finish reading all
        # the pages, and expect the LIMIT to have worked.
        assert len(r.current_rows) == page_size
        assert results[:i] == list(r)

# Adding a PER PARTITION LIMIT should be honored
# Reproduces #5363 - fewer results than the limit were generated
def test_group_by_clustering_prefix_with_pplimit(cql, table1):
    # Without per-partition limit we get 4 results, 2 from each partition:
    assert {(0,0,0,1), (0,1,0,3), (1,0,0,5), (1,1,0,7)} == set(cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p,c1'))
    # With per-partition limit of 2, no change:
    # But in issue #5363, we got here fewer results.
    assert {(0,0,0,1), (0,1,0,3), (1,0,0,5), (1,1,0,7)} == set(cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p,c1 PER PARTITION LIMIT 2'))
    # With per-partition limit of 1, we should get just two of the results -
    # the lower clustering key in each.
    assert {(0,0,0,1), (1,0,0,5)} == set(cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p,c1 PER PARTITION LIMIT 1'))

# GROUP BY the entire primary key doesn't really do anything, but is
# allowed
def test_group_by_entire_primary_key(cql, table1):
    assert [(0,0,0,1), (0,0,1,2), (0,1,0,3), (0,1,1,4)] == list(cql.execute(f'SELECT p,c1,c2,v FROM {table1} WHERE p=0 GROUP BY p,c1,c2'))

# GROUP BY can only be given the primary key columns in order - anything
# else is an error. If some of the key columns are restricted by equality,
# they can be skipped in GROUP BY:
def test_group_bad_columns(cql, table1):
    # non-existent column:
    with pytest.raises(InvalidRequest, match='zzz'):
        cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY zzz')
    # Legal primary key prefixes are (p), (p,c1) and (p,c1,c2), already
    # tested above. Other combinations or orders like (c1) or (c1, p) are
    # illegal.
    with pytest.raises(InvalidRequest, match='order'):
        cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY c1')
    with pytest.raises(InvalidRequest, match='order'):
        cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY c1,c2')
    with pytest.raises(InvalidRequest, match='order'):
        cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY p,c2')
    with pytest.raises(InvalidRequest, match='order'):
        cql.execute(f'SELECT p,c1,c2,v FROM {table1} GROUP BY c1,p')
    # Although we checked "GROUP BY c1" is not allowed, it becomes allowed
    # if p is restricted by equality
    assert [(0,0,0,1), (0,1,0,3)] == list(cql.execute(f'SELECT p,c1,c2,v FROM {table1} WHERE p=0 GROUP BY c1'))

### GROUP BY with aggregation. For example, when asking for count()
### we get a separate count for each group.
# NOTE: we have additional tests for combining aggregations and GROUP BY
# in test_aggregate.py - e.g., a test for #12477.
def test_group_by_count(cql, table1):
    assert {(0,4), (1,4)} == set(cql.execute(f'SELECT p,count(*) FROM {table1} GROUP BY p'))
    assert {(0,0,2), (0,1,2), (1,0,2), (1,1,2)} == set(cql.execute(f'SELECT p,c1,count(*) FROM {table1} GROUP BY p,c1'))
    assert {(0,0,0,1), (0,0,1,1), (0,1,0,1), (0,1,1,1), (1,0,0,1), (1,0,1,1), (1,1,0,1), (1,1,1,1)} == set(cql.execute(f'SELECT p,c1,c2,count(*) FROM {table1} GROUP BY p,c1,c2'))

# Adding a LIMIT should be honored.
# Reproduces #5361 - more results than the limit were generated (seems the
# limit was outright ignored).
def test_group_by_count_with_limit(cql, table1):
    results = list(cql.execute(f'SELECT p,c1,count(*) FROM {table1} GROUP BY p,c1'))
    assert len(results) == 4
    for i in range(1,4):
        assert results[:i] == list(cql.execute(f'SELECT p,c1,count(*) FROM {table1} GROUP BY p,c1 LIMIT {i}'))

# A grouped query with LIMIT should stop reading once LIMIT groups are
# complete. Each page is one read of the table on its replica.
# Regression test for SCYLLADB-4585.
def test_group_by_count_with_limit_stops_reading(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int, c int, PRIMARY KEY (p, c)") as table:
        insert = cql.prepare(f'INSERT INTO {table} (p, c) VALUES (1, ?)')
        for c in range(10):
            cql.execute(insert, [c])
        reads_before = rest_api.get_column_family_metric(cql, 'read', table)
        stmt = SimpleStatement(f'SELECT c, count(*) FROM {table} WHERE p = 1 GROUP BY c LIMIT 1', fetch_size=1)
        assert list(cql.execute(stmt)) == [(0, 1)]
        # Group 0 is complete once the second page starts group 1.
        assert rest_api.get_column_family_metric(cql, 'read', table) - reads_before == 2

# Adding a PER PARTITION LIMIT should be honored
# Reproduces #5363 - more results than the limit were generated
def test_group_by_count_with_pplimit(cql, table1):
    # Without per-partition limit we get 4 results, 2 from each partition:
    assert {(0,0,2), (0,1,2), (1,0,2), (1,1,2)} == set(cql.execute(f'SELECT p,c1,count(*) FROM {table1} GROUP BY p,c1'))
    # With per-partition limit of 2, no change:
    assert {(0,0,2), (0,1,2), (1,0,2), (1,1,2)} == set(cql.execute(f'SELECT p,c1,count(*) FROM {table1} GROUP BY p,c1 PER PARTITION LIMIT 2'))
    # With per-partition limit of 1, we should get just two of the results -
    # the lower clustering key in each.
    # In issue #5363 we wrongly got here all four results (the PER PARTITION
    # LIMIT appears to have been ignored)
    assert {(0,0,2), (1,0,2)} == set(cql.execute(f'SELECT p,c1,count(*) FROM {table1} GROUP BY p,c1 PER PARTITION LIMIT 1'))

def test_group_by_sum(cql, table1):
    assert {(0,10), (1,26)} == set(cql.execute(f'SELECT p,sum(v) FROM {table1} GROUP BY p'))
    assert {(0,0,3), (0,1,7), (1,0,11), (1,1,15)} == set(cql.execute(f'SELECT p,c1,sum(v) FROM {table1} GROUP BY p,c1'))
    assert {(0,0,0,1), (0,0,1,2), (0,1,0,3), (0,1,1,4), (1,0,0,5), (1,0,1,6), (1,1,0,7), (1,1,1,8)} == set(cql.execute(f'SELECT p,c1,c2,sum(v) FROM {table1} GROUP BY p,c1,c2'))

# If selecting both an aggregation and real columns, we get both the result
# from *one* of the group rows (the first row by clustering order), and the
# aggregation from all of them.
def test_group_by_v_and_sum(cql, table1):
    assert {(0,1,10), (1,5,26)} == set(cql.execute(f'SELECT p,v,sum(v) FROM {table1} GROUP BY p'))
    assert {(0,1,3), (0,3,7), (1,5,11), (1,7,15)} == set(cql.execute(f'SELECT p,v,sum(v) FROM {table1} GROUP BY p,c1'))
    assert {(0,1,1), (0,2,2), (0,3,3), (0,4,4), (1,5,5), (1,6,6), (1,7,7), (1,8,8)} == set(cql.execute(f'SELECT p,v,sum(v) FROM {table1} GROUP BY p,c1,c2'))

# Adding a LIMIT should be honored.
# Reproduces #5361 - more results than the limit were generated (seems the
# limit was outright ignored).
def test_group_by_v_and_sum_with_limit(cql, table1):
    results = list(cql.execute(f'SELECT p,v,sum(v) FROM {table1} GROUP BY p,c1'))
    assert len(results) == 4
    for i in range(1,4):
        assert results[:i] == list(cql.execute(f'SELECT p,v,sum(v) FROM {table1} GROUP BY p,c1 LIMIT {i}'))

# GROUP BY of a non-aggregated column qualified by ttl or writetime should work (#14715)
def test_group_by_non_aggregated_mutation_attribute_of_column(cql, table1):
    results = list(cql.execute(f'SELECT v, writetime(v), ttl(v) FROM {table1} GROUP BY p, c1'))
    assert len(results) == 4
    results = sorted(results, key=lambda row: row[0])
    assert [row[0] for row in results] == [1, 3, 5, 7]
    assert [row[1] for row in results] == [100000001, 100000003, 100000005, 100000007]
    assert all(row[2] > 900000 for row in results)

# This test is from cassandra_tests/validation/operations/select_group_by_test.py::testGroupByWithPaging()
# Reproduces #21267
def test_group_by_static_column(cql, test_keyspace):

    with new_test_table(cql, test_keyspace, "a int, b int, c int, s int static, d int, primary key (a, b, c)") as table:
        cql.execute(f'UPDATE {table} SET s = 3 WHERE a = 1;')
        cql.execute(f'UPDATE {table} SET s = 2 WHERE a = 2;')
        cql.execute(f'UPDATE {table} SET s = 3 WHERE a = 3;')
        cql.execute(f'UPDATE {table} SET s = 3 WHERE a = 4;')

        stmt = cql.prepare(f'INSERT INTO {table} (a, b, c, d) VALUES (?, ?, ?, ?)')
        cql.execute(stmt, [1, 2, 1, 3])
        cql.execute(stmt, [1, 2, 2, 6])
        cql.execute(stmt, [1, 4, 2, 12])
        cql.execute(stmt, [1, 4, 3, 6])
        cql.execute(stmt, [2, 2, 3, 3])
        cql.execute(stmt, [2, 4, 3, 6])
        cql.execute(stmt, [4, 8, 2, 12])

        result = cql.execute(f'SELECT a, b, s, count(b), count(s) FROM {table} WHERE a = 3 GROUP BY a')
        # This is the expected and correct result of the query:
        assert {(3, None, 3, 0, 1)} == set(result)

        # When we remove the WHERE clause, we get all the rows. Partition a=3
        # is static-only and must not inherit b/count(b) from the preceding
        # partition (a=4) in sort order.
        result = cql.execute(f'SELECT a, b, s, count(b), count(s) FROM {table} GROUP BY a')
        assert {(1, 2, 3, 4, 4), (2, 2, 2, 2, 2), (4, 8, 3, 1, 1), (3, None, 3, 0, 1)} == set(result)

        # Same thing with the grouping column omitted from the selection: the
        # static-only partition a=3 must still report b as null.
        result = cql.execute(f'SELECT b, s, count(b), count(s) FROM {table} GROUP BY a')
        assert {(2, 3, 4, 4), (2, 2, 2, 2), (8, 3, 1, 1), (None, 3, 0, 1)} == set(result)


# NOTE: we have tests for the combination of GROUP BY and SELECT DISTINCT
# in test_distinct.py (reproducing issue #12479).

# Test which columns GROUP BY accepts, and in which order: primary-key columns in
# their order in the key, except that those restricted by equality can be skipped.
def test_group_by_syntax(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, p2 int, c1 int, c2 int, c3 int, npk int, primary key((p1, p2), c1, c2, c3)") as t1, \
         new_test_table(cql, test_keyspace, "p1 int, p2 int, p3 int, npk int, primary key((p1, p2, p3))") as t2:
        # Must parse correctly:
        for q in [f"select count(c1) from {t1} group by p1, p2",
                  f"select count(c1) from {t1} group by p1, p2, c1",
                  f"select sum(c2) from {t1} group by p1, p2",
                  f'select avg(npk) from {t1} group by "p1", "p2"',
                  f"select sum(p2) from {t1} group by p1, p2, c1, c2, c3",
                  f"select count(npk) from {t1} where p1=1 and p2=1 group by c1, c2 order by c1 allow filtering",
                  f"select c2 from {t1} where p2=2 group by p1, c1 allow filtering",
                  f"select npk from {t1} where p2=2 group by p1, p2, c1 allow filtering",
                  f"select p1 from {t2} group by p1, p2, p3",
                  f"select * from {t2} where p1=1 group by p1, p2, p3 allow filtering",
                  f"select * from {t2} where p1=1 group by p2, p3 allow filtering",
                  f"select * from {t2} where p1=1 and p2=2 and p3=3 group by p1, p2, p3 allow filtering",
                  f"select * from {t2} where p1=1 and p2=2 and p3=3 group by p3 allow filtering",
                  f"select * from {t1} where p1>0 and p2=0 group by p1, c1 allow filtering"]:
            cql.execute(q)

        def check_error(q, msg):
            with pytest.raises(InvalidRequest, match=msg):
                cql.execute(q)
        # Cassandra words these two errors differently.
        unknown = "unknown column" if is_scylla(cql) else "Undefined column name"
        non_primary = "non-primary-key" if is_scylla(cql) else "columns of the PRIMARY KEY"
        order, partition = "order", "partition key"
        # Flag invalid columns in GROUP BY:
        check_error(f"select * from {t1} group by xyz", unknown)
        check_error(f"select * from {t1} group by p1, xyz", unknown)
        check_error(f"select * from {t1} group by npk", non_primary)
        check_error(f"select * from {t1} group by p1, npk", non_primary)
        # Even when GROUP BY lists all primary-key columns:
        check_error(f"select * from {t1} group by p1, p2, c1, c2, c3, foo", unknown)
        check_error(f"select * from {t1} group by p1, p2, c1, c2, c3, npk", non_primary)
        # Even when the entire primary key is equality-restricted:
        check_error(f"select * from {t2} where p1=1 and p2=2 and p3=3 group by npk allow filtering", non_primary)
        # Flag invalid column order:
        check_error(f"select * from {t1} group by p2, p1", order)
        check_error(f"select * from {t1} where p1=1 group by p2, c2 allow filtering", order)
        # Even with equality restrictions:
        check_error(f"select * from {t2} where p1=1 group by p3 allow filtering", order)
        check_error(f"select * from {t2} where p1=1 group by p2, p1 allow filtering", order)
        check_error(f"select * from {t2} where p2=2 group by p1, p3, p2 allow filtering", order)
        check_error(f"select * from {t2} where p1=1 and p2=2 and p3=3 group by p2, p1 allow filtering", order)
        # And with non-equality restrictions:
        check_error(f"select * from {t1} where p1 > 0 group by p2 allow filtering", order)
        check_error(f"select * from {t1} where (c1,c2) > (0,0) group by p1, p2, c3 allow filtering", order)
        check_error(f"select * from {t1} where p1>0 and p2=0 group by c1 allow filtering", order)
        # Even when GROUP BY lists all primary-key columns:
        check_error(f"select * from {t2} group by p1, p2, p2, p3", order)
        check_error(f"select * from {t2} group by p1, p2, p3, p1", order)
        # GROUP BY must list the entire partition key:
        check_error(f"select * from {t2} group by p1, p2", partition)
        check_error(f"select * from {t2} group by p1", partition)
        check_error(f"select * from {t1} group by p1", partition)

# Test that a repeated GROUP BY column is also flagged in a table with only partition-key columns.
def test_group_by_syntax_no_value_columns(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, p2 int, p3 int, primary key((p1, p2, p3))") as t:
        with pytest.raises(InvalidRequest, match="order"):
            cql.execute(f"select * from {t} group by p1, p2, p3, p1")

# Each expected row is the selection followed by the columns in "keys". The plain query
# groups via hidden key columns; selecting the keys reuses the selected ones.
def assert_grouped(cql, sel, rest, keys, expected):
    assert sorted(cql.execute(f"select {sel}, {keys} {rest}")) == sorted(expected)
    assert sorted(cql.execute(f"select {sel} {rest}")) == sorted(r[:1] for r in expected)

# Test aggregation of groups when the partition key is a single column.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_group_by_aggregate_single_key(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, n int") as t:
        cql.execute(f"insert into {t} (p, n) values (1, 10)")
        assert_grouped(cql, "sum(n)", f"from {t} group by p", "p", [(10, 1)])
        assert_grouped(cql, "avg(n)", f"from {t} group by p", "p", [(10, 1)])
        assert_grouped(cql, "count(n)", f"from {t} group by p", "p", [(1, 1)])
        cql.execute(f"insert into {t} (p, n) values (2, 20)")
        assert_grouped(cql, "sum(n)", f"from {t} group by p", "p", [(10, 1), (20, 2)])
        assert_grouped(cql, "avg(n)", f"from {t} group by p", "p", [(20, 2), (10, 1)])
        assert_grouped(cql, "count(n)", f"from {t} group by p", "p", [(1, 2), (1, 1)])

# Test aggregation of groups when the primary key is a multi-column partition key.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_group_by_aggregate_partition_only(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, p2 int, p3 int, v int, primary key((p1, p2, p3))") as t:
        all_keys = f"from {t} group by p1, p2, p3"
        cql.execute(f"insert into {t} (p1, p2, p3, v) values (1, 1, 1, 100)")
        assert_grouped(cql, "sum(v)", all_keys, "p1, p2, p3", [(100, 1, 1, 1)])
        cql.execute(f"insert into {t} (p1, p2, p3, v) values (1, 2, 1, 100)")
        assert_grouped(cql, "sum(v)", all_keys, "p1, p2, p3", [(100, 1, 1, 1), (100, 1, 2, 1)])
        assert_grouped(cql, "sum(v)", f"from {t} where p2=2 group by p1, p3 allow filtering", "p2, p1, p3",
                       [(100, 2, 1, 1)])
        cql.execute(f"insert into {t} (p1, p2, p3, v) values (1, 2, 2, 100)")
        assert_grouped(cql, "sum(v)", all_keys, "p1, p2, p3", [(100, 1, 1, 1), (100, 1, 2, 1), (100, 1, 2, 2)])
        cql.execute(f"delete from {t} where p1=1 and p2=1 and p3=1")
        assert_grouped(cql, "sum(v)", all_keys, "p1, p2, p3", [(100, 1, 2, 1), (100, 1, 2, 2)])

# Test aggregation of groups by partition, by clustering prefix, and by row.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_group_by_aggregate_clustering(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p1 int, c1 int, c2 int, v int, primary key((p1), c1, c2)") as t:
        for p1, c1, c2 in [(1, 1, 1), (1, 1, 2), (1, 1, 3), (2, 1, 1), (2, 2, 2)]:
            cql.execute(f"insert into {t} (p1, c1, c2, v) values ({p1}, {c1}, {c2}, 100)")
        cql.execute(f"delete from {t} where p1=1 and c1=1 and c2 =3")
        assert_grouped(cql, "sum(v)", f"from {t} group by p1", "p1", [(200, 1), (200, 2)])
        assert_grouped(cql, "sum(v)", f"from {t} group by p1, c1", "p1, c1",
                       [(200, 1, 1), (100, 2, 1), (100, 2, 2)])
        assert_grouped(cql, "sum(v)", f"from {t} where p1=1 and c1=1 group by c2 allow filtering", "c2",
                       [(100, 1), (100, 2)])
        assert_grouped(cql, "sum(v)", f"from {t} group by p1, c1, c2", "p1, c1, c2",
                       [(100, 1, 1, 1), (100, 1, 1, 2), (100, 2, 1, 1), (100, 2, 2, 2)])

# Test GROUP BY on text keys: long, empty, and different ones whose
# concatenation is the same ("ab"+"cd" and "abc"+"d").
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_group_by_text_key(cql, test_keyspace):
    long_key = "123456789012345678901234567890123"
    with new_test_table(cql, test_keyspace, "p text, c text, v int, primary key(p, c)") as t:
        for p, c, v in [(long_key, "1", 100), (long_key, "2", 200), (long_key, "3", 300),
                        (long_key + "abc", "1", 150), (long_key + "abc", "2", 250), ("ab", "cd", 310), ("abc", "d", 420)]:
            cql.execute(f"insert into {t} (p, c, v) values ('{p}', '{c}', {v})")
        assert_grouped(cql, "sum(v)", f"from {t} group by p", "p",
                       [(600, long_key), (400, long_key + "abc"), (310, "ab"), (420, "abc")])
        assert_grouped(cql, "sum(v)", f"from {t} where p in ('ab','abc') group by p, c allow filtering", "p, c",
                       [(310, "ab", "cd"), (420, "abc", "d")])
        assert_grouped(cql, "sum(v)", f"from {t} where p='{long_key}' group by c", "c",
                       [(100, "1"), (200, "2"), (300, "3")])
    with new_test_table(cql, test_keyspace, "p text, c1 text, c2 text, v int, primary key(p, c1, c2)") as t2:
        for c1, c2, v in [("", "", 10), ("", "b", 20), ("a", "", 30), ("a", "b", 40)]:
            cql.execute(f"insert into {t2} (p, c1, c2, v) values (' ', '{c1}', '{c2}', {v})")
        assert_grouped(cql, "avg(v)", f"from {t2} group by p", "p", [(25, " ")])
        assert_grouped(cql, "avg(v)", f"from {t2} group by p, c1", "p, c1", [(15, " ", ""), (35, " ", "a")])
        assert_grouped(cql, "sum(v)", f"from {t2} where c1='' group by p, c2 allow filtering", "p, c2",
                       [(10, " ", ""), (20, " ", "b")])

# Test that without aggregation, GROUP BY returns the first row of each group.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_group_by_non_aggregate(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, n int, primary key(p, c)") as t:
        rest = f"from {t} group by p"
        cql.execute(f"insert into {t} (p, c, n) values (1, 1, 11)")
        assert_grouped(cql, "n", rest, "p", [(11, 1)])
        cql.execute(f"insert into {t} (p, c, n) values (2, 1, 21)")
        assert_grouped(cql, "n", rest, "p", [(11, 1), (21, 2)])
        cql.execute(f"delete from {t} where p=1")
        assert_grouped(cql, "n", rest, "p", [(21, 2)])
        for c in range(1, 4):
            cql.execute(f"insert into {t} (p, c, n) values (1, {c}, {10 + c})")
        assert_grouped(cql, "n", rest, "p", [(11, 1), (21, 2)])

# Test GROUP BY on a clustering column of a partition which has only a static row.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_group_by_null_clustering(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int, c int, sv int static, primary key(p, c)") as t:
        cql.execute(f"insert into {t} (p, sv) values (1, 100)")
        # A static-only partition groups under a null clustering key.
        assert_grouped(cql, "sv", f"from {t} where p=1 group by c", "c", [(100, None)])
