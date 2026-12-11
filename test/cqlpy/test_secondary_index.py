# Copyright 2020-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for secondary indexes

import json
import random
import itertools
import time
import tempfile
import pytest
import os
from contextlib import ExitStack, contextmanager
from . import rest_api
from . import nodetool
from test.pylib.skip_types import skip_env
from cassandra.protocol import InvalidRequest, ConfigurationException, ReadFailure
from cassandra.query import SimpleStatement
from .cassandra_tests.porting import assert_rows, assert_row_count, assert_rows_ignoring_order

from .util import new_test_table, new_test_keyspace, new_cql, unique_name, unique_key_int, is_scylla, ScyllaMetrics, config_value_context, paging_plan_rederivations

# A reproducer for issue #7443: Normally, when the entire table is SELECTed,
# the partitions are returned sorted by the partitions' token. When there
# is filtering, this order is not expected to change. Furthermore, when this
# filtering happens to use a secondary index, again the order is not expected
# to change.
def test_partition_order_with_si(cql, test_keyspace):
    schema = 'pk int, x int, PRIMARY KEY ((pk))'
    with new_test_table(cql, test_keyspace, schema) as table:
        # Insert 20 partitions, all of them with x=1 so that filtering by x=1
        # will yield the same 20 partitions:
        N = 20
        stmt = cql.prepare('INSERT INTO '+table+' (pk, x) VALUES (?, ?)')
        for i in range(N):
            cql.execute(stmt, [i, 1])
        # SELECT all the rows, and verify they are returned in increasing
        # partition token order (note that the token is a *signed* number):
        tokens = [row.system_token_pk for row in cql.execute('SELECT token(pk) FROM '+table)]
        assert len(tokens) == N
        assert sorted(tokens) == tokens
        # Now select all the partitions with filtering of x=1. Since all
        # rows have x=1, this shouldn't change the list of matching rows, and
        # also shouldn't check their order:
        tokens1 = [row.system_token_pk for row in cql.execute('SELECT token(pk) FROM '+table+' WHERE x=1 ALLOW FILTERING')]
        assert tokens1 == tokens
        # Now add an index on x, which allows implementing the "x=1"
        # restriction differently. With the index, "ALLOW FILTERING" is
        # no longer necessary. But the order of the results should
        # still not change. Issue #7443 is about the order changing here.
        cql.execute('CREATE INDEX ON '+table+'(x)')
        # "CREATE INDEX" does not wait until the index is actually available
        # for use. Reads immediately after the CREATE INDEX may fail or return
        # partial results. So let's retry until reads resume working:
        for i in range(100):
            try:
                tokens2 = [row.system_token_pk for row in cql.execute('SELECT token(pk) FROM '+table+' WHERE x=1')]
                if len(tokens2) == N:
                    break
            except ReadFailure:
                pass
            time.sleep(0.1)
        assert tokens2 == tokens

# Test which ensures that indexes for a query are picked by the order in which
# they appear in restrictions. That way, users can deterministically pick
# which indexes are used for which queries.
# Note that the order of picking indexing is not set in stone and may be
# subject to change - in which case this test case should be amended as well.
# The order tested in this case was decided as a good first step in issue
# #7969, but it's possible that it will eventually be implemented another
# way, e.g. dynamically based on estimated query selectivity statistics.
# In any case, the order must be consistent across coordinators and time
# (and upgrades...) to allow paged queries that use an index to continue.
# Ref: #7969
def test_order_of_indexes(scylla_only, cql, test_keyspace):
    schema = 'p int primary key, v1 int, v2 int, v3 int'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX my_v3_idx ON {table}(v3)")
        cql.execute(f"CREATE INDEX my_v1_idx ON {table}(v1)")
        cql.execute(f"CREATE INDEX my_v2_idx ON {table}((p),v2)")
        # All queries below should use the first index they find in the list
        # of restrictions. Tracing information will be consulted to ensure
        # it's true. Currently some of the cases below succeed, because the
        # order is not well defined (and may, for instance, change upon
        # server restart), but some of them fail. Once a proper ordering
        # is implemented, all cases below should succeed.
        def index_used(query, index_name):
            assert any([index_name in event.description for event in cql.execute(query, trace=True).get_query_trace().events])
        index_used(f"SELECT * FROM {table} WHERE v3 = 1", "my_v3_idx")
        index_used(f"SELECT * FROM {table} WHERE v3 = 1 and v1 = 2 allow filtering", "my_v3_idx")
        index_used(f"SELECT * FROM {table} WHERE p = 1 and v1 = 1 and v3 = 2 allow filtering", "my_v1_idx")
        index_used(f"SELECT * FROM {table} WHERE p = 1 and v3 = 1 and v1 = 2 allow filtering", "my_v3_idx")
        # Local indexes are still skipped if they cannot be used
        index_used(f"SELECT * FROM {table} WHERE v2 = 1 and v1 = 2 allow filtering", "my_v1_idx")
        index_used(f"SELECT * FROM {table} WHERE v2 = 1 and v3 = 2 and v1 = 3 allow filtering", "my_v3_idx")
        index_used(f"SELECT * FROM {table} WHERE v1 = 1 and v2 = 2 and v3 = 3 allow filtering", "my_v1_idx")
        # Local indexes are still preferred over global ones, if they can be used
        index_used(f"SELECT * FROM {table} WHERE p = 1 and v1 = 1 and v3 = 2 and v2 = 2 allow filtering", "my_v2_idx")
        index_used(f"SELECT * FROM {table} WHERE p = 1 and v2 = 1 and v1 = 2 allow filtering", "my_v2_idx")

# Indexes can be created without an explicit name, in which case a default name is chosen.
# However, due to #8620 it was possible to break the index creation mechanism by creating
# a properly named regular table, which conflicts with the generated index name.
def test_create_unnamed_index_when_its_name_is_taken(cql, test_keyspace):
    schema = 'p int primary key, v int'
    with new_test_table(cql, test_keyspace, schema) as table:
        try:
            cql.execute(f"CREATE TABLE {table}_v_idx_index (i_do_not_exist_in_the_base_table int primary key)")
            # Creating an index should succeed, even though its default name is taken
            # by the table above
            cql.execute(f"CREATE INDEX ON {table}(v)")
        finally:
            cql.execute(f"DROP TABLE {table}_v_idx_index")

# Indexed created with an explicit name cause a materialized view to be created,
# and this view has a specific name - <index-name>_index. If there happens to be
# a regular table (or another view) named just like that, index creation should fail.
def test_create_named_index_when_its_name_is_taken(scylla_only, cql, test_keyspace):
    schema = 'p int primary key, v int'
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        try:
            cql.execute(f"CREATE TABLE {test_keyspace}.{index_name}_index (i_do_not_exist_in_the_base_table int primary key)")
            # Creating an index should fail, because it's impossible to create
            # its underlying materialized view, because its name is taken by a regular table
            with pytest.raises(InvalidRequest, match="already exists"):
                cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        finally:
            cql.execute(f"DROP TABLE {test_keyspace}.{index_name}_index")

# Tests for CREATE INDEX IF NOT EXISTS
# Reproduces issue #8717.
def test_create_index_if_not_exists(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int primary key, v int') as table:
        cql.execute(f"CREATE INDEX ON {table}(v)")
        # Can't create the same index again without "IF NOT EXISTS", but can
        # do it with "IF NOT EXISTS":
        with pytest.raises(InvalidRequest, match="duplicate"):
            cql.execute(f"CREATE INDEX ON {table}(v)")
        cql.execute(f"CREATE INDEX IF NOT EXISTS ON {table}(v)")
        cql.execute(f"DROP INDEX {test_keyspace}.{table.split('.')[1]}_v_idx")

        # Now test the same thing for named indexes. This is what broke in #8717:
        cql.execute(f"CREATE INDEX xyz ON {table}(v)")
        with pytest.raises(InvalidRequest, match="already exists"):
            cql.execute(f"CREATE INDEX xyz ON {table}(v)")
        cql.execute(f"CREATE INDEX IF NOT EXISTS xyz ON {table}(v)")
        cql.execute(f"DROP INDEX {test_keyspace}.xyz")

        # Exactly the same with non-lower case name.
        cql.execute(f'CREATE INDEX "CamelCase" ON {table}(v)')
        with pytest.raises(InvalidRequest, match="already exists"):
            cql.execute(f'CREATE INDEX "CamelCase" ON {table}(v)')
        cql.execute(f'CREATE INDEX IF NOT EXISTS "CamelCase" ON {table}(v)')
        cql.execute(f'DROP INDEX {test_keyspace}."CamelCase"')

        # Trying to create an index for an attribute that's already indexed,
        # but with a different name. The "IF NOT EXISTS" appears to succeed
        # in this case, but does not actually create the new index name -
        # only the old one remains.
        cql.execute(f"CREATE INDEX xyz ON {table}(v)")
        with pytest.raises(InvalidRequest, match="duplicate"):
            cql.execute(f"CREATE INDEX abc ON {table}(v)")
        cql.execute(f"CREATE INDEX IF NOT EXISTS abc ON {table}(v)")
        with pytest.raises(InvalidRequest):
            cql.execute(f"DROP INDEX {test_keyspace}.abc")
        cql.execute(f"DROP INDEX {test_keyspace}.xyz")

# Another test for CREATE INDEX IF NOT EXISTS: Checks what happens if an index
# with the given *name* already exists, but it's a different index than the
# one requested, i.e.,
#    CREATE INDEX xyz ON tbl(a)
#    CREATE INDEX IF NOT EXIST xyz ON tbl(b)
# Should the second command
# 1. Silently do nothing (because xyz already exists),
# 2. or try to create an index (because an index on tbl(b) doesn't yet exist)
#    and visibly fail when it can't because the name is already taken?
# Cassandra chose the first behavior (silently do nothing), Scylla chose the
# second behavior. We consider Cassandra's behavior to be *wrong* and
# unhelpful - the intention of the user was ensure that an index tbl(b)
# (an index on column b of table tbl) exists, and if we can't, an error
# message is better than silently doing nothing.
# So this test is marked "cassandra_bug" - passes on Scylla and xfails on
# Cassandra.
# Reproduces issue #9182
def test_create_index_if_not_exists2(cql, test_keyspace, cassandra_bug):
    with new_test_table(cql, test_keyspace, 'p int primary key, v1 int, v2 int') as table:
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v1)")
        # Obviously can't create a different index with the same name:
        with pytest.raises(InvalidRequest, match="already exists"):
            cql.execute(f"CREATE INDEX {index_name} ON {table}(v2)")
        # Even with "IF NOT EXISTS" we still get a failure. An index for
        # {table}(v2) does not yet exist, so the index creation is attempted.
        with pytest.raises(InvalidRequest, match="already exists"):
            cql.execute(f"CREATE INDEX IF NOT EXISTS {index_name} ON {table}(v2)")

# Verify that oversized index names are cleanly rejected as InvalidRequest.
# Cassandra doesn't validate the name's length, so the CREATE INDEX request
# fails on the filesystem name length limit with an internal server error
# instead of a clean InvalidRequest. Hence this test is marked
# "cassandra_bug" - passes on Scylla and xfails on Cassandra.
# Reproduces issue #20755
def test_create_index_oversized_name(cql, test_keyspace, cassandra_bug):
    with new_test_table(cql, test_keyspace, 'p int primary key, v int') as table:
        index_name = 'x'*500
        with pytest.raises((InvalidRequest, ConfigurationException)):
            cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")

# Test that the paging state works properly for indexes on tables
# with descending clustering order. There was a problem with indexes
# created on clustering keys with DESC clustering order - they are represented
# as "reverse" types internally and Scylla assertions failed that the base type
# is different from the underlying view type, even though, from the perspective
# of deserialization, they're equal. Issue #8666
def test_paging_with_desc_clustering_order(cql, test_keyspace):
    schema = 'p int, c int, primary key (p,c)'
    extra = 'with clustering order by (c desc)'
    with new_test_table(cql, test_keyspace, schema, extra) as table:
        cql.execute(f"CREATE INDEX ON {table}(c)")
        for i in range(3):
            cql.execute(f"INSERT INTO {table}(p,c) VALUES ({i}, 42)")
        stmt = SimpleStatement(f"SELECT * FROM {table} WHERE c = 42", fetch_size=1)
        assert len([row for row in cql.execute(stmt)]) == 3

# The following test is similar to the above, except that the reversed type
# is not of the indexed column itself - but it's still part of the index's
# materialized view (because it's part of the key), and we use SELECT DISTINCT
# instead of SELECT. This reproduces Scylla Enterprise issue #2449,
# and is a regression test for commit c8653d1321ca9ff5963f9e5479372a6000a0f096.
def test_paging_with_desc_clustering_order2(cql, test_keyspace):
    schema = 'p1 int, p2 int, c int, primary key ((p1,p2),c)'
    extra = 'with clustering order by (c desc)'
    with new_test_table(cql, test_keyspace, schema, extra) as table:
        cql.execute(f"CREATE INDEX ON {table}(p1)")
        for i in range(3):
            cql.execute(f"INSERT INTO {table}(p1,p2,c) VALUES (7, {i}, 42)")
        stmt = SimpleStatement(f"SELECT p1,p2 FROM {table} WHERE p1 = 7", fetch_size=1)
        assert len(list(cql.execute(stmt))) == 3
        # Reproduces Scylla Enterprise issue #2449:
        stmt = SimpleStatement(f"SELECT DISTINCT p1,p2 FROM {table} WHERE p1 = 7", fetch_size=1)
        assert len(list(cql.execute(stmt))) == 3

# Test that deleting a base partition works fine, even if it produces a large batch
# of individual view updates. Refs #8852 - view updates used to be applied with
# per-partition granularity, but after fixing the issue it's no longer the case,
# so a regression test is necessary. Scylla-only - relies on the underlying
# representation of the index table.
def test_partition_deletion(cql, test_keyspace, scylla_only):
    schema = 'p int, c1 int, c2 int, v int, primary key (p,c1,c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(c1)")
        prep = cql.prepare(f"INSERT INTO {table}(p,c1,c2) VALUES (1, ?, 1)")
        for i in range(1342):
            cql.execute(prep, [i])
        cql.execute(f"DELETE FROM {table} WHERE p = 1")
        res = [row for row in cql.execute(f"SELECT * FROM {table}_c1_idx_index")]
        assert len(res) == 0

# Test that deleting a clustering range works fine, even if it produces a large batch
# of individual view updates. Refs #8852 - view updates used to be applied with
# per-partition granularity, but after fixing the issue it's no longer the case,
# so a regression test is necessary. Scylla-only - relies on the underlying
# representation of the index table.
def test_range_deletion(cql, test_keyspace, scylla_only):
    schema = 'p int, c1 int, c2 int, v int, primary key (p,c1,c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(c1)")
        prep = cql.prepare(f"INSERT INTO {table}(p,c1,c2) VALUES (1, ?, 1)")
        for i in range(1342):
            cql.execute(prep, [i])
        cql.execute(f"DELETE FROM {table} WHERE p = 1 AND c1 > 5 and c1 < 846")
        res = [row.c1 for row in cql.execute(f"SELECT * FROM {table}_c1_idx_index")]
        assert sorted(res) == [x for x in range(1342) if x <= 5 or x >= 846]

# Reproduces #8627:
# Test that trying to insert a value for an indexed column that exceeds 64KiB fails,
# because this value is too large to be written as a key in the underlying index
@pytest.mark.xfail(reason="issue #8627")
def test_too_large_indexed_value(cql, test_keyspace):
    schema = 'p int, c int, v text, primary key (p,c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(v)")
        big = 'x'*66536
        with pytest.raises(InvalidRequest, match='size'):
            cql.execute(f"INSERT INTO {table}(p,c,v) VALUES (0,1,'{big}')")

# Similar to the above test (test_too_large_indexed_value) but when indexing
# keys of collection. Modern Cassandra, and Scylla, allow collection keys
# and values to be up to 2GB, but the keys written to an index are limited
# to 64 KB. When a collection is indexed, the insertion of oversized elements
# should fail cleanly at the time of write.
# Reproduces #8627
@pytest.mark.xfail(reason="issue #8627")
def test_too_large_indexed_collection_value(cql, test_keyspace):
    schema = 'p int, c int, m map<text,text>, primary key (p,c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(values(m))")
        cql.execute(f"CREATE INDEX ON {table}(keys(m))")
        big = 'x'*66536
        with pytest.raises(InvalidRequest, match='size'):
            cql.execute(f"INSERT INTO {table}(p,c,m) VALUES (0,1,{{'hi': '{big}'}})")
        with pytest.raises(InvalidRequest, match='size'):
            cql.execute(f"INSERT INTO {table}(p,c,m) VALUES (0,1,{{'{big}': 'hi'}})")

# Reproduces #8627:
# Same as test_too_large_indexed_value above, just check adding an index
# to a table with pre-existing data. The background index-building process
# cannot return an error to the user, but we do expect it to skip the
# problematic row and continue to complete the rest of the index build.
def test_too_large_indexed_value_build(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int primary key, v text') as table:
        # No index yet - a "big" value in v is perfectly fine:
        stmt = cql.prepare(f'INSERT INTO {table} (p,v) VALUES (?, ?)')
        for i in range(30):
            cql.execute(stmt, [i, str(i)])
        big = 'x'*66536
        cql.execute(stmt, [30, big])
        assert [(30,big)] == list(cql.execute(f'SELECT * FROM {table} WHERE p=30'))
        # Create an index on v as the new key. The background index-building
        # process should start promptly.
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        # Wait for the background index building to complete. If the big key
        # causes the index build to hang, this wait_for_index() will timeout
        # and the test will fail.
        wait_for_index(cql, test_keyspace, index_name)
        # At this point, the index build should have completed. The "big"
        # key cannot be searched (trying it results in an InvalidRequest), but
        # all other keys should be searchable:
        read = cql.prepare(f'SELECT * FROM {table} WHERE v = ?')
        with pytest.raises(InvalidRequest):
            cql.execute(read, [big])
        for i in range(30):
            assert list(cql.execute(read, [str(i)]))

# Selecting values using only clustering key should require filtering, but work correctly
# Reproduces issue #8991
def test_filter_cluster_key(cql, test_keyspace):
    schema = 'p int, c1 int, c2 int, primary key (p, c1, c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(c2)")
        cql.execute(f"INSERT INTO {table} (p, c1, c2) VALUES (0, 1, 1)")
        cql.execute(f"INSERT INTO {table} (p, c1, c2) VALUES (0, 0, 1)")
        
        stmt = SimpleStatement(f"SELECT c1, c2 FROM {table} WHERE c1 = 1 and c2 = 1 ALLOW FILTERING")
        rows = cql.execute(stmt)
        assert_rows(rows, [1, 1])

# Reproduces #8627:
# Reproduced #13548:
# Insert a string with > 64K characters (reproducing issue #8627 - see other tests reproducing it),
# which causes the view builder to never finish.
# If Scylla is run with `--enable-keyspace-column-family-metrics 1` cmd line param,
# and we immediately recreate the table (drop and create),
# an "old" table's object in memory won't get deallocated before the "new" table's object is created,
# which raised a seastar::metrics::double_registration exception
def test_instant_table_recreation(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int primary key, v text') as table:
        insert_statement = cql.prepare(f'INSERT INTO {table} (p,v) VALUES (?, ?)')
        big_string = 'x'*66536
        cql.execute(insert_statement, [0, big_string])
        cql.execute(f"CREATE INDEX ON {table}(v)")
    # going out of scope DROPs the above table. Create another table with the same name:
    with new_test_table(cql, test_keyspace, 'p int primary key, v text') as table:
        pass

# Selecting *only* an indexed clustering key does not require filtering, it's
# a full-index scan (the amount of output is proportional to the read).
# Additionally, with unnecessary parentheses the query also works, and isn't
# handled like a multi-column restriction (reproduces #13250).
@pytest.mark.xfail(reason="issue #13250")
def test_index_scan_multicolumn_syntax(cql, test_keyspace):
    schema = 'p int, c1 int, c2 int, primary key (p, c1, c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(c1)")
        cql.execute(f"CREATE INDEX ON {table}(c2)")
        cql.execute(f"INSERT INTO {table} (p, c1, c2) VALUES (0, 1, 1)")
        cql.execute(f"INSERT INTO {table} (p, c1, c2) VALUES (0, 0, 1)")
        cql.execute(f"INSERT INTO {table} (p, c1, c2) VALUES (0, 1, 0)")
        assert [(0,), (1,)] == list(cql.execute(f'SELECT c2 FROM {table} WHERE c1 = 1'))
        assert [(0,), (1,)] == list(cql.execute(f'SELECT c1 FROM {table} WHERE c2 = 1'))
        # The query (c1) = (1) isn't a real multi-column restriction (it
        # should mean the same as c1=1) so it can use the index - and work
        # without ALLOW FILTERING. Reproduces #13250:
        assert [(0,), (1,)] == list(cql.execute(f'SELECT c2 FROM {table} WHERE (c1) = (1)'))
        # The query (c2) = (1) isn't a real multi-column restriction (it
        # should mean the same as c2=1) so it should be allowed despite
        # missing a restriction on c1. In our case c2=1 is allowed because
        # c2 is indexed. Reproduces #13250:
        assert [(0,), (1,)] == list(cql.execute(f'SELECT c1 FROM {table} WHERE (c2) = (1)'))

def test_multi_column_with_regular_index(cql, test_keyspace):
    """Reproduces #9085."""
    with new_test_table(cql, test_keyspace, 'p int, c1 int, c2 int, r int, primary key(p,c1,c2)') as tbl:
        cql.execute(f'CREATE INDEX ON {tbl}(r)')
        cql.execute(f'INSERT INTO {tbl}(p, c1, c2, r) VALUES (1, 1, 1, 0)')
        cql.execute(f'INSERT INTO {tbl}(p, c1, c2, r) VALUES (1, 1, 2, 1)')
        cql.execute(f'INSERT INTO {tbl}(p, c1, c2, r) VALUES (1, 2, 1, 0)')
        assert_rows(cql.execute(f'SELECT c1 FROM {tbl} WHERE (c1,c2)<(2,0) AND r=0 ALLOW FILTERING'), [1])
        assert_rows(cql.execute(f'SELECT c1 FROM {tbl} WHERE p=1 AND (c1,c2)<(2,0) AND r=0 ALLOW FILTERING'), [1])

# Test that indexing an *empty string* works as expected. There is nothing
# wrong or unusual about an empty string, and it should be supported just
# like any other string.
# Reproduces issue #9364
def test_index_empty_string(cql, test_keyspace):
    schema = 'p int, v text, primary key (p)'
    # Searching for v='' without an index (with ALLOW FILTERING), works
    # as expected:
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, 'hello')")
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (2, '')")
        assert_rows(cql.execute(f"SELECT p FROM {table} WHERE v='' ALLOW FILTERING"), [2])
    # Now try the same thing with an index on v. ALLOW FILTERING should
    # no longer be needed, and the correct row should be found (in #9364
    # it wasn't). We create here a new table instead of adding an index to
    # the existing table to avoid the question of how will we know when the
    # new index is ready.
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(v)")
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, 'hello')")
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (2, '')")
        # The following assert fails in #9364:
        # Note that on a single-node cqlpy, index updates are
        # synchronous so we don't have to retry the SELECT.
        assert_rows(cql.execute(f"SELECT p FROM {table} WHERE v=''"), [2])

# Test that trying to delete an entry based on an indexed column
# does not cause the whole partition to be wiped. Refs #9495
def test_try_deleting_based_on_index_column(cql, test_keyspace):
    schema = 'p int, c1 int, c2 int, v int, primary key (p, c1, c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        for i in range(10):
            cql.execute(f"INSERT INTO {table} (p,c1,c2,v) VALUES (0,{i},{i},{i})")
        with pytest.raises(InvalidRequest):
            cql.execute(f"DELETE FROM {table} WHERE p = 0 AND c2 = 1500")
        assert_row_count(cql.execute(f"SELECT v FROM {table}"), 10)
        cql.execute(f"CREATE INDEX ON {table}(c2)")
        # Creating an index should *not* influence the fact that deletion
        # is not allowed
        with pytest.raises(InvalidRequest):
            cql.execute(f"DELETE FROM {table} WHERE p = 0 AND c2 = 1500")
        assert_row_count(cql.execute(f"SELECT v FROM {table}"), 10)

# Reproducer for issue #3403: A column name may contain all sorts of
# non-alphanumeric characters, including even "/". When an index is created,
# its default name - composed from the column name - may contain these
# characters and lead to problems - or at worst access to unintended file
# by using things like "../../.." in the column name.
def test_index_weird_chars_in_col_name(cql, test_keyspace):
    with tempfile.TemporaryDirectory() as tmpdir:
        # When issue #3403 exists, column name ../../...../tmpdir/x_yz will
        # cause Scylla to create the new index in tmpdir!
        # Of course a more sinister attacker can cause Scylla to create
        # directories anywhere in the file system - or to crash if the
        # directory creation fails - e.g., if magic_path ends in
        # /dev/null/hello, and /dev/null is not a directory
        magic_path='/..'*20 + tmpdir + '/x_yz'
        schema = f'pk int PRIMARY KEY, "{magic_path}" int'
        with new_test_table(cql, test_keyspace, schema) as table:
            cql.execute(f'CREATE INDEX ON {table}("{magic_path}")')
            # Creating the index should not have miraculously created
            # something in tmpdir! If it has, we have issue #3403.
            assert os.listdir(tmpdir) == []
            # Check that the expected index name was chosen - based on
            # only the alphanumeric/underscore characters of the column name.
            ks, cf = table.split('.')
            index_name = list(cql.execute(f"SELECT index_name FROM system_schema.indexes WHERE keyspace_name = '{ks}' AND table_name = '{cf}'"))[0].index_name
            iswordchar = lambda x: str.isalnum(x) or x == '_'
            cleaned_up_column_name = ''.join(filter(iswordchar, magic_path))
            assert index_name == cf + '_' + cleaned_up_column_name + '_idx'

# Cassandra does not allow IN restrictions on non-primary-key columns,
# and Scylla does (see test_filtering.py::test_filter_in_restriction).
# However Scylla currently allows this only with ALLOW FILTERING.
# In theory, on an index column we could allow it also without filtering,
# just like we allow it on the partition key. But currently we don't
# so the following test is marked xfail. It's also cassandra_bug because
# Cassandra doesn't support it either (it gives the message "not yet
# supported" suggesting it may be fixed in the future).
@pytest.mark.xfail
def test_index_in_restriction(cql, test_keyspace, cassandra_bug):
    schema = 'pk int, ck int, x int, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(x)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck, x) VALUES (?, ?, ?)')
        for i in range(3):
            cql.execute(stmt, [1, i, i*2])
        assert [(1,), (2,)] == list(cql.execute(f'SELECT ck FROM {table} WHERE x IN (2, 4)'))
        assert [(1,)] == list(cql.execute(f'SELECT ck FROM {table} WHERE x IN (2, 7)'))
        assert [] == list(cql.execute(f'SELECT ck FROM {table} WHERE x IN (3, 7)'))

# Test that a LIMIT works correctly in conjunction filtering - with an
# without a secondary index. The LIMIT is supposed to control the number
# of rows that the query returns - after filtering - not the number of
# rows before filtering.
# Reproduces #10649 - when use_index=True the test failed because LIMIT
# returned fewer than the requested number of rows.
@pytest.mark.parametrize("use_index", [
        pytest.param(True, marks=pytest.mark.xfail(reason="#10649")), False])
def test_filter_and_limit(cql, test_keyspace, use_index, driver_bug_1):
    with new_test_table(cql, test_keyspace, 'pk int primary key, x int, y int') as table:
        if use_index:
            cql.execute(f'CREATE INDEX ON {table}(x)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, x, y) VALUES (?, ?, ?)')
        cql.execute(stmt, [0, 1, 0])
        cql.execute(stmt, [1, 1, 1])
        cql.execute(stmt, [2, 1, 0])
        cql.execute(stmt, [3, 1, 1])
        cql.execute(stmt, [4, 1, 0])
        cql.execute(stmt, [5, 1, 1])
        cql.execute(stmt, [6, 1, 0])
        cql.execute(stmt, [7, 1, 1])
        results = list(cql.execute(f'SELECT pk FROM {table} WHERE x = 1 AND y = 0 ALLOW FILTERING'))
        assert sorted(results) == [(0,), (2,), (4,), (6,)]
        # Make sure that with LIMIT 3 we get back exactly 3 results - not
        # less and also not more.
        results = list(cql.execute(f'SELECT pk FROM {table} WHERE x = 1 AND y = 0 LIMIT 3 ALLOW FILTERING'))
        assert sorted(results) == [(0,), (2,), (4,)]
        # Make the test even harder (exercising more code paths) by asking
        # to fetch the 3 results in tiny one-result pages instead of one page.
        s = cql.prepare(f'SELECT pk FROM {table} WHERE x = 1 AND y = 0 LIMIT 3 ALLOW FILTERING')
        s.fetch_size = 1
        assert sorted(cql.execute(s)) == [(0,), (2,), (4,)]

# The following test is similar to the previous one (test_filter_and_limit)
# with one main difference: Whereas in the previous test the table's schema
# had only a partition key, here we also add a clustering key.
# This variation in the test is important because Scylla's index-using code
# has a different code path for the case that the index lookup results in a
# list of matching partitions (the previous test) and when it results in a
# list of matching rows (this test).
# Reproduces #10649 - when use_index=True the test failed because LIMIT
# returned fewer than the requested number of rows.
@pytest.mark.parametrize("use_index", [
        pytest.param(True, marks=pytest.mark.xfail(reason="#10649")), False])
def test_filter_and_limit_clustering(cql, test_keyspace, use_index):
    with new_test_table(cql, test_keyspace, 'pk int, ck int, x int, PRIMARY KEY(pk, ck)') as table:
        if use_index:
            cql.execute(f'CREATE INDEX ON {table}(x)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck, x) VALUES (?, ?, ?)')
        cql.execute(stmt, [0, 0, 1])
        cql.execute(stmt, [1, 1, 1])
        cql.execute(stmt, [2, 0, 1])
        cql.execute(stmt, [3, 1, 1])
        cql.execute(stmt, [4, 0, 1])
        cql.execute(stmt, [5, 1, 1])
        cql.execute(stmt, [6, 0, 1])
        cql.execute(stmt, [7, 1, 1])
        results = list(cql.execute(f'SELECT pk FROM {table} WHERE x = 1 AND ck = 0 ALLOW FILTERING'))
        assert sorted(results) == [(0,), (2,), (4,), (6,)]
        # Make sure that with LIMIT 3 we get back exactly 3 results - not
        # less and also not more.
        results = list(cql.execute(f'SELECT pk FROM {table} WHERE x = 1 AND ck = 0 LIMIT 3 ALLOW FILTERING'))
        assert sorted(results) == [(0,), (2,), (4,)]
        # Make the test even harder (exercising more code paths) by asking
        # to fetch the 3 results in tiny one-result pages instead of one page.
        s = cql.prepare(f'SELECT pk FROM {table} WHERE x = 1 AND ck = 0 LIMIT 3 ALLOW FILTERING')
        s.fetch_size = 1
        assert sorted(cql.execute(s)) == [(0,), (2,), (4,)]

# Another reproducer for #10649, similar to the previous test
# (test_filter_and_limit_clustering) but indexes the clustering
# key column. This test is closer to the use case of the original user
# who discovered #10649, and involves slightly different code paths in
# Scylla (the index-driver query needs to read individual rows, not
# entire partitions, from the base table).
@pytest.mark.xfail(reason="#10649")
def test_filter_and_limit_2(cql, test_keyspace):
    schema = 'pk int, ck1 int, ck2 int, x int, PRIMARY KEY (pk, ck1, ck2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(ck2)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck1, ck2, x) VALUES (?, ?, ?, ?)')
        N = 10
        J = 3
        for i in range(N):
            for j in range(J):
                cql.execute(stmt, [1, i, j, j+i%2])
        results = list(cql.execute(f'SELECT ck1 FROM {table} WHERE ck2 = 2 AND x = 3 ALLOW FILTERING'))
        # Note in the data-adding loop above, all rows match our pk=1, and
        # when ck=2 it means j=2 and at that point - x=3 if i%2==1. So the
        # expected results are:
        assert results == [(i,) for i in range(N) if i%2==1]
        for i in [3, 1, N]:
            assert results[0:i] == list(cql.execute(f'SELECT ck1 FROM {table} WHERE ck2 = 2 AND x = 3 LIMIT {i} ALLOW FILTERING'))
        # Try exactly the same with adding pk=1, which shouldn't change
        # anything in the result (because all our rows have pk=1).
        for i in [3, 1, N]:
            assert results[0:i] == list(cql.execute(f'SELECT ck1 FROM {table} WHERE pk = 1 AND ck2 = 2 AND x = 3 LIMIT {i} ALLOW FILTERING'))

# Yet another reproducer for #10649, this time using a local index instead
# of a global index. As before, test that a LIMIT works correctly in
# conjunction filtering. A user tried this variant in issue #12766.
# This is a scylla_only test because local index is a Scylla-only feature.
@pytest.mark.parametrize("use_local_index", [
        pytest.param(True, marks=pytest.mark.xfail(reason="#10649")), False])
def test_filter_and_limit_local_index(cql, test_keyspace, use_local_index, driver_bug_1, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c int, x int, y int, primary key (p, c)') as table:
        if use_local_index:
            cql.execute(f'CREATE INDEX ON {table}((p), x)')
        stmt = cql.prepare(f'INSERT INTO {table} (p, c, x, y) VALUES (?, ?, ?, ?)')
        cql.execute(stmt, [0, 0, 1, 0])
        cql.execute(stmt, [0, 1, 1, 1])
        cql.execute(stmt, [0, 2, 1, 0])
        cql.execute(stmt, [0, 3, 1, 1])
        cql.execute(stmt, [0, 4, 1, 0])
        cql.execute(stmt, [0, 5, 1, 1])
        cql.execute(stmt, [0, 6, 1, 0])
        cql.execute(stmt, [0, 7, 1, 1])
        results = list(cql.execute(f'SELECT c FROM {table} WHERE p = 0 AND x = 1 AND y = 1 ALLOW FILTERING'))
        assert sorted(results) == [(1,), (3,), (5,), (7,)]
        # Make sure that with LIMIT N we get back exactly N results - not
        # less and also not more.
        assert [(1,)] == sorted(list(cql.execute(f'SELECT c FROM {table} WHERE p = 0 AND x = 1 AND y = 1 LIMIT 1 ALLOW FILTERING')))
        assert [(1,), (3,), (5,)] == sorted(list(cql.execute(f'SELECT c FROM {table} WHERE p = 0 AND x = 1 AND y = 1 LIMIT 3 ALLOW FILTERING')))
        # Make the test even harder (exercising more code paths) by asking
        # to fetch the 3 results in tiny one-result pages instead of one page.
        s = cql.prepare(f'SELECT c FROM {table} WHERE p = 0 AND x = 1 AND y = 1 LIMIT 3 ALLOW FILTERING')
        s.fetch_size = 1
        assert sorted(cql.execute(s)) == [(1,), (3,), (5,)]

# Tests for issue #2962 - different type of indexing on collection columns.
# Note that we also have a randomized test for this feature as a C++ unit
# tests, as well as many tests translated from Cassandra's unit tests (grep
# the issue number #2962 to find them). Unlike the randomized test, the goal
# here is to try to cover as many corner cases we can think of, explicitly.
#
# Note that we can assume that on a single-node cqlpy, materialized view
# (and therefore index) updates are synchronous, so none of these tests need
# loops to wait for a change to be indexed.

def test_index_list(cql, test_keyspace):
    schema = 'pk int, ck int, l list<int>, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        # Without an index, the "CONTAINS" restriction requires filtering
        with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
            cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 3')
        cql.execute(f'CREATE INDEX ON {table}(l)')
        # The list is still empty, nothing should match
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 3'))
        # Add a values to the list, check they can be found
        cql.execute(f'UPDATE {table} set l = l + [7] WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 7'))
        cql.execute(f'UPDATE {table} set l = l + [8] WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 7'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 8'))
        # Remove values from the list, check they can no longer be found
        cql.execute(f'UPDATE {table} set l = l - [7] WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 7'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 8'))
        cql.execute(f'UPDATE {table} set l = l - [8] WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 8'))
        # Replace entire value of list, everything in it should be indexed
        cql.execute(f'INSERT INTO {table} (pk, ck, l) VALUES (1, 2, [4, 5])')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 4'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 5'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 8'))
        cql.execute(f'UPDATE {table} set l = [2, 5] WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 2'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 5'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 4'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 8'))
        # A list can have the same value more than once, here we append
        # another 2 to the list which will now contain [2, 5, 2]. Searching
        # for 2, we should find this row, but only once.
        cql.execute(f'UPDATE {table} set l = l + [2] WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 2'))
        # If we remove the first element from the list [2, 5, 2], there is
        # still a 2 remaining, so it should still be found:
        cql.execute(f'DELETE l[0] FROM {table} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 2'))
        # Removing the other 2 (now l=[5,2]) should leaving a search for 2
        # returning nothing:
        cql.execute(f'DELETE l[1] FROM {table} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 2'))
        # The list is now [5]. Replace the 5 with 2 and see 2 is found, 5 not:
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 5'))
        cql.execute(f'UPDATE {table} set l[0] = 2 WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 2'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 5'))
        # Replacing the list [2] with an empty list works as expected:
        cql.execute(f'UPDATE {table} SET l = [] WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE l CONTAINS 2'))

def test_index_set(cql, test_keyspace):
    schema = 'pk int, ck int, s set<int>, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        # Without an index, the "CONTAINS" restriction requires filtering
        with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
            cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 3')
        cql.execute(f'CREATE INDEX ON {table}(s)')
        # The set is still empty, nothing should match
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 3'))
        # Add a values to the set, check they can be found
        cql.execute(f'UPDATE {table} set s = s + {{7}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 7'))
        cql.execute(f'UPDATE {table} set s = s + {{8}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 7'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 8'))
        # Remove values from the set, check they can no longer be found
        cql.execute(f'UPDATE {table} set s = s - {{7}} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 7'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 8'))
        cql.execute(f'UPDATE {table} set s = s - {{8}} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 8'))
        # Replace entire value of set, everything in it should be indexed
        cql.execute(f'INSERT INTO {table} (pk, ck, s) VALUES (1, 2, {{4, 5}})')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 4'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 5'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 8'))
        cql.execute(f'UPDATE {table} set s = {{2, 5}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 2'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 5'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 4'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 8'))
        # A set can only have the same value once. The set is now {2,5},
        # trying to add 2 again makes no difference - and removing it just once
        # will remove this value:
        cql.execute(f'UPDATE {table} set s = s + {{2}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 2'))
        cql.execute(f'UPDATE {table} set s = s - {{2}} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 2'))
        # The set is now {5}. Replacing it with an empty set works as expected:
        cql.execute(f'UPDATE {table} SET s = {{}} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 5'))
        # The DELETE operation does the same thing:
        cql.execute(f'UPDATE {table} SET s = {{17,18}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 17'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 18'))
        cql.execute(f'DELETE s FROM {table} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 17'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE s CONTAINS 18'))

def test_index_map_values(cql, test_keyspace):
    schema = 'pk int, ck int, m map<int,int>, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        # Without an index, the "CONTAINS" restriction requires filtering
        with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
            cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 3')
        cql.execute(f'CREATE INDEX ON {table}(m)')
        # indexing m (same as values(m)) will allow CONTAINS but not CONTAINS KEY
        with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
            cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 3')
        # The map is still empty, nothing should match
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 3'))
        # Add a elements to the map, check their values can be found
        cql.execute(f'UPDATE {table} set m = m + {{10: 7}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 7'))
        cql.execute(f'UPDATE {table} set m = m + {{11: 8}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 7'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 8'))
        # Remove elements from the map, check they can no longer be found
        cql.execute(f'DELETE m[10] FROM {table} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 7'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 8'))
        cql.execute(f'DELETE m[11] FROM {table} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 8'))
        # Replace entire value of map, everything in it should be indexed
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (1, 2, {{17: 4, 18: 5}})')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 4'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 5'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 8'))
        cql.execute(f'UPDATE {table} set m = {{3: 2, 4: 5}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 2'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 5'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 4'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 8'))
        # A map can have multiple elements with the same *value*. The list is now
        # {3:2, 4:5}, if we add another element of value 2, searching for value 2
        # will return the item only once. But we'll need to delete both elements
        # to no longer find the value 2:
        cql.execute(f'UPDATE {table} set m = m + {{14: 2}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 2'))
        cql.execute(f'DELETE m[3] FROM {table} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 2'))
        cql.execute(f'DELETE m[14] FROM {table} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 2'))
        # The map is now {4:5}. Change the value of 4 and see it take effect:
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 5'))
        cql.execute(f'UPDATE {table} set m[4] = 6 WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 5'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 6'))
        # The "-" operation also works as expected (it removes specific *key*,
        # not *values*, depsite what some confused documentation claims):
        cql.execute(f'UPDATE {table} set m = m - {{4}} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 6'))

# In the previous test (test_index_map_values) we noted that if one map has
# several keys with the same value, then the "values(m)" index must store
# all all them, so that we can still match this value even after removing one
# of those keys. We tested in the previous test that although the same value
# appears more than once, when we search for it, we only get the same item
# once. Under the hood, Scylla does find the same value multiple times, but
# then eliminates the duplicate matched raw and returns it only once.
# There is a complication, that this de-duplication does not easily span
# *paging*. So the purpose of this test is to check that paging does not
# cause the same row to be returned more than once.
def test_index_map_values_paging(cql, test_keyspace):
    schema = 'pk int, ck int, m map<int,int>, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        # index m (same as values(m)). Will allow "CONTAINS".
        cql.execute(f'CREATE INDEX ON {table}(m)')
        # Insert a map where 10 out of the 12 elements have the same value 3
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (1, 2, {{0:4, 1:3, 2:3, 3:3, 4:3, 5:3, 6:3, 7:3, 8:3, 9:3, 10:3, 11:7}})')
        # But looking for "m CONTAINS 3" should return the row (1,2) only once:
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 3'))
        # Try exactly the same with paging with small page sizes. If Scylla
        # doesn't de-duplicate the results between pages, the same row will
        # be returned multiple times.
        for page_size in [1, 2, 3, 7]:
            stmt = SimpleStatement(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 3', fetch_size=page_size)
            assert [(1,2)] == list(cql.execute(stmt))

# In the previous test (test_index_map_values*) all tests involved a single
# row, which could match a search, or not. In this test we verify that the
# case of multiple matching rows also works.
def test_index_map_values_multiple_matching_rows(cql, test_keyspace, driver_bug_1):
    schema = 'pk int, ck int, m map<int,int>, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        # index m (same as values(m)). Will allow "CONTAINS".
        cql.execute(f'CREATE INDEX ON {table}(m)')
        # Insert several rows with several different maps, some of them have
        # the value 3 in them somewhere, others don't. One of the maps has
        # multiple occurrences of the value 3, so we also reproduce here the
        # same bug that test_index_map_values_paging() reproduces.
        # Note: Scylla needs to skip a duplicate 3 value in (2,4) which
        # results in an empty page in the result set when page_size=1. We
        # need the driver to correctly support this, hence the "driver_bug_1".
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (1, 2, {{1:2, 3:4}})')
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (1, 3, {{1:3, 3:4}})')
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (1, 4, {{7:3}})')
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (2, 2, {{1:3, 2:3, 3:4}})')
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (2, 4, {{}})')
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (2, 5, {{7:3}})')
        assert [(1,3),(1,4),(2,2),(2,5)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 3'))
        for page_size in [1, 2, 3, 7]:
            stmt = SimpleStatement(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 3', fetch_size=page_size)
            assert [(1,3),(1,4),(2,2),(2,5)] == list(cql.execute(stmt))

# In the previous tests (test_index_map_values*) all tests involved a base
# table with both partition keys and clustering keys. Because some of the
# implementation is different depending the schema has clustering keys,
# let's also write a similar test with just a partition key:
def test_index_map_values_partition_key_only(cql, test_keyspace, driver_bug_1):
    schema = 'pk int, m map<int,int>, PRIMARY KEY (pk)'
    with new_test_table(cql, test_keyspace, schema) as table:
        # index m (same as values(m)). Will allow "CONTAINS".
        cql.execute(f'CREATE INDEX ON {table}(m)')
        # Insert several rows with several different maps, some of them have
        # the value 3 in them somewhere, others don't. One of the maps has
        # multiple occurrences of the value 3, so we also reproduce here the
        # same bug that test_index_map_values_paging() reproduces (and here
        # test its intersection with the case of no clustering key).
        cql.execute(f'INSERT INTO {table} (pk, m) VALUES (1, {{1:2, 3:4}})')
        cql.execute(f'INSERT INTO {table} (pk, m) VALUES (2, {{1:3, 3:4}})')
        cql.execute(f'INSERT INTO {table} (pk, m) VALUES (3, {{7:3}})')
        cql.execute(f'INSERT INTO {table} (pk, m) VALUES (4, {{1:3, 2:3, 3:4}})')
        cql.execute(f'INSERT INTO {table} (pk, m) VALUES (5, {{}})')
        assert [(2,), (3,), (4,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE m CONTAINS 3'))
        for page_size in [1, 2, 3, 7]:
            stmt = SimpleStatement(f'SELECT pk FROM {table} WHERE m CONTAINS 3', fetch_size=page_size)
            assert [(2,), (3,), (4,)] == sorted(cql.execute(stmt))
            # I wanted to check here that page_size is actually obeyed,
            # but we can't - when Scylla skips one of the duplicate values
            # it can result in a smaller page, and while not great (Cassandra
            # doesn't do it, all its pages are full size), it's legal.

def test_index_map_keys(cql, test_keyspace):
    schema = 'pk int, ck int, m map<int,int>, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        # Without an index, the "CONTAINS KEY" restriction requires filtering
        with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
            cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 3')
        cql.execute(f'CREATE INDEX ON {table}(keys(m))')
        # indexing keys(m) will allow CONTAINS KEY but not CONTAINS
        with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
            cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 3')
        # The map is still empty, nothing should match
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 3'))
        # Add a elements to the map, check their keys can be found
        cql.execute(f'UPDATE {table} set m = m + {{10: 7}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 10'))
        cql.execute(f'UPDATE {table} set m = m + {{11: 8}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 11'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 10'))
        # Remove elements from the map, check they can no longer be found
        cql.execute(f'DELETE m[10] FROM {table} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 10'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 11'))
        cql.execute(f'DELETE m[11] FROM {table} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 10'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 11'))
        # Replace entire value of map, everything in it should be indexed
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (1, 2, {{17: 4, 18: 5}})')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 17'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 18'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 10'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 11'))
        cql.execute(f'UPDATE {table} set m = {{3: 2, 4: 5}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 3'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 4'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 17'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 18'))
        # The map is now {3:2, 4:5}. Change the value of 4 and see see it has
        # no effect on keys:
        cql.execute(f'UPDATE {table} set m[4] = 6 WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 3'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 4'))
        # The "-" operation also works as expected (it removes specific *key*,
        # not *values*, depsite what some confused documentation claims):
        cql.execute(f'UPDATE {table} set m = m - {{4}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 3'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 4'))

def test_index_map_entries(cql, test_keyspace):
    schema = 'pk int, ck int, m map<int,int>, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(entries(m))')
        # indexing entries(m) will allow neither CONTAINS KEY nor CONTAINS
        with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
            cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 3')
        with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
            cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 3')
        # The map is still empty, nothing should match
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[1] = 2'))
        # Add a elements to the map, check their keys can be found
        cql.execute(f'UPDATE {table} set m = m + {{10: 7}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[10] = 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[10] = 8'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[11] = 7'))
        cql.execute(f'UPDATE {table} set m = m + {{11: 8}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[10] = 7'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[11] = 8'))
        # Remove elements from the map, check they can no longer be found
        cql.execute(f'DELETE m[10] FROM {table} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[10] = 7'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[11] = 8'))
        cql.execute(f'DELETE m[11] FROM {table} WHERE pk=1 AND ck=2')
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[10] = 7'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[11] = 8'))
        # Replace entire value of map, everything in it should be indexed
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (1, 2, {{17: 4, 18: 5}})')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[17] = 4'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[18] = 5'))
        cql.execute(f'UPDATE {table} set m = {{3: 2, 4: 5}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[3] = 2'))
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[4] = 5'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[17] = 4'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[18] = 5'))
        # The map is now {3:2, 4:5}. Change the value of 4 and see see it has
        # the expected effect
        cql.execute(f'UPDATE {table} set m[4] = 6 WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[4] = 6'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[4] = 5'))
        # The "-" operation also works as expected (it removes specific *key*,
        # not *values*, depsite what some confused documentation claims):
        cql.execute(f'UPDATE {table} set m = m - {{4}} WHERE pk=1 AND ck=2')
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[3] = 2'))
        assert [] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[4] = 6'))

# Check that it is possible to index the same map column in different ways
# (values, keys and entries) at the same time:
def test_index_map_multiple(cql, test_keyspace):
    schema = 'pk int, ck int, m map<int,int>, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(values(m))')
        cql.execute(f'CREATE INDEX ON {table}(keys(m))')
        cql.execute(f'CREATE INDEX ON {table}(entries(m))')
        cql.execute(f'INSERT INTO {table} (pk, ck, m) VALUES (1, 2, {{17: 4, 18: 5}})')
        # values(m) can do this:
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS 4'))
        # keys(m) can do this:
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m CONTAINS KEY 18'))
        # entries(m) can do this:
        assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE m[18] = 5'))

# Test that indexing keys(x), values(x) or entries(x) is only allowed for
# specific column types (namely, specific kinds of collections).
def test_index_collection_wrong_type(cql, test_keyspace):
    schema = 'pk int primary key, x int, l list<int>, s set<int>, m map<int,int>, t tuple<int,int>'
    with new_test_table(cql, test_keyspace, schema) as table:
        # scalar type: only the bare column name is allowed:
        cql.execute(f'CREATE INDEX ON {table}(x)')
        with pytest.raises(InvalidRequest, match="keys()"):
            cql.execute(f'CREATE INDEX ON {table}(keys(x))')
        with pytest.raises(InvalidRequest, match="entries()"):
            cql.execute(f'CREATE INDEX ON {table}(entries(x))')
        with pytest.raises(InvalidRequest, match="values()"):
            cql.execute(f'CREATE INDEX ON {table}(values(x))')
        # list: bare column name and values() is allowed. Both of these
        # refer to the same index - so you can't have both at the same time.
        cql.execute(f'CREATE INDEX ON {table}(l)')
        with pytest.raises(InvalidRequest, match="keys()"):
            cql.execute(f'CREATE INDEX ON {table}(keys(l))')
        with pytest.raises(InvalidRequest, match="entries()"):
            cql.execute(f'CREATE INDEX ON {table}(entries(l))')
        with pytest.raises(InvalidRequest, match="duplicate"):
            cql.execute(f'CREATE INDEX ON {table}(values(l))')
        cql.execute(f"DROP INDEX {test_keyspace}.{table.split('.')[1]}_l_idx")
        cql.execute(f'CREATE INDEX ON {table}(values(l))')
        # set: bare column name and values() is allowed. Both of these
        # refer to the same index - so you can't have both at the same time.
        cql.execute(f'CREATE INDEX ON {table}(s)')
        with pytest.raises(InvalidRequest, match="keys()"):
            cql.execute(f'CREATE INDEX ON {table}(keys(s))')
        with pytest.raises(InvalidRequest, match="entries()"):
            cql.execute(f'CREATE INDEX ON {table}(entries(s))')
        with pytest.raises(InvalidRequest, match="duplicate"):
            cql.execute(f'CREATE INDEX ON {table}(values(s))')
        cql.execute(f"DROP INDEX {test_keyspace}.{table.split('.')[1]}_s_idx")
        cql.execute(f'CREATE INDEX ON {table}(values(s))')
        # map: bare column name, values(), keys() and entries() are all
        # allowed. The first tworefer to the same index - so you can't have
        # both at the same time.
        cql.execute(f'CREATE INDEX ON {table}(m)')
        cql.execute(f'CREATE INDEX ON {table}(keys(m))')
        cql.execute(f'CREATE INDEX ON {table}(entries(m))')
        with pytest.raises(InvalidRequest, match="duplicate"):
            cql.execute(f'CREATE INDEX ON {table}(values(m))')
        cql.execute(f"DROP INDEX {test_keyspace}.{table.split('.')[1]}_m_idx")
        cql.execute(f'CREATE INDEX ON {table}(values(m))')
        # A tuple is not a collection, and doesn't support indexing its
        # elements separately (this would not have been possible, by the way,
        # because it can have elements of different types).
        cql.execute(f'CREATE INDEX ON {table}(t)')
        with pytest.raises(InvalidRequest, match="keys()"):
            cql.execute(f'CREATE INDEX ON {table}(keys(t))')
        with pytest.raises(InvalidRequest, match="entries()"):
            cql.execute(f'CREATE INDEX ON {table}(entries(t))')
        with pytest.raises(InvalidRequest, match="values()"):
            cql.execute(f'CREATE INDEX ON {table}(values(t))')
        # None of the above types allow a FULL index - it is only
        # allowed for *frozen* collections.
        with pytest.raises(InvalidRequest, match="full()"):
            cql.execute(f'CREATE INDEX ON {table}(full(t))')
        with pytest.raises(InvalidRequest, match="full()"):
            cql.execute(f'CREATE INDEX ON {table}(full(l))')
        with pytest.raises(InvalidRequest, match="full()"):
            cql.execute(f'CREATE INDEX ON {table}(full(m))')
        with pytest.raises(InvalidRequest, match="full()"):
            cql.execute(f'CREATE INDEX ON {table}(full(s))')
        with pytest.raises(InvalidRequest, match="full()"):
            cql.execute(f'CREATE INDEX ON {table}(full(t))')

# Check the default name of collection indexes. This "default name" is
# needed to drop an index which was created without explicitly specifying
# a name for it. We want the default name to be identical to Cassandra,
# because an application may assume it is so.
def test_index_collection_default_name(cql, test_keyspace):
    schema = 'pk int primary key, m map<int,int>'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(m)')
        cql.execute(f"DROP INDEX {table}_m_idx")
        # values(m) and m refer to the same thing so must have the same
        # default name.
        cql.execute(f'CREATE INDEX ON {table}(values(m))')
        cql.execute(f"DROP INDEX {table}_m_idx")
        # key(m) and entries(m) are different indexes than just m, but
        # their default index name turns out to be exactly the same one:
        cql.execute(f'CREATE INDEX ON {table}(keys(m))')
        cql.execute(f"DROP INDEX {table}_m_idx")
        cql.execute(f'CREATE INDEX ON {table}(entries(m))')
        cql.execute(f"DROP INDEX {table}_m_idx")
        # We can create multiple types of the above indexes at the same
        # time (see also test_index_map_multiple() above), so they will
        # get different default names using the standard default index
        # name mechanism (adding _1, etc.)
        cql.execute(f'CREATE INDEX ON {table}(m)')
        cql.execute(f'CREATE INDEX ON {table}(keys(m))')
        cql.execute(f'CREATE INDEX ON {table}(entries(m))')
        cql.execute(f"DROP INDEX {table}_m_idx")
        cql.execute(f"DROP INDEX {table}_m_idx_1")
        cql.execute(f"DROP INDEX {table}_m_idx_2")

# Reproducer for issue #10707 - indexing a column whose name is a quoted
# string should work fine. Even if the quoted string happens to look like
# an instruction to index a collection, e.g., "keys(m)".
def test_index_quoted_names(cql, test_keyspace):
    quoted_names = ['"hEllo"', '"x y"', '"hi""hello""yo"', '"""hi"""', '"keys(m)"', '"values(m)"', '"entries(m)"']
    schema = 'pk int, ck int, m int, ' + ','.join([name + " int" for name in quoted_names]) + ', PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        for name in quoted_names:
            cql.execute(f'CREATE INDEX ON {table}({name})')
        names = ','.join(quoted_names)
        values = ','.join(['3' for name in quoted_names])
        cql.execute(f'INSERT INTO {table} (pk, ck, {names}) VALUES (1, 2, {values})')
        for name in quoted_names:
            assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE {name} = 3'))

    # Moreover, we can have a collection with a quoted name, and can then
    # ask to index something strange-looking like keys("keys(m)").
    schema = 'pk int, ck int, m int, ' + ','.join([name + " map<int,int>" for name in quoted_names]) + ', PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        for name in quoted_names:
            cql.execute(f'CREATE INDEX ON {table}(keys({name}))')
        names = ','.join(quoted_names)
        values = ','.join(['{3:4}' for name in quoted_names])
        cql.execute(f'INSERT INTO {table} (pk, ck, {names}) VALUES (1, 2, {values})')
        for name in quoted_names:
            assert [(1,2)] == list(cql.execute(f'SELECT pk,ck FROM {table} WHERE {name} CONTAINS KEY 3'))

@pytest.mark.xfail(reason="#10713 - local collection indexing is not implemented yet")
def test_local_secondary_index_on_collection(cql, test_keyspace):
    schema = 'pk int, ck int, l list<int>, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}((pk), l)')

# Test that queries with the index over collection provide the same answer as it
# would be without index, but with ALLOW FILTERING.
# The operations on collections here are picked up randomly.
def test_secondary_collection_index(cql, test_keyspace):

    seed = int(time.time()*1e8)
    print(f"Seed for collection index test: {seed}")
    rand = random.Random(seed)

    schema = f'id int, m map<int, text>, primary key (id)'

    possible_ids = [100, 101]
    possible_keys = [1, 2, 3]
    possible_values = ['abc', 'def', 'ghi']

    def insert(table, id, map, **kwargs):
        a = (f'insert into {table}(id, m) values (%s, %s)', (id, map))
        print(a)
        cql.execute(*a)
    def update_cell(table, id, key, value, **kwargs):
        a = (f'update {table} set m[%s] = %s where id = %s', (key, value, id))
        print(a)
        cql.execute(*a)
    def update_delete(table, id, keys, **kwargs):
        a = (f'update {table} set m = m - %s where id = %s', (keys, id))
        print(a)
        cql.execute(*a)
    def update_add(table, id, map, **kwargs):
        a = (f'update {table} set m = m + %s where id = %s', (map, id))
        print(a)
        cql.execute(*a)
    def delete(table, id, **kwargs):
        a = (f'delete m from {table} where id = %s', (id,))
        print(a)
        cql.execute(*a)
    def delete_cell(table, id, key, **kwargs):
        a = (f'delete m[%s] from {table} where id = %s', (key, id))
        print(a)
        cql.execute(*a)

    def random_map():
        size = rand.randrange(len(possible_keys))
        keys = rand.sample(possible_keys, k=size)
        values = rand.choices(possible_values, k=size)
        return dict(zip(keys, values))
    def random_keys():
        return set(random_map())
    def random_key():
        return random.choice(possible_keys)
    def random_value():
        return random.choice(possible_values)
    def random_id():
        return random.choice(possible_ids)

    def random_operation():
        return random.choice([insert, update_cell, update_delete, update_add, delete, delete_cell])
    def random_args():
        return {
            'map': random_map(),
            'key': random_key(),
            'value': random_value(),
            'keys': random_keys(),
            'id': random_id(),
        }

    with new_test_table(cql, test_keyspace, schema) as tab1, new_test_table(cql, test_keyspace, schema) as tab2:
        def select(cql, table, where, *args):
            query = f'select id from {table} where {where}'
            if table is tab2:
                query += ' allow filtering'
            try:
                return cql.execute(query, *args)
            except:
                print('args=', args, table, where)
                raise
        def test_all_possible_selects():
            # Choose something that is not possible.
            possible_ids_ = possible_ids + [10000]
            possible_keys_ = possible_keys + [10000]
            possible_values_ = possible_values + ['aaaaa']
            for k, v in itertools.product(possible_keys_, possible_values_):
                r1 = select(cql, tab1, 'm[%s] = %s', (k, v))
                r2 = select(cql, tab2, 'm[%s] = %s', (k, v))
                assert_rows_ignoring_order(r1, *list(r2))
            for k in possible_keys_:
                r1 = select(cql, tab1, 'm contains key %s', (k,))
                r2 = select(cql, tab2, 'm contains key %s', (k,))
                assert_rows_ignoring_order(r1, *list(r2))
            for v in possible_values_:
                r1 = select(cql, tab1, 'm contains %s', (v,))
                r2 = select(cql, tab2, 'm contains %s', (v,))
                assert_rows_ignoring_order(r1, *list(r2))


        cql.execute(f'create index on {tab1}(keys(m))')
        cql.execute(f'create index on {tab1}(values(m))')
        cql.execute(f'create index on {tab1}(entries(m))')

        for _ in range(50):
            op = random_operation()
            args = random_args()
            print(f"op={op}, args={args}")
            for tab in [tab1, tab2]:
                op(tab, **args)
            test_all_possible_selects()

# Test that paging through a select using a secondary index works as
# expected, returning pages of the requested size.
# We have several tests here, for different schemas, that exercises
# different code paths and may expose different bugs.

def test_index_paging_pk_ck(cql, test_keyspace):
    schema = 'p int, c int, x int, primary key (p,c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(x)")
        insert = cql.prepare(f"INSERT INTO {table}(p,c,x) VALUES (?,?,?)")
        for i in range(10):
            cql.execute(insert, [i, i, 3])
        cql.execute(insert, [17, 17, 2])
        for page_size in [1, 2, 3, 100]:
            stmt = SimpleStatement(f"SELECT p FROM {table} WHERE x = 3", fetch_size=page_size)
            # Check that:
            # 1. Each page of results has the expected page_size, or less in
            #    the last page. Although partial pages are theoretically
            #    allowed (and happen in other tests), in this test we don't
            #    expect Scylla or Cassandra to generate them.
            # 2. Check that all the results read over all pages are the
            #    expected ones (0...9)
            all_rows = []
            results = cql.execute(stmt)
            while len(results.current_rows) == page_size:
                all_rows.extend(results.current_rows)
                results = cql.execute(stmt, paging_state=results.paging_state)
            # After pages of page_size, the last page should be partial
            assert len(results.current_rows) < page_size
            all_rows.extend(results.current_rows)
            # Finally check that altogether, we read the right rows.
            assert sorted(all_rows) == [(i,) for i in range(10)]

def test_index_paging_pk_only(cql, test_keyspace):
    schema = 'p int, x int, primary key (p)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(x)")
        insert = cql.prepare(f"INSERT INTO {table}(p,x) VALUES (?,?)")
        for i in range(10):
            cql.execute(insert, [i, 3])
        cql.execute(insert, [17, 2])
        for page_size in [1, 2, 3, 100]:
            stmt = SimpleStatement(f"SELECT p FROM {table} WHERE x = 3", fetch_size=page_size)
            all_rows = []
            results = cql.execute(stmt)
            while len(results.current_rows) == page_size:
                all_rows.extend(results.current_rows)
                results = cql.execute(stmt, paging_state=results.paging_state)
            assert len(results.current_rows) < page_size
            all_rows.extend(results.current_rows)
            assert sorted(all_rows) == [(i,) for i in range(10)]

# When a partition key is indexed (it is redundant to index the entire
# partition key, so this test has a compound partition key and indexes only
# one component), the restriction can match the entire partition, but paging
# still needs to page through it - and not return the entire partition as one
# page! Reproduces #7432.
def test_index_paging_match_partition(cql, test_keyspace):
    schema = 'p1 int, p2 int, c int, primary key (p1,p2,c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(p2)")
        insert = cql.prepare(f"INSERT INTO {table}(p1,p2,c) VALUES (?,?,?)")
        for i in range(10):
            # All of these have p2 = 1:
            cql.execute(insert, [1, 1, i])
        cql.execute(insert, [17, 17, 2])
        for page_size in [1, 2, 3, 100]:
            stmt = SimpleStatement(f"SELECT c FROM {table} WHERE p2 = 1", fetch_size=page_size)
            # Check that:
            # 1. Each page of results has the expected page_size, or less in
            #    the last page. Although partial pages are theoretically
            #    allowed (and happen in other tests), in this test we don't
            #    expect Scylla or Cassandra to generate them.
            # 2. Check that all the results read over all pages are the
            #    expected ones (0...9)
            all_rows = []
            results = cql.execute(stmt)
            while len(results.current_rows) == page_size:
                all_rows.extend(results.current_rows)
                results = cql.execute(stmt, paging_state=results.paging_state)
            # After pages of page_size, the last page should be partial
            assert len(results.current_rows) < page_size
            all_rows.extend(results.current_rows)
            # Finally check that altogether, we read the right rows.
            assert sorted(all_rows) == [(i,) for i in range(10)]

# Currently, paging of queries that uses secondary indexes on static columns
# is unable to page through partitions of the base table and must return them
# in whole. Related to #7432.
@pytest.mark.xfail(reason="issue #7432")
def test_index_paging_static_column(cql, test_keyspace):
    schema = 'p int, c int, s int static, PRIMARY KEY(p, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(s)')
        insert = cql.prepare(f"INSERT INTO {table}(p,c,s) VALUES (?,?,?)")
        for p in range(5):
            for c in range(5):
                cql.execute(insert, [p, c, 42])
        for page_size in [1, 2, 3, 4, 100]:
            stmt = SimpleStatement(f"SELECT p, c FROM {table} WHERE s = 42", fetch_size=page_size)

            all_rows = []
            results = cql.execute(stmt)
            while len(results.current_rows) == page_size:
                all_rows.extend(results.current_rows)
                results = cql.execute(stmt, paging_state=results.paging_state)
            # After pages of page_size, the last page should be partial
            assert len(results.current_rows) < page_size
            all_rows.extend(results.current_rows)
            # Finally check that altogether, we read the right rows.
            assert sorted(all_rows) == [(p,c) for p in range(5) for c in range(5)]

# If, in contrast with test_index_paging_match_partition above which indexed
# a partition key column, we index a clustering key column, paging does work
# as expected and stops at the right page size. However, as was noted in
# issue #7432, if we add "GROUP BY p" to the query, Scylla now mistakenly
# returns all the results in one page instead of stopping. So the following
# test passes with use_group_by = False but failed with use_group_by = True.
@pytest.mark.parametrize("use_group_by", [
        pytest.param(True, marks=pytest.mark.xfail(reason="#7432")), False])
def test_index_paging_group_by(cql, test_keyspace, use_group_by):
    schema = 'p int, c1 int, c2 int, primary key (p,c1,c2)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(c1)")
        insert = cql.prepare(f"INSERT INTO {table}(p,c1,c2) VALUES (?,?,?)")
        for i in range(10):
            # All of these have c1 = 1:
            cql.execute(insert, [i, 1, i])
        cql.execute(insert, [17, 17, 2])
        for page_size in [1, 2, 3, 100]:
            group_by = 'GROUP BY p' if use_group_by else ''
            stmt = SimpleStatement(f"SELECT p FROM {table} WHERE c1 = 1 {group_by}", fetch_size=page_size)
            # Check that:
            # 1. Each page of results has the expected page_size, or less in
            #    the last page. Although partial pages are theoretically
            #    allowed (and happen in other tests), in this test we don't
            #    expect Scylla or Cassandra to generate them.
            # 2. Check that all the results read over all pages are the
            #    expected ones (0...9)
            all_rows = []
            results = cql.execute(stmt)
            while len(results.current_rows) == page_size:
                all_rows.extend(results.current_rows)
                results = cql.execute(stmt, paging_state=results.paging_state)
            # After pages of page_size, the last page should be partial
            assert len(results.current_rows) < page_size
            all_rows.extend(results.current_rows)
            # Finally check that altogether, we read the right rows.
            assert sorted(all_rows) == [(i,) for i in range(10)]

# A query with GROUP BY and a LIMIT on a secondary index must return LIMIT
# complete groups. Currently, the aggregate loop of the index path ignores the
# LIMIT and returns all groups. Reproduces SCYLLADB-6059.
#
# The aggregate loop reads the data in internal pages (see
# small_select_internal_page_size), and a group may be smaller or larger than
# an internal page. This test uses groups larger than an internal page, to
# check that the LIMIT returns complete groups even when a group spans more
# than one internal page.
@pytest.mark.xfail(reason="SCYLLADB-6059")
def test_index_group_by_limit(cql, test_keyspace, small_select_internal_page_size):
    n = small_select_internal_page_size + 10
    with new_test_table(cql, test_keyspace, 'p int, c int, v int, primary key (p, c)') as table:
        cql.execute(f'CREATE INDEX ON {table}(v)')
        stmt = cql.prepare(f'INSERT INTO {table} (p, c, v) VALUES (?, ?, ?)')
        for p in range(3):
            for c in range(n):
                cql.execute(stmt, [p, c, 1])
        for limit in [1, 2]:
            rows = list(cql.execute(f'SELECT p, count(*) FROM {table} WHERE v = 1 GROUP BY p LIMIT {limit}'))
            assert [count for _, count in rows] == [n] * limit

# Tests basic operations on a static column index.
def test_static_column_index(cql, test_keyspace):
    schema = 'pk int, c int, s int STATIC, v int, PRIMARY KEY(pk, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(s)')

        # Insert
        cql.execute(f'INSERT INTO {table} (pk, s) VALUES (0, 0)')
        cql.execute(f'INSERT INTO {table} (pk, s) VALUES (1, 0)')
        cql.execute(f'INSERT INTO {table} (pk, s) VALUES (2, 1)')

        assert [(0,),(1,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 0'))
        assert [(2,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 1'))

        # Update
        cql.execute(f'UPDATE {table} SET s = 1 WHERE pk = 1')

        assert [(0,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 0'))
        assert [(1,),(2,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 1'))

        # Partition delete
        cql.execute(f'DELETE FROM {table} WHERE pk = 2')

        assert [(0,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 0'))
        assert [(1,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 1'))

# Tests that building static indexes from a non-empty state works.
def test_static_column_index_build(cql, test_keyspace):
    schema = 'pk int, c int, s int STATIC, v int, PRIMARY KEY(pk, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'INSERT INTO {table} (pk, s) VALUES (0, 0)')
        cql.execute(f'INSERT INTO {table} (pk, s) VALUES (1, 0)')
        cql.execute(f'INSERT INTO {table} (pk, s) VALUES (2, 0)')
        cql.execute(f'CREATE INDEX ON {table}(s)')

        # Indexes are created in the background, so we should wait here.
        # I don't know how to get information about secondary index build
        # status on C*, so we'll just wait until 30 seconds elapse or
        # the index appears to be properly built.
        start_time = time.time()
        rows = None
        while time.time() < start_time + 30:
            try:
                rows = sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 0'))
                if len(rows) == 3:
                    break
            except:
                # In Cassandra, the SELECT can also fail for a short while
                # instead of returning nothing - as the index is not yet
                # set up properly. Let's ignore this failure and try again
                # until the index is ready.
                pass
            time.sleep(0.1)

        assert [(0,),(1,),(2,)] == rows

# Tests combinations of lookup in an index of static column with other
# restrictions.
def test_static_column_index_restrictions(cql, test_keyspace):
    schema = 'pk int, c int, s int STATIC, v int, PRIMARY KEY(pk, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(s)')
        cql.execute(f'INSERT INTO {table} (pk, c, s) VALUES (0, 3, 1)')
        cql.execute(f'INSERT INTO {table} (pk, c, s) VALUES (0, 4, 1)')
        cql.execute(f'INSERT INTO {table} (pk, c, s) VALUES (1, 4, 2)')

        assert [(0,3),(0,4)] == sorted(cql.execute(f'SELECT pk,c FROM {table} WHERE s = 1'))
        assert [(0,3),(0,4)] == sorted(cql.execute(f'SELECT pk,c FROM {table} WHERE pk = 0 AND s = 1'))

# Tests lookup in an index of static column, when the partition key and a
# clustering column are also restricted. Reproduces #12829. Cassandra returns
# no rows for this query (CASSANDRA-21882), so this test is marked
# cassandra_bug.
def test_static_column_index_restrictions_with_clustering_key(cql, test_keyspace, cassandra_bug):
    schema = 'pk int, c int, s int STATIC, v int, PRIMARY KEY(pk, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(s)')
        cql.execute(f'INSERT INTO {table} (pk, c, s) VALUES (0, 3, 1)')
        cql.execute(f'INSERT INTO {table} (pk, c, s) VALUES (0, 4, 1)')
        cql.execute(f'INSERT INTO {table} (pk, c, s) VALUES (1, 4, 2)')

        assert [(0,3)] == sorted(cql.execute(f'SELECT pk,c FROM {table} WHERE pk = 0 AND s = 1 AND c = 3'))

# Checks that clustering row deletions do not affect static columns.
def test_static_column_index_unaffected_by_clustering_row_ops(cql, test_keyspace):
    schema = 'pk int, c int, s int STATIC, v int, PRIMARY KEY(pk, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(s)')

        cql.execute(f'INSERT INTO {table} (pk, c, s, v) VALUES (0, 0, 42, 0)')
        cql.execute(f'INSERT INTO {table} (pk, c, v) VALUES (0, 1, 10)')
        cql.execute(f'INSERT INTO {table} (pk, c, v) VALUES (0, 2, 20)')
        cql.execute(f'INSERT INTO {table} (pk, c, v) VALUES (0, 3, 30)')
        cql.execute(f'INSERT INTO {table} (pk, c, v) VALUES (0, 4, 40)')

        # We are not using SELECT DISTINCT because it is not implemented yet
        # for queries that restrict a non-pk column. Therefore, `pk` appears
        # multiple times in the result.

        assert [(0,)]*5 == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 42'))

        # Row delete
        cql.execute(f'DELETE FROM {table} WHERE pk = 0 AND c = 4')
        assert [(0,)]*4 == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 42'))

        # Range delete
        cql.execute(f'DELETE FROM {table} WHERE pk = 0 AND c >= 1 AND c < 3')
        assert [(0,)]*2 == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 42'))

        # Range delete, but this time get rid of all rows (static row should stay)
        cql.execute(f'DELETE FROM {table} WHERE pk = 0 AND c >= 0 AND c <= 4')
        assert [(0,)]*1 == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 42'))

        # Finally, perform a partition delete and get rid of the row
        cql.execute(f'DELETE FROM {table} WHERE pk = 0')
        assert [] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 42'))

# Checks that changing a static column's value is correctly reflected by queries
# accelerated by a secondary index.
def test_static_column_index_all_clustering_rows_moved_by_static_column_update(cql, test_keyspace):
    schema = 'pk int, c int, s int STATIC, v int, PRIMARY KEY(pk, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        rows_for_pk = [
            [(0, 0, 0), (0, 1, 10), (0, 2, 20)],
            [(1, 0, 0), (1, 1, 10), (1, 2, 20)],
        ]

        cql.execute(f'CREATE INDEX ON {table}(s)')

        for pk in range(2):
            cql.execute(f'INSERT INTO {table} (pk, c, s, v) VALUES ({pk}, 0, 0, 0)')
            cql.execute(f'INSERT INTO {table} (pk, c, v) VALUES ({pk}, 1, 10)')
            cql.execute(f'INSERT INTO {table} (pk, c, v) VALUES ({pk}, 2, 20)')

        assert rows_for_pk[0] + rows_for_pk[1] == sorted(cql.execute(f'SELECT pk, c, v FROM {table} WHERE s = 0'))
        assert [] == sorted(cql.execute(f'SELECT pk, c, v FROM {table} WHERE s = 1'))

        cql.execute(f"UPDATE {table} SET s = 1 WHERE pk = 1")

        assert rows_for_pk[0] == sorted(cql.execute(f'SELECT pk, c, v FROM {table} WHERE s = 0'))
        assert rows_for_pk[1] == sorted(cql.execute(f'SELECT pk, c, v FROM {table} WHERE s = 1'))

        cql.execute(f"UPDATE {table} SET s = 1 WHERE pk = 0")

        assert [] == sorted(cql.execute(f'SELECT pk, c, v FROM {table} WHERE s = 0'))
        assert rows_for_pk[0] + rows_for_pk[1] == sorted(cql.execute(f'SELECT pk, c, v FROM {table} WHERE s = 1'))


# Tests operations on tables which have both static column and regular column indexes.
# Checks that one does not interfere with the other.
def test_static_and_regular_index_operations(cql, test_keyspace):
    schema = 'pk int, c int, s int STATIC, v int, PRIMARY KEY(pk, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(s)')
        cql.execute(f'CREATE INDEX ON {table}(v)')

        cql.execute(f'INSERT INTO {table} (pk, s, c, v) VALUES (0, 0, 0, 0)')
        cql.execute(f'INSERT INTO {table} (pk, s, c, v) VALUES (1, 0, 0, 1)')
        cql.execute(f'INSERT INTO {table} (pk, s, c, v) VALUES (2, 1, 0, 0)')
        cql.execute(f'INSERT INTO {table} (pk, s, c, v) VALUES (3, 1, 0, 1)')

        assert [(0,),(1,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 0'))
        assert [(2,),(3,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 1'))
        assert [(0,),(2,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 0'))
        assert [(1,),(3,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 1'))

        cql.execute(f'UPDATE {table} SET s = 1 WHERE pk = 1')

        assert [(0,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 0'))
        assert [(1,),(2,),(3,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 1'))
        assert [(0,),(2,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 0'))
        assert [(1,),(3,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 1'))

        cql.execute(f'UPDATE {table} SET v = 0 WHERE pk = 1 AND c = 0')

        assert [(0,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 0'))
        assert [(1,),(2,),(3,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 1'))
        assert [(0,),(1,),(2,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 0'))
        assert [(3,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 1'))

        # There are separate codepaths for processing static column addition/removal
        # in case the static row isn't the last element of the mutation.
        # The operations below allow us to test those cases

        cql.execute(f'INSERT INTO {table} (pk, c, v) VALUES (4, 0, 4)')
        assert [] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 2'))
        assert [(4,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 4'))

        # Static column is set on a partition which didn't have a static row yet
        cql.execute(f'BEGIN BATCH \
                      UPDATE {table} SET s = 2 WHERE pk = 4; \
                      UPDATE {table} SET v = 5 WHERE pk = 4 AND c = 0; \
                      APPLY BATCH')
        assert [(4,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 2'))
        assert [] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 4'))
        assert [(4,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 5'))

        # Static column is removed from a partition
        # In order to construct the batch, we need the write timestamp
        timestamp = list(cql.execute(f'SELECT writetime(v) FROM {table} WHERE pk = 4 AND c = 0'))[0][0]
        cql.execute(f'BEGIN BATCH \
                      DELETE FROM {table} USING TIMESTAMP {timestamp} WHERE pk = 4; \
                      UPDATE {table} USING TIMESTAMP {timestamp+1} SET v = 6 WHERE pk = 4 AND c = 0; \
                      APPLY BATCH')
        assert [] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s = 2'))
        assert [] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 5'))
        assert [(4,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE v = 6'))

# Make sure that, when there are multiple static column indexes and only one
# column is modified, only the index relevant to that column is modified.
def test_multiple_static_column_indexes(cql, test_keyspace):
    schema = 'pk int, c int, s1 int STATIC, s2 int STATIC, PRIMARY KEY(pk, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f'CREATE INDEX ON {table}(s1)')
        cql.execute(f'CREATE INDEX ON {table}(s2)')

        cql.execute(f'INSERT INTO {table} (pk, s1, s2) VALUES (0, 0, 0)')
        cql.execute(f'INSERT INTO {table} (pk, s1, s2) VALUES (1, 0, 1)')
        cql.execute(f'INSERT INTO {table} (pk, s1, s2) VALUES (2, 1, 0)')
        cql.execute(f'INSERT INTO {table} (pk, s1, s2) VALUES (3, 1, 1)')

        assert [(0,),(1,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s1 = 0'))
        assert [(2,),(3,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s1 = 1'))
        assert [(0,),(2,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s2 = 0'))
        assert [(1,),(3,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s2 = 1'))

        cql.execute(f'UPDATE {table} SET s1 = 1 WHERE pk = 1')

        assert [(0,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s1 = 0'))
        assert [(1,),(2,),(3,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s1 = 1'))
        assert [(0,),(2,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s2 = 0'))
        assert [(1,),(3,)] == sorted(cql.execute(f'SELECT pk FROM {table} WHERE s2 = 1'))

# Test that creating a local index on a static column is disallowed.
# Local static indexes are not useful because there is only one value
# of a static column allowed for a given partition.
def test_disallow_local_indexes_on_static_columns(scylla_only, cql, test_keyspace):
    schema = 'pk int, c int, s int static, PRIMARY KEY(pk, c)'
    with new_test_table(cql, test_keyspace, schema) as table:
        with pytest.raises(InvalidRequest, match="Local indexes containing static columns are not supported"):
            cql.execute(f'CREATE INDEX ON {table}((pk), s)')

# Check that a "SELECT p FROM table WHERE v = 1 AND token(p) > ..."
# works where p is a base table's partition key and  v is an indexed
# regular column. For this to work, it requires that a secondary index
# should hold the list of matching p's in token order, and for the
# query planner to understand this (so ALLOW FILTERING isn't necessary).
# Reproduces issue #7043. See also C++ tests
# test_select_with_token_range_*() in test/boost/secondary_index_test.cc
def test_index_filter_by_token(cql, test_keyspace):
    schema = 'p int, v int, primary key (p)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(v)")
        insert = cql.prepare(f"INSERT INTO {table}(p,v) VALUES (?,?)")
        for i in range(10):
            # All of these have v = 1:
            cql.execute(insert, [i, 1])
        # Scan the base table in token order
        base_results = list(cql.execute(f"SELECT token(p), p FROM {table}"))
        # Scanning the secondary index yields the same order
        # (see also test_partition_order_with_si() above)
        si_results = list(cql.execute(f"SELECT token(p), p FROM {table} WHERE v = 1"))
        assert si_results == base_results
        # Find one of the tokens token and add a "token(p) >" restriction
        # Check that the token(p) > .. restriction works (yielding just
        # a subset of base_results) and also the v = ... works together
        # (v=1 yields the data, v=0 yields nothing).
        token3 = base_results[3].system_token_p
        assert base_results[4:] == list(cql.execute(f"SELECT token(p), p FROM {table} WHERE v = 1 AND token(p) > {token3}"))
        assert [] == list(cql.execute(f"SELECT token(p), p FROM {table} WHERE v = 0 AND token(p) > {token3}"))

# Looking up a null value in a secondary index should match nothing (in
# general in Scylla, "= null" matches nothing - not even a null value).
# The "= null" expression is disallowed in Cassandra, so these tests are
# Scylla-only.
def test_global_secondary_index_null_lookup(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v int') as table:
        cql.execute(f'CREATE INDEX ON {table}(v)')
        p = unique_key_int()
        cql.execute(f'INSERT INTO {table}(p,v) VALUES ({p},1)')
        assert [] == list(cql.execute(f'SELECT p FROM {table} WHERE v=null'))

def test_local_secondary_index_null_lookup(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v int') as table:
        cql.execute(f'CREATE INDEX ON {table}((p), v)')
        p = unique_key_int()
        cql.execute(f'INSERT INTO {table}(p,v) VALUES ({p},1)')
        assert [] == list(cql.execute(f'SELECT * FROM {table} WHERE p={p} AND v=null'))

def test_local_secondary_index_null_lookup2(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c int, PRIMARY KEY (p, c), v int') as table:
        cql.execute(f'CREATE INDEX ON {table}((p), v)')
        p = unique_key_int()
        cql.execute(f'INSERT INTO {table}(p,c,v) VALUES ({p},0,1)')
        assert [] == list(cql.execute(f'SELECT * FROM {table} WHERE p={p} AND c=0 AND v=null'))

# Reproducers for issue #7659, which involves a query with multiple indexes
# which wrongly tries to use an index for a non-EQ restriction (whereas an
# index can only be used for EQ). We have one reproducer for this issue as
# a C++ test, but this test shows the bug for two kinds of non-EQ restrictions
# with two different symptoms (one used to assert, the other "just" threw an
# exception), and for both global and local indexes.

def test_7659_global(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'a int, d int, f int, PRIMARY KEY (a, d)') as table:
        cql.execute(f'CREATE INDEX ON {table}(d)')
        cql.execute(f'CREATE INDEX ON {table}(f)')
        cql.execute(f'INSERT INTO {table}(a,d,f) VALUES (1, 0, 1)')
        cql.execute(f'INSERT INTO {table}(a,d,f) VALUES (2, 0, 2)')
        cql.execute(f'INSERT INTO {table}(a,d,f) VALUES (3, 0, 3)')
        cql.execute(f'INSERT INTO {table}(a,d,f) VALUES (4, 0, 0)')
        cql.execute(f'INSERT INTO {table}(a,d,f) VALUES (5, 1, 1)')
        # With issue #7659, this generated an assertion failure:
        assert [(1,),(2,)] == sorted(list(cql.execute(f"SELECT a FROM {table} WHERE d=0 AND f in (1,2) ALLOW FILTERING")))
        # With issue #7659, this generated an exception and failed request:
        assert [(1,),(2,),(3,)] == sorted(list(cql.execute(f"SELECT a FROM {table} WHERE d=0 AND f>0 ALLOW FILTERING")))

# the version of this test for local index is scylla_only, because LSI is
# a Scylla extension that doesn't exist in Cassandra.
def test_7659_local(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'a int, b int, c int, d int, e int, f int, PRIMARY KEY ((a, b), c, d)') as table:
        cql.execute(f'CREATE INDEX ON {table}((a, b), f)')
        cql.execute(f'CREATE INDEX ON {table}(d)')
        cql.execute(f'INSERT INTO {table}(a,b,c,d,e,f) VALUES (0,0,0,0,0,1)')
        # With issue #7659, this generated an assertion failure:
        assert [(0,)] == list(cql.execute(f"SELECT a FROM {table} WHERE a=0 and b=0 AND d=0 AND f in (1,2) ALLOW FILTERING"))
        # With issue #7659, this generated an exception and failed request:
        assert [(0,)] == list(cql.execute(f"SELECT a FROM {table} WHERE a=0 and b=0 AND d=0 AND f>0 ALLOW FILTERING"))

# An index can be used to satisfy equality relations (a=2) but not
# inequality (e.g., a>=2). If those are present, Scylla needs to ignore
# the index and just do filtering normally.
# Reproduces #5823
def test_index_non_eq_relation(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'a bigint, b bigint, c bigint, PRIMARY KEY ((a, b))') as table:
        cql.execute(f'CREATE INDEX ON {table}(a)')
        cql.execute(f'INSERT INTO {table} (a,b,c) VALUES (0,2,1)')
        cql.execute(f'INSERT INTO {table} (a,b,c) VALUES (1,2,3)')
        cql.execute(f'INSERT INTO {table} (a,b,c) VALUES (2,2,4)')
        assert [(3,),(4,)] == sorted(cql.execute(f"SELECT c FROM {table} WHERE a>0 and b=2 ALLOW FILTERING"))
        assert [(4,)] == sorted(cql.execute(f"SELECT c FROM {table} WHERE a>=2 ALLOW FILTERING"))

# A reproducer for issue #12762: When scan with a PER PARTITION LIMIT uses
# a secondary index for its filtering, it still needs apply the PER PARTITION
# LIMIT (and considering the original base-table partitions for this, not the
# index partition).
# With issue #12762, this test used to pass without an index (use_index=False)
# but failed with an index (use_index=True) - it seems the PER PARTITION LIMIT
# request was just ignored.
@pytest.mark.parametrize("use_index", [
        pytest.param(True, marks=pytest.mark.xfail(reason="#12762")), False])
def test_index_filtering_scan_and_per_partition_limit(cql, test_keyspace, use_index):
    with new_test_table(cql, test_keyspace, "p int, c int, v int, PRIMARY KEY (p, c)") as table:
        if use_index:
            cql.execute(f"CREATE INDEX ON {table}(v)")
        stmt = cql.prepare(f'INSERT INTO {table} (p, c, v) VALUES (?, ?, ?)')
        cql.execute(stmt, [0, 0, 0])
        cql.execute(stmt, [0, 1, 0])
        cql.execute(stmt, [1, 0, 0])
        cql.execute(stmt, [1, 1, 0])
        # ALLOW FILTERING isn't needed if there's an index. Scylla must
        # use the index when it's available (otherwise the query v=0 won't
        # be efficient), but shouldn't forget also the PER PARTITION LIMIT.
        allow_filtering = '' if use_index else 'ALLOW FILTERING'
        assert {(0,0,0), (1, 0, 0)} == set(cql.execute(f'SELECT * FROM {table} WHERE v=0 PER PARTITION LIMIT 1 {allow_filtering}'))

# Similar to above test with PER PARTITION LIMIT, but also adds further
# filtering which eliminates some result candidates retrieved by the index.
# The count that PER PARTITION LIMIT limits should be post-filtering, so that
# PER PARTITION LIMIT 1 should *return* one result per partition, and if the
# first result happens not to match the filter it needs to continue trying
# the second result, and so on, and not skip to the next partition until
# we have one post-filtered result.
@pytest.mark.parametrize("use_index", [
        pytest.param(True, marks=pytest.mark.xfail(reason="#12762")), False])
def test_index_filtering2_scan_and_per_partition_limit(cql, test_keyspace, use_index):
    with new_test_table(cql, test_keyspace, "p int, c int, v int, z int, PRIMARY KEY (p, c)") as table:
        if use_index:
            cql.execute(f"CREATE INDEX ON {table}(v)")
        stmt = cql.prepare(f'INSERT INTO {table} (p, c, v, z) VALUES (?, ?, ?, ?)')
        cql.execute(stmt, [0, 0, 0, 0])
        cql.execute(stmt, [0, 1, 0, 1])
        cql.execute(stmt, [0, 2, 0, 1])
        cql.execute(stmt, [1, 0, 0, 0])
        cql.execute(stmt, [1, 1, 0, 1])
        cql.execute(stmt, [1, 2, 0, 1])
        assert {(0, 1, 0, 1), (1, 1, 0, 1)} == set(cql.execute(f'SELECT * FROM {table} WHERE v=0 AND z=1 PER PARTITION LIMIT 1 ALLOW FILTERING'))

# Test that when adding an index to a table, queries should not begin to
# use it before it's fully built - otherwise we would get wrong query
# results. Reproduces issue #7963.
# The test is marked cassandra_bug, because Cassandra 4 also fails on it -
# the ALLOW FILTERING request right after the CREATE INDEX causes an
# exception in SecondaryIndexManagement and a failed read. This is despite
# CASSANDRA-8505 claiming that this issue was already fixed in 2015.
@pytest.mark.xfail(reason="issue #7963", strict=False)
def test_unbuilt_index_not_used(cql, test_keyspace, cassandra_bug):
    # The bigger "count" is the slower the test and the higher the chance
    # of reproducing the bug #7963. With dev build on my laptop, count=100
    # is enough for reproducing the failure in 90% of the runs.
    count = 100
    with new_test_table(cql, test_keyspace,
            "p int, c int, v int, PRIMARY KEY (p, c)") as table:
        stmt = cql.prepare(f"INSERT INTO {table} (p, c, v) VALUES (?, ?, ?)")
        for i in range(count):
            cql.execute(stmt, [i, i*10, i*100])
        assert list(cql.execute(f"SELECT p FROM {table} WHERE v=100 ALLOW FILTERING")) == [(1,)]
        # Before we add an index, the same query without ALLOW FILTERING is
        # not allowed:
        with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
            cql.execute(f"SELECT p FROM {table} WHERE v=100")
        # Create an index and then, quickly before (usually) the index is
        # completely built, retry the same query as the above successful
        # query (the one with ALLOW FILTERING):
        cql.execute(f"CREATE INDEX ON {table} (v)")
        # Failure here reproduces #7963: (note that depending on timing, it
        # might not fail every time even before the bug is fixed)
        assert list(cql.execute(f"SELECT p FROM {table} WHERE v=100 ALLOW FILTERING")) == [(1,)]
        # If we retry the same query *without* the ALLOW FILTERING phrase,
        # this should either be allowed and produce correct results (if the
        # index has finished building) - or, should complain that ALLOW
        # FILTERING is needed (as was the case above before we added the index)
        try:
            # If query without ALLOW FILTERING works, it must return the
            # correct results. Failure here reproduces #7963.
            assert list(cql.execute(f"SELECT p FROM {table} WHERE v=100")) == [(1,)]
        except InvalidRequest as e:
            # Or, it's also fine that the query doesn't yet work without ALLOW
            # FILTERING, if the index wasn't yet built.
            assert "ALLOW FILTERING" in str(e)

# Utility function waiting (up to a timeout) for the given index to be built.
# Uses the "IndexInfo" system table, supported by both Scylla and Cassandra.
def wait_for_index(cql, keyspace, index_name, timeout_sec=60):
    start_time = time.time()
    while time.time() < start_time + timeout_sec:
        if list(cql.execute(f"SELECT index_name FROM system.\"IndexInfo\" WHERE table_name = '{keyspace}' and index_name = '{index_name}'")):
            return
        time.sleep(0.1)
    pytest.fail(f"Timeout ({timeout_sec} seconds) waiting for index {keyspace}.{index_name}")

# Utility function waiting for the given index to disappear from "IndexInfo",
# so a later wait_for_index() isn't satisfied by the dropped index's entry.
def wait_for_index_gone(cql, keyspace, index_name, timeout_sec=60):
    start_time = time.time()
    while time.time() < start_time + timeout_sec:
        if not list(cql.execute(f"SELECT index_name FROM system.\"IndexInfo\" WHERE table_name = '{keyspace}' and index_name = '{index_name}'")):
            return
        time.sleep(0.1)
    pytest.fail(f"Timeout ({timeout_sec} seconds) waiting for index {keyspace}.{index_name} to be gone")

# The following test starts a filtering request (with ALLOW FILTERING),
# pages through the results, and between two pages adds a secondary-index
# that could be used - or not - for continuing the request, but certainly
# shouldn't break the request. Reproduces #18992.
def test_paging_and_create_index(cql, test_keyspace):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        stmt = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        # Add 'count' partitions with v=17 in all of them, so the filter
        # "WHERE v=17" will return all rows.
        for i in range(count):
            cql.execute(stmt, [i, 17])
        page_size = 7
        stmt = SimpleStatement(f"SELECT p FROM {table} WHERE v=17 ALLOW FILTERING", fetch_size=page_size)
        # Save the result of a full query (this would be count rows ordered
        # by token(p) order) so we can later compare this to what we get
        # when we insert a CREATE INDEX between pages.
        expected = list(cql.execute(stmt))
        # Run the same paged query again but this time use the page-by-page
        # API, and stick a CREATE INDEX ON v between the first and second page.
        got = []
        r = cql.execute(stmt)
        assert len(r.current_rows) == page_size  # sanity check
        got.extend(r.current_rows)
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        # We wait for the index to be built, since we don't want to reproduce
        # #7963 again here (an index getting used before actually built).
        wait_for_index(cql, test_keyspace, index_name)
        while r.has_more_pages:
            r = cql.execute(stmt, paging_state=r.paging_state)
            assert len(r.current_rows) <= page_size # sanity check
            got.extend(r.current_rows)
        assert expected == got

# Like test_paging_and_create_index, but with a sparse filter, where a fallback
# that skips or duplicates rows cannot return the right set by accident.
def test_paging_and_create_index_sparse(cql, test_keyspace, driver_bug_1):
    count = 40
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        for i in range(count):
            cql.execute(insert, [i, 17 if i % 4 == 0 else 23])
        page_size = 3
        stmt = SimpleStatement(f"SELECT p FROM {table} WHERE v=17 ALLOW FILTERING", fetch_size=page_size)
        expected = sorted(row.p for row in cql.execute(stmt))
        got = []
        r = cql.execute(stmt)
        # A sparse scan may return fewer than page_size rows, but must page.
        assert r.has_more_pages
        got.extend(r.current_rows)
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        while r.has_more_pages:
            r = cql.execute(stmt, paging_state=r.paging_state)
            assert len(r.current_rows) <= page_size
            got.extend(r.current_rows)
        assert expected == sorted(row.p for row in got)

# This test is the same as the previous one, but in this test the request
# filters on both v1 and v2 is already using an index for column v2, and
# now between the pages we add an index for v1. Reproduces #18992.
def test_paging_and_create_index2(cql, test_keyspace):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v1 text, v2 int, PRIMARY KEY (p)") as table:
        stmt = cql.prepare(f"INSERT INTO {table} (p, v1, v2) VALUES (?, ?, ?)")
        # Add 'count' partitions with v1="dog", v2=3 in all of them, so the
        # filter "WHERE v1='dog' AND v2=3" will return all rows.
        for i in range(count):
            cql.execute(stmt, [i, "dog", 3])
        page_size = 7
        stmt = SimpleStatement(f"SELECT p FROM {table} WHERE v1='dog' AND v2=3 ALLOW FILTERING", fetch_size=page_size)
        expected = list(cql.execute(stmt))
        # Create the index on v2, and run the query again, should get the same
        # results.
        index_name2 = unique_name()
        cql.execute(f"CREATE INDEX {index_name2} ON {table}(v2)")
        wait_for_index(cql, test_keyspace, index_name2)
        assert expected == list(cql.execute(stmt))
        # Run the same paged query again but this time use the page-by-page
        # API, and do a CREATE INDEX ON v1 between the first and second page.
        # Scylla currently prefers the index for the first column mentioned
        # in the query, so the risk is that it will switch to using v1 instead
        # of v2 for the paging and get confused by the paging state.
        got = []
        r = cql.execute(stmt)
        assert len(r.current_rows) == page_size
        got.extend(r.current_rows)
        index_name1 = unique_name()
        cql.execute(f"CREATE INDEX {index_name1} ON {table}(v1)")
        wait_for_index(cql, test_keyspace, index_name1)
        while r.has_more_pages:
            r = cql.execute(stmt, paging_state=r.paging_state)
            assert len(r.current_rows) <= page_size
            got.extend(r.current_rows)
        assert expected == got

# Re-deriving costs a re-parse, so a paged prepared read that nobody changed the
# indexes under has to reach its last page without one - for a base-table plan,
# whose recorded id is null, as much as for an index plan naming a view.
def test_paging_prepared_without_index_change_does_not_rederive(cql, test_keyspace, scylla_only):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        for i in range(count):
            cql.execute(insert, [i, 17])
        page_size = 7
        def page_through(select):
            got = []
            r = cql.execute(select)
            assert r.has_more_pages
            got.extend(r.current_rows)
            while r.has_more_pages:
                r = cql.execute(select, paging_state=r.paging_state)
                got.extend(r.current_rows)
            return got
        base = cql.prepare(f"SELECT p FROM {table} WHERE v=17 ALLOW FILTERING")
        base.fetch_size = page_size
        expected = list(cql.execute(base))
        rederivations = paging_plan_rederivations(cql)
        assert expected == page_through(base)
        assert paging_plan_rederivations(cql) == rederivations
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        indexed = cql.prepare(f"SELECT p FROM {table} WHERE v=17")
        indexed.fetch_size = page_size
        expected = list(cql.execute(indexed))
        rederivations = paging_plan_rederivations(cql)
        assert expected == page_through(indexed)
        assert paging_plan_rederivations(cql) == rederivations

# The two tests above re-parse the query on every page. These two repeat them
# with a prepared statement, whose plan is derived once and must be re-derived.
def test_paging_and_create_index_prepared(cql, test_keyspace):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        for i in range(count):
            cql.execute(insert, [i, 17])
        page_size = 7
        select = cql.prepare(f"SELECT p FROM {table} WHERE v=17 ALLOW FILTERING")
        select.fetch_size = page_size
        expected = list(cql.execute(select))
        got = []
        r = cql.execute(select)
        assert len(r.current_rows) == page_size
        got.extend(r.current_rows)
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        rederivations = paging_plan_rederivations(cql)
        while r.has_more_pages:
            r = cql.execute(select, paging_state=r.paging_state)
            assert len(r.current_rows) <= page_size
            got.extend(r.current_rows)
        assert expected == got
        if is_scylla(cql):
            assert paging_plan_rederivations(cql) > rederivations

# Prepared-statement version of test_paging_and_create_index2: the query is
# already using an index for v2, and we add an index for v1 between pages.
def test_paging_and_create_index2_prepared(cql, test_keyspace):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v1 text, v2 int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v1, v2) VALUES (?, ?, ?)")
        for i in range(count):
            cql.execute(insert, [i, "dog", 3])
        page_size = 7
        index_name2 = unique_name()
        cql.execute(f"CREATE INDEX {index_name2} ON {table}(v2)")
        wait_for_index(cql, test_keyspace, index_name2)
        select = cql.prepare(f"SELECT p FROM {table} WHERE v1='dog' AND v2=3 ALLOW FILTERING")
        select.fetch_size = page_size
        expected = list(cql.execute(select))
        got = []
        r = cql.execute(select)
        assert len(r.current_rows) == page_size
        got.extend(r.current_rows)
        index_name1 = unique_name()
        cql.execute(f"CREATE INDEX {index_name1} ON {table}(v1)")
        wait_for_index(cql, test_keyspace, index_name1)
        rederivations = paging_plan_rederivations(cql)
        while r.has_more_pages:
            r = cql.execute(select, paging_state=r.paging_state)
            assert len(r.current_rows) <= page_size
            got.extend(r.current_rows)
        assert expected == got
        if is_scylla(cql):
            assert paging_plan_rederivations(cql) > rederivations

# The prepared tests above filter on literals. Re-deriving a statement builds a
# second one from the same text, with its own bind markers, so repeat with the
# filtered values bound instead: a resumed page has to bind the values the
# client sent. The two markers match nothing when transposed, so a page binding
# them in the wrong order could not return the expected rows.
def test_paging_and_create_index_prepared_bind_markers(cql, test_keyspace, driver_bug_1):
    count = 40
    with new_test_table(cql, test_keyspace,
            "p int, v1 int, v2 int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v1, v2) VALUES (?, ?, ?)")
        # A sparse match on v1, so a page served by the wrong plan shows up as a
        # wrong row set rather than as the right one by accident.
        for i in range(count):
            cql.execute(insert, [i, 17 if i % 4 == 0 else 23, 1])
        page_size = 3
        select = cql.prepare(f"SELECT p FROM {table} WHERE v1=? AND v2=? ALLOW FILTERING")
        select.fetch_size = page_size
        expected = sorted(row.p for row in cql.execute(select, [17, 1]))
        assert len(expected) > page_size
        # Nothing has v1=1, so the rows collected below cannot have come from the
        # values bound the other way round.
        assert list(cql.execute(select, [1, 17])) == []
        got = []
        r = cql.execute(select, [17, 1])
        # A sparse scan may return fewer than page_size rows, but must page.
        assert r.has_more_pages
        got.extend(r.current_rows)
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v1)")
        wait_for_index(cql, test_keyspace, index_name)
        rederivations = paging_plan_rederivations(cql)
        while r.has_more_pages:
            r = cql.execute(select, [17, 1], paging_state=r.paging_state)
            assert len(r.current_rows) <= page_size
            got.extend(r.current_rows)
        assert expected == sorted(row.p for row in got)
        if is_scylla(cql):
            assert paging_plan_rederivations(cql) > rederivations

# A re-derived statement naming its table without a keyspace must keep resolving
# it against the keyspace it was prepared with, not the connection's current one.
def test_paging_and_create_index_prepared_use_keyspace(cql, test_keyspace, this_dc):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        for i in range(count):
            cql.execute(insert, [i, 17])
        table_name = table.split(".")[1]
        with new_test_keyspace(cql, "WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', '" + this_dc + "' : 1 }") as keyspace2:
            cql.execute(f"CREATE TABLE {keyspace2}.{table_name} (p int, v int, PRIMARY KEY (p))")
            with new_cql(cql) as session:
                session.set_keyspace(test_keyspace)
                page_size = 7
                select = session.prepare(f"SELECT p FROM {table_name} WHERE v=17 ALLOW FILTERING")
                select.fetch_size = page_size
                expected = list(session.execute(select))
                got = []
                r = session.execute(select)
                assert len(r.current_rows) == page_size
                got.extend(r.current_rows)
                index_name = unique_name()
                cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
                wait_for_index(cql, test_keyspace, index_name)
                # The index must be able to serve this query, or the plan never
                # changes and the re-derivation below is never exercised.
                cql.execute(f"SELECT p FROM {table} WHERE v=17")
                rederivations = paging_plan_rederivations(cql)
                # Re-derivation happens here, while the original keyspace is set.
                assert r.has_more_pages
                r = session.execute(select, paging_state=r.paging_state)
                got.extend(r.current_rows)
                assert r.has_more_pages
                session.set_keyspace(keyspace2)
                while r.has_more_pages:
                    r = session.execute(select, paging_state=r.paging_state)
                    got.extend(r.current_rows)
                assert expected == got
                if is_scylla(cql):
                    assert paging_plan_rederivations(cql) > rederivations

# The tests from here on read pages while the set of indexes that could serve
# the query changes underneath them, which is where Scylla deliberately stops
# being compatible with Cassandra: Cassandra re-plans and keeps paging, Scylla
# keeps the plan the first page used and refuses the resume once that plan is
# gone. Each such test asserts per engine and says which behaviour is whose.
#
# Re-planning is not something to reproduce here, which is not to say it is
# wrong on Cassandra: it needs one plan to resume from where another stopped,
# and Scylla would rather not depend on that; an index created between pages may
# still be building, so switching to it would return part of the rows; and
# refusing is not new in kind, since a query that would need ALLOW FILTERING
# once its index is dropped has to fail on either engine anyway. The error is an
# InvalidRequest so that no driver retries it on its own, which would not help:
# the same paging state fails the same way, and the query has to be restarted.
# Refs #18992
#
# The index the request uses is deleted between pages. With "ALLOW FILTERING"
# Cassandra re-plans to a base-table scan; Scylla refuses.
def test_paging_and_drop_index_allow_filtering(cql, test_keyspace):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        stmt = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        # Add 'count' partitions with v=17 in all of them, so the filter v=17
        # will return all rows.
        for i in range(count):
            cql.execute(stmt, [i, 17])
        page_size = 7
        stmt = SimpleStatement(f"SELECT p FROM {table} WHERE v=17 ALLOW FILTERING", fetch_size=page_size)
        expected = list(cql.execute(stmt))
        # Create the index on v, and run the query again with the index,
        # should get the same results.
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        assert expected == list(cql.execute(stmt))
        # Finally, run the same paged query again but this time use the page-
        # by-page API, and do a DROP INDEX between the first and second page.
        got = []
        r = cql.execute(stmt)
        assert len(r.current_rows) == page_size  # sanity check
        got.extend(r.current_rows)
        cql.execute(f"DROP INDEX {test_keyspace}.{index_name}")
        if is_scylla(cql):
            # On the first resumed page, so a regression that returns wrong rows
            # and only raises later cannot pass.
            assert r.has_more_pages
            with pytest.raises(InvalidRequest, match="no longer available"):
                cql.execute(stmt, paging_state=r.paging_state)
        else:
            # Cassandra re-plans to a base-table scan and resumes correctly.
            while r.has_more_pages:
                r = cql.execute(stmt, paging_state=r.paging_state)
                assert len(r.current_rows) <= page_size  # sanity check
                got.extend(r.current_rows)
            assert expected == got

# As above but without ALLOW FILTERING, so neither engine can resume: Scylla's
# saved position belongs to the dropped index, Cassandra needs the filtering.
def test_paging_and_drop_index_no_allow_filtering(cql, test_keyspace):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        stmt = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        for i in range(count):
            cql.execute(stmt, [i, 17])
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)

        page_size = 7
        stmt = SimpleStatement(f"SELECT p FROM {table} WHERE v=17", fetch_size=page_size)
        # The index serves the whole query while it exists.
        assert len(list(cql.execute(stmt))) == count
        # Run the same paged query again but this time use the page-by-page
        # API, and do a DROP INDEX between the first and second page.
        r = cql.execute(stmt)
        assert len(r.current_rows) == page_size
        cql.execute(f"DROP INDEX {test_keyspace}.{index_name}")
        expected_error = "no longer available" if is_scylla(cql) else "ALLOW FILTERING"
        # On the first resumed page, so a regression that returns wrong rows and
        # only raises later cannot pass.
        assert r.has_more_pages
        with pytest.raises(InvalidRequest, match=expected_error):
            cql.execute(stmt, paging_state=r.paging_state)

# The read is tied to the index it started with, not to its name. The recreated
# index here can serve the query, so only comparing view ids rejects it.
def test_paging_and_recreate_index_same_name_other_column(cql, test_keyspace, driver_bug_1):
    count = 40
    with new_test_table(cql, test_keyspace,
            "p int, v int, w int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v, w) VALUES (?, ?, ?)")
        # A sparse subset, so a wrong plan shows up as a wrong row set.
        for i in range(count):
            cql.execute(insert, [i, 17 if i % 2 == 0 else 23, 3 if i % 3 == 0 else 5])
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        page_size = 2
        stmt = SimpleStatement(f"SELECT p FROM {table} WHERE v=17 AND w=3 ALLOW FILTERING",
                fetch_size=page_size)
        expected = sorted(row.p for row in cql.execute(stmt))
        assert len(expected) > page_size

        r = cql.execute(stmt)
        assert r.has_more_pages
        got = list(r.current_rows)
        # The new index is over w, which the query also restricts, so it can serve.
        cql.execute(f"DROP INDEX {test_keyspace}.{index_name}")
        wait_for_index_gone(cql, test_keyspace, index_name)
        cql.execute(f"CREATE INDEX {index_name} ON {table}(w)")
        wait_for_index(cql, test_keyspace, index_name)
        if is_scylla(cql):
            with pytest.raises(InvalidRequest, match="no longer available"):
                cql.execute(stmt, paging_state=r.paging_state)
        else:
            while r.has_more_pages:
                r = cql.execute(stmt, paging_state=r.paging_state)
                assert len(r.current_rows) <= page_size
                got.extend(r.current_rows)
            assert expected == sorted(row.p for row in got)

# A base-table read is not tied to the table's identity, so a table dropped and
# recreated between pages is read on - the same way on Cassandra and on Scylla.
def test_paging_and_recreate_table(cql, test_keyspace):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        for i in range(count):
            cql.execute(insert, [i, 17])
        page_size = 7
        stmt = SimpleStatement(f"SELECT p, token(p) FROM {table} WHERE v=17 ALLOW FILTERING",
                fetch_size=page_size)
        r = cql.execute(stmt)
        assert len(r.current_rows) == page_size
        assert r.has_more_pages
        # Where the read stopped. The scan visits partitions in token order, so
        # this is the position the new table is read from.
        stale_token = max(row.system_token_p for row in r.current_rows)
        cql.execute(f"DROP TABLE {table}")
        cql.execute(f"CREATE TABLE {table} (p text, v int, PRIMARY KEY (p))")
        # Fill the new table, so a resume that decodes the old position returns
        # rows instead of an empty page indistinguishable from a finished read.
        insert = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        for i in range(count):
            cql.execute(insert, [str(i), 17])
        fresh = {row.p: row.system_token_p for row in
                cql.execute(f"SELECT p, token(p) FROM {table} WHERE v=17 ALLOW FILTERING")}
        skipped = {p for p, token in fresh.items() if token <= stale_token}
        # The stale position has to fall inside the new table's tokens, or there
        # would be nothing for the resumed read to skip and nothing left to return.
        assert skipped
        assert set(fresh) - skipped
        got = set()
        while r.has_more_pages:
            r = cql.execute(stmt, paging_state=r.paging_state)
            got.update(row.p for row in r.current_rows)
        assert got == set(fresh) - skipped

# A paging state from another query can pin an index that exists but cannot
# serve this one, and the refusal has to name that rather than a missing index.
def test_paging_and_paging_state_from_other_query(cql, test_keyspace, scylla_only):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, w int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v, w) VALUES (?, ?, ?)")
        for i in range(count):
            cql.execute(insert, [i, 17, 3])
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(w)")
        wait_for_index(cql, test_keyspace, index_name)
        page_size = 7
        indexed = SimpleStatement(f"SELECT p FROM {table} WHERE w=3", fetch_size=page_size)
        r = cql.execute(indexed)
        assert len(r.current_rows) == page_size
        # No index on v, while the pinned one is still there. Without ALLOW
        # FILTERING, so a pin noticed too late would be reported as needing it.
        unindexed = SimpleStatement(f"SELECT p FROM {table} WHERE v=17", fetch_size=page_size)
        with pytest.raises(InvalidRequest, match="cannot serve this one"):
            cql.execute(unindexed, paging_state=r.paging_state)

# The mirror of the test above for a state that pins the base table: a query that
# an index has to serve cannot continue from a position the base-table scan left.
def test_paging_and_paging_state_from_base_table_query(cql, test_keyspace, scylla_only):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, w int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v, w) VALUES (?, ?, ?)")
        for i in range(count):
            cql.execute(insert, [i, 17, 3])
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(w)")
        wait_for_index(cql, test_keyspace, index_name)
        page_size = 7
        # Filters on v, which the only index does not cover, so this scans the
        # base table and its paging state pins the base table.
        unindexed = SimpleStatement(f"SELECT p FROM {table} WHERE v=17 ALLOW FILTERING",
                fetch_size=page_size)
        r = cql.execute(unindexed)
        assert len(r.current_rows) == page_size
        # Without ALLOW FILTERING, so a pin noticed too late would be reported as
        # needing it rather than as a state this query cannot continue from.
        indexed = SimpleStatement(f"SELECT p FROM {table} WHERE w=3", fetch_size=page_size)
        with pytest.raises(InvalidRequest, match="cannot serve this one"):
            cql.execute(indexed, paging_state=r.paging_state)

# The same for a query an index on a key column has to serve, where the pin is
# noticed only after the ordinary filtering validation has rejected the query,
# so the error is that one. Only the refusal is asserted and not its wording, so
# extending the pin's own error to these queries would keep this passing.
@pytest.mark.parametrize("schema,insert,indexed_column,restriction", [
        ("p1 int, p2 int, c int, v int, PRIMARY KEY ((p1,p2),c)",
                "(p1, p2, c, v) VALUES (7, {i}, 42, 1)", "p1", "p1=7"),
        ("p int, c1 int, c2 int, v int, PRIMARY KEY (p, c1, c2)",
                "(p, c1, c2, v) VALUES ({i}, 1, 3, 1)", "c2", "c2=3")])
def test_paging_and_paging_state_from_base_table_query_key_columns(cql, test_keyspace,
        schema, insert, indexed_column, restriction, scylla_only):
    count = 20
    with new_test_table(cql, test_keyspace, schema) as table:
        for i in range(count):
            cql.execute(f"INSERT INTO {table} {insert.format(i=i)}")
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}({indexed_column})")
        wait_for_index(cql, test_keyspace, index_name)
        page_size = 7
        # Filters on v, which the only index does not cover, so this scans the
        # base table and its paging state pins the base table.
        unindexed = SimpleStatement(f"SELECT v FROM {table} WHERE v=1 ALLOW FILTERING",
                fetch_size=page_size)
        r = cql.execute(unindexed)
        assert len(r.current_rows) == page_size
        indexed = SimpleStatement(f"SELECT v FROM {table} WHERE {restriction}",
                fetch_size=page_size)
        with pytest.raises(InvalidRequest):
            cql.execute(indexed, paging_state=r.paging_state)

# Prepared-statement version of test_paging_and_drop_index_allow_filtering. The
# driver re-prepares after the DROP, and ALLOW FILTERING lets that succeed.
def test_paging_and_drop_index_allow_filtering_prepared(cql, test_keyspace):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        for i in range(count):
            cql.execute(insert, [i, 17])
        page_size = 7
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        select = cql.prepare(f"SELECT p FROM {table} WHERE v=17 ALLOW FILTERING")
        select.fetch_size = page_size
        expected = list(cql.execute(select))
        got = []
        r = cql.execute(select)
        assert len(r.current_rows) == page_size
        got.extend(r.current_rows)
        cql.execute(f"DROP INDEX {test_keyspace}.{index_name}")
        if is_scylla(cql):
            with pytest.raises(InvalidRequest, match="no longer available"):
                cql.execute(select, paging_state=r.paging_state)
        else:
            while r.has_more_pages:
                r = cql.execute(select, paging_state=r.paging_state)
                assert len(r.current_rows) <= page_size
                got.extend(r.current_rows)
            assert expected == got

# A paging state recording no plan, as an older node writes during a rolling
# upgrade, has nothing to pin and must not be refused. Refs #18992
def test_paging_resume_from_pre_plan_paging_state_drop_index(cql, test_keyspace, scylla_only):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        for i in range(count):
            cql.execute(insert, [i, 17])
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        page_size = 7
        # ALLOW FILTERING, so a base-table scan is still a legal fallback.
        stmt = SimpleStatement(f"SELECT p FROM {table} WHERE v=17 ALLOW FILTERING", fetch_size=page_size)
        with rest_api.scylla_inject_error(cql, "paging_state_without_query_plan"):
            r = cql.execute(stmt)
            assert len(r.current_rows) == page_size
            assert r.has_more_pages
            cql.execute(f"DROP INDEX {test_keyspace}.{index_name}")
            # What the fallback returns is #18992 and not asserted, but it must
            # not be the refusal a recorded plan produces.
            try:
                cql.execute(stmt, paging_state=r.paging_state)
            except InvalidRequest as e:
                assert "no longer available" not in str(e)

# The same state reaching a prepared statement, the only path that re-derives:
# with nothing to pin it must be neither refused nor charged for a re-parse.
def test_paging_resume_from_pre_plan_paging_state_prepared(cql, test_keyspace, scylla_only):
    count = 20
    with new_test_table(cql, test_keyspace,
            "p int, v int, PRIMARY KEY (p)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, v) VALUES (?, ?)")
        for i in range(count):
            cql.execute(insert, [i, 17])
        page_size = 7
        select = cql.prepare(f"SELECT p FROM {table} WHERE v=17 ALLOW FILTERING")
        select.fetch_size = page_size
        with rest_api.scylla_inject_error(cql, "paging_state_without_query_plan"):
            r = cql.execute(select)
            assert len(r.current_rows) == page_size
            assert r.has_more_pages
            index_name = unique_name()
            cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
            wait_for_index(cql, test_keyspace, index_name)
            rederivations = paging_plan_rederivations(cql)
            try:
                cql.execute(select, paging_state=r.paging_state)
            except InvalidRequest as e:
                assert "no longer available" not in str(e)
                assert "cannot serve this one" not in str(e)
            assert paging_plan_rederivations(cql) == rederivations


# Test index representation in system.* tables
def test_index_in_system_tables(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int") as table:
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        if is_scylla(cql):
            res = [ f'{r.keyspace_name}.{r.view_name}' for r in cql.execute('select * from system.built_views')]
            assert f'{test_keyspace}.{index_name}_index' in res
        res = [ f'{r.table_name}::{r.index_name}' for r in cql.execute('select * from system."IndexInfo"')]
        assert f'{test_keyspace}::{index_name}' in res
        res = cql.execute(f'select * from system."IndexInfo" where table_name = \'{test_keyspace}\' AND index_name = \'{index_name}\'').one()
        assert (test_keyspace, index_name) == (res.table_name, res.index_name)

# The following test needs an index that we know is already built. We
# create here an index on an empty table, so it should be built almost
# immediately, but nevertheless we use wait_for_index() to ensure that
# it is (we assume that wait_for_index() works somehow, possibly differently
# on different versions of Scylla and Cassandra).
@pytest.fixture(scope="module")
def built_index(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int") as table:
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        yield (table, index_name)

# Check that a built index is listed in system."IndexInfo". This system
# table was first introduced in Cassandra 2.1.
# This test does not check that a created but not-yet-built index is not
# in IndexInfo.
def test_built_index_in_system_indexinfo(cql, built_index):
    table, index_name = built_index
    keyspace_name, table_name = table.split('.')
    index_info = [ (r.table_name, r.index_name) for r in cql.execute('select * from system."IndexInfo"')]
    # Note that confusingly, the "table_name"  column in IndexInfo is
    # NOT the table's name - it's the keyspace name!
    assert (keyspace_name, index_name) in index_info

# Check that an index is listed in system_schema.indexes. This system
# table was first introduced in Cassandra 3.0, and we also test the
# extra "kind" and "options" fields it contains.
# Note that this table lists all created indexes - not just fully-built
# indexes - but this test doesn't verify that - the index we test on is
# already built.
def test_index_in_system_schema_indexes(cql, built_index):
    table, index_name = built_index
    keyspace_name, table_name = table.split('.')
    res = [r for r in cql.execute('select * from system_schema.indexes') if r.index_name == index_name ]
    assert len(res) == 1
    assert res[0].index_name == index_name
    assert res[0].keyspace_name == keyspace_name
    assert res[0].table_name == table_name
    # While it's not clearly documented anywhere what the "kind" and "options"
    # columns in this table mean, and why, we see that in both Scylla and
    # Cassandra, "kind" is always "COMPOSITES" (for a non-custom index on
    # a non-compact table), and the only thing that "options" contains is
    # a "target" which (in the case of a global index of a single column)
    # contains just the column name, here "v". Let's check that this continues
    # to be the true, and doesn't accidentally regress.
    assert res[0].kind == 'COMPOSITES'
    assert res[0].options == {'target': 'v'}

# Test that the "target" option in system_schema.indexes is serialized
# correctly for secondary indexes on collection columns.
# This format is critical for backward compatibility, as it's read from
# disk on startup to rebuild indexes. An incompatible change would prevent
# existing indexes from being recreated after an upgrade.
def test_global_collection_index_target_serialization(cql, test_keyspace):
    schema = "p int PRIMARY KEY, m map<int,int>, fl frozen<list<int>>"
    with new_test_table(cql, test_keyspace, schema) as table:
        # Scylla normalizes full(col) targets to just the column name;
        # Cassandra keeps the full(col) prefix.
        full_target = "fl" if is_scylla(cql) else "full(fl)"
        cases = [
            ("keys(m)", "keys(m)"),
            ("values(m)", "values(m)"),
            ("entries(m)", "entries(m)"),
            ("full(fl)", full_target),
        ]
        for index_expr, expected_target in cases:
            index_name = unique_name()
            cql.execute(f"CREATE INDEX {index_name} ON {table}({index_expr})")
            wait_for_index(cql, test_keyspace, index_name)

            res = [r for r in cql.execute('select * from system_schema.indexes')
                   if r.index_name == index_name]

            assert len(res) == 1
            assert res[0].kind == 'COMPOSITES'
            assert res[0].options == {'target': expected_target}, \
                f"For index expression '{index_expr}': expected target '{expected_target}', got '{res[0].options}'"

# Test that the "target" option in system_schema.indexes is serialized
# correctly when the indexed column name contains special characters
# (e.g., upper-case, spaces, braces, or keywords like "keys(m)").
# The encoding uses the CQL quoted-identifier form, so e.g. column "hEllo"
# is stored as '"hEllo"'. An incompatible change here would break index
# lookup after an upgrade.
def test_global_index_target_serialization_quoted_names(cql, test_keyspace):
    # Column names requiring quoting in CQL (mixed-case, space, characters
    # that would otherwise be confused with target-format prefixes or JSON).
    quoted_names = ['"hEllo"', '"x y"', '"keys(m)"']
    schema = 'p int PRIMARY KEY, ' + ', '.join(name + " int" for name in quoted_names)
    with new_test_table(cql, test_keyspace, schema) as table:
        for name in quoted_names:
            index_name = unique_name()
            cql.execute(f"CREATE INDEX {index_name} ON {table}({name})")
            wait_for_index(cql, test_keyspace, index_name)

            res = [r for r in cql.execute('select * from system_schema.indexes')
                   if r.index_name == index_name]

            assert len(res) == 1
            assert res[0].kind == 'COMPOSITES'
            # The target is the CQL representation of the column name,
            # i.e., quoted exactly as provided in the CREATE INDEX statement.
            assert res[0].options == {'target': name}, \
                f"For column {name}: got target '{res[0].options}'"

# Test that the "target" option in system_schema.indexes is serialized
# correctly for local secondary indexes. This format is critical for
# backward compatibility, as it's read from disk on startup to rebuild
# indexes. An incompatible change would prevent existing local indexes
# from being recreated after an upgrade.
def test_local_index_target_serialization(cql, test_keyspace, scylla_only):
    schema = "a int, b int, c int, v int, PRIMARY KEY ((a, b), c)"
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}((a, b), v)")
        wait_for_index(cql, test_keyspace, index_name)

        res = [r for r in cql.execute('select * from system_schema.indexes')
               if r.index_name == index_name]

        assert len(res) == 1
        # The target for a local secondary index is stored as JSON.
        assert json.loads(res[0].options['target']) == {"pk": ["a", "b"], "ck": ["v"]}

# Test index representation in REST API
def test_index_in_API(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int") as table:
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        res = rest_api.get_request(cql, f"column_family/built_indexes/{table.replace('.',':')}")
        assert index_name in res


# Test that a LIMIT works correctly across multiple partitions.
# The test creates an index on a partition key column and checks if the LIMIT
# is correctly enforced, i.e., the last partition in the query result is
# truncated. Truncation is required when the last partition participating in the
# query result contains more than one rows, and causes the LIMIT to be exceeded.
#
# Reproduces #22158 - The test fails when LIMIT is 3 because the query result
# contains 4 rows instead of 3. The coordinator applies the LIMIT on the number
# of primary keys it fetches from the index view, and then re-applies the LIMIT
# on each partition it fetches from the base table, but does not truncate the
# last partition if necessary (this would require counting the rows across all
# partitions). If the query result contains more than one partitions, it may
# exceed the LIMIT. The LIMIT is supposed to control the number of rows of the
# whole query result.
#
# As a side effect, the excessive rows in the result also cause the Has_more_pages
# flag to be set, although the result has been exhausted. This happens because
# the last primary key in the query result does not match the last primary key
# from the index view (where the LIMIT is correctly applied). A mismatch is
# always interpreted as more pages being available, which in this case is incorrect.
# See `generate_view_paging_state_from_base_query_results()` for more details.
@pytest.mark.parametrize("use_paging", [False, True])
def test_limit_partition(cql, test_keyspace, use_paging):
    with new_test_table(cql, test_keyspace, 'pk1 int, pk2 int, ck int, primary key ((pk1, pk2), ck)') as table:
        cql.execute(f'CREATE INDEX ON {table}(pk2)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk1, pk2, ck) VALUES (?, ?, ?)')
        cql.execute(stmt, [1, 1, 1])
        cql.execute(stmt, [1, 1, 2])
        cql.execute(stmt, [2, 1, 1])
        cql.execute(stmt, [2, 1, 2])
        fetch_size = 100 if use_paging else None  # 100 is arbitrary; just large enough to exercise the paging path without splitting pages
        # Test LIMIT within a single partition - succeeds.
        stmt = SimpleStatement(f'SELECT pk1, ck FROM {table} WHERE pk2 = 1 LIMIT 1', fetch_size=fetch_size)
        rs = cql.execute(stmt)
        if use_paging:
            assert sorted(rs.current_rows) == [(2,1)]
            assert rs.has_more_pages == False
        else:
            assert sorted(list(rs)) == [(2,1)]
        # Test LIMIT across partitions - reproduces #22158.
        stmt = SimpleStatement(f'SELECT pk1, ck FROM {table} WHERE pk2 = 1 LIMIT 3', fetch_size=fetch_size)
        rs = cql.execute(stmt)
        if use_paging:
            assert sorted(rs.current_rows) == [(1,1), (2,1), (2,2)]
            assert rs.has_more_pages == False
        else:
            assert sorted(list(rs)) == [(1,1), (2,1), (2,2)]

# Same as test_limit_partition above, except that it uses partition slices
# instead of whole partitions. This is achieved by indexing the first clustering
# key column.
@pytest.mark.parametrize("use_paging", [False, True])
def test_limit_partition_slice(cql, test_keyspace, use_paging):
    with new_test_table(cql, test_keyspace, 'pk int, ck1 int, ck2 int, primary key (pk, ck1, ck2)') as table:
        cql.execute(f'CREATE INDEX ON {table}(ck1)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck1, ck2) VALUES (?, ?, ?)')
        cql.execute(stmt, [1, 1, 1])
        cql.execute(stmt, [1, 1, 2])
        cql.execute(stmt, [2, 1, 1])
        cql.execute(stmt, [2, 1, 2])
        fetch_size = 100 if use_paging else None  # 100 is arbitrary; just large enough to exercise the paging path without splitting pages
        # Test LIMIT within a single partition slice - succeeds.
        stmt = SimpleStatement(f'SELECT pk, ck2 FROM {table} WHERE ck1 = 1 LIMIT 1', fetch_size=fetch_size)
        rs = cql.execute(stmt)
        if use_paging:
            assert sorted(rs.current_rows) == [(1,1)]
            assert rs.has_more_pages == False
        else:
            assert sorted(list(rs)) == [(1,1)]
        # Test LIMIT across partition slices - reproduces #22158.
        stmt = SimpleStatement(f'SELECT pk, ck2 FROM {table} WHERE ck1 = 1 LIMIT 3', fetch_size=fetch_size)
        rs = cql.execute(stmt)
        if use_paging:
            assert sorted(rs.current_rows) == [(1,1), (1,2), (2,1)]
            assert rs.has_more_pages == False
        else:
            assert sorted(list(rs)) == [(1,1), (1,2), (2,1)]


# Same as test_limit_partition above, except that the selection includes a
# function, so the query needs more than the rows of the base table read.
# Reproduces #22158.
@pytest.mark.parametrize("use_paging", [False, True])
def test_limit_partition_nontrivial_selection(cql, test_keyspace, use_paging):
    with new_test_table(cql, test_keyspace, 'pk1 int, pk2 int, ck int, v int, primary key ((pk1, pk2), ck)') as table:
        cql.execute(f'CREATE INDEX ON {table}(pk2)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk1, pk2, ck, v) VALUES (?, ?, ?, ?)')
        cql.execute(stmt, [1, 1, 1, 0])
        cql.execute(stmt, [1, 1, 2, 0])
        cql.execute(stmt, [2, 1, 1, 0])
        cql.execute(stmt, [2, 1, 2, 0])
        fetch_size = 100 if use_paging else None
        stmt = SimpleStatement(f'SELECT pk1, ck, writetime(v) FROM {table} WHERE pk2 = 1 LIMIT 1', fetch_size=fetch_size)
        assert len(list(cql.execute(stmt))) == 1
        stmt = SimpleStatement(f'SELECT pk1, ck, writetime(v) FROM {table} WHERE pk2 = 1 LIMIT 3', fetch_size=fetch_size)
        assert len(list(cql.execute(stmt))) == 3


# Same as test_limit_partition_slice above, except that the indexed column is static.
# Reproduces #22158.
@pytest.mark.parametrize("use_paging", [False, True])
def test_static_column_index_with_limit(cql, test_keyspace, use_paging):
    with new_test_table(cql, test_keyspace, 'pk int, ck int, s int STATIC, primary key (pk, ck)') as table:
        cql.execute(f'CREATE INDEX ON {table}(s)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck, s) VALUES (?, ?, ?)')
        cql.execute(stmt, [1, 1, 1])
        cql.execute(stmt, [1, 2, 1])
        cql.execute(stmt, [2, 1, 1])
        cql.execute(stmt, [2, 2, 1])
        fetch_size = 100 if use_paging else None
        # Test LIMIT within a single partition slice - succeeds.
        stmt = SimpleStatement(f'SELECT pk, ck FROM {table} WHERE s = 1 LIMIT 1', fetch_size=fetch_size)
        rs = cql.execute(stmt)
        assert sorted(list(rs)) == [(1,1)]
        # Test LIMIT across partition slices - reproduces #22158.
        stmt = SimpleStatement(f'SELECT pk, ck FROM {table} WHERE s = 1 LIMIT 3', fetch_size=fetch_size)
        rs = cql.execute(stmt)
        assert sorted(list(rs)) == [(1,1), (1,2), (2,1)]

# Same as test_static_column_index_with_limit above, except that the index has
# a stale entry: the static column of one partition changes, but the update of
# the index is lost (injected failure). The post-filter drops the rows of that
# partition, so they must not count against the LIMIT.
@pytest.mark.parametrize("fetch_size", [None, 1, 100])
def test_static_column_index_with_limit_and_stale_entry(cql, test_keyspace, scylla_only, fetch_size):
    injection = 'view_update_generation_failure'
    with new_test_table(cql, test_keyspace, 'pk int, ck int, s int STATIC, primary key (pk, ck)') as table:
        cql.execute(f'CREATE INDEX ON {table}(s)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck, s) VALUES (?, ?, ?)')
        cql.execute(stmt, [1, 1, 1])
        cql.execute(stmt, [1, 2, 1])
        cql.execute(stmt, [2, 1, 1])
        cql.execute(stmt, [2, 2, 1])
        cql.execute(stmt, [3, 1, 1])
        cql.execute(stmt, [3, 2, 1])
        # Make the first partition in token order stale, so that its rows are
        # read first.
        stale_pk = min(cql.execute(f'SELECT DISTINCT pk, token(pk) FROM {table}'), key=lambda r: r[1])[0]
        rest_api.post_request(cql, f'v2/error_injection/injection/{injection}?one_shot=True')
        try:
            if injection not in rest_api.get_request(cql, 'v2/error_injection/injection'):
                skip_env("error injection not enabled in this build")
            cql.execute(f'UPDATE {table} SET s = 2 WHERE pk = {stale_pk}')
        finally:
            rest_api.delete_request(cql, f'v2/error_injection/injection/{injection}')
        # The index still lists the partition under s = 1.
        assert stale_pk in [r[0] for r in cql.execute(f'SELECT pk FROM {table}_s_idx_index WHERE s = 1')]
        stmt = SimpleStatement(f'SELECT pk, ck FROM {table} WHERE s = 1 LIMIT 4', fetch_size=fetch_size)
        rows = list(cql.execute(stmt))
        assert len(rows) == 4
        assert stale_pk not in [r[0] for r in rows]


# Same as test_static_column_index_with_limit above, but with a page size
# smaller than the LIMIT, so that the LIMIT must be tracked across pages
# through the "remaining" field of the paging state. The index view has one
# row per base partition, so each page reads a whole partition, and the
# "remaining" field must count base table rows, not index view rows.
# Reproduces SCYLLADB-6058.
@pytest.mark.xfail(reason="SCYLLADB-6058")
def test_static_column_index_with_limit_across_pages(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'pk int, ck int, s int STATIC, primary key (pk, ck)') as table:
        cql.execute(f'CREATE INDEX ON {table}(s)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck, s) VALUES (?, ?, ?)')
        cql.execute(stmt, [1, 1, 1])
        cql.execute(stmt, [1, 2, 1])
        cql.execute(stmt, [2, 1, 1])
        cql.execute(stmt, [2, 2, 1])
        cql.execute(stmt, [3, 1, 1])
        cql.execute(stmt, [3, 2, 1])
        stmt = SimpleStatement(f'SELECT pk, ck FROM {table} WHERE s = 1 LIMIT 3', fetch_size=1)
        rows = list(cql.execute(stmt))
        # The first partition in token order, then one row of the second one.
        assert rows == [(1, 1), (1, 2), (2, 1)]


# Same as test_limit_partition_slice above, except that it uses a page size
# smaller than the limit to check if the limit is correctly enforced across pages.
#
# Reproduces #22158 - The test fails for all values of LIMIT because the limit
# is always exceeded.
#
# Root cause:
#
# When `generate_view_paging_state_from_base_query_results()` re-adjusts the
# paging state after detecting a drift between the base table read and the
# index view read, it completely discards the current value of the "remaining"
# field of the paging state (to be precise, it sets it to 10000), so the limit
# can no longer be tracked across pages. This drift may happen in two scenarios:
#
# * {rows from base table read} > {rows from index view read}
#
#     Can happen when the index view read hits the page size (like in this test).
#     Recall that paging applies only to index view reads, i.e., base table
#     reads are unpaged and therefore not limited by the page size.
#
# * {rows from base table read} < {rows from index view read}
#
#     Can happen in case of a short read from a replica (e.g., base table has
#     large regular columns).
#     Can also happen if the coordinator's accumulated result exceeds 1MiB
#     (enforced in `do_execute_base_query()`).
#
def test_limit_partition_slice_across_pages(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'pk int, ck1 int, ck2 int, primary key (pk, ck1, ck2)') as table:
        cql.execute(f'CREATE INDEX ON {table}(ck1)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck1, ck2) VALUES (?, ?, ?)')
        cql.execute(stmt, [1, 1, 1])
        cql.execute(stmt, [1, 1, 2])
        cql.execute(stmt, [1, 1, 3])
        cql.execute(stmt, [2, 1, 1])
        cql.execute(stmt, [2, 1, 2])
        cql.execute(stmt, [2, 1, 3])
        num_rows = 6
        for page_size in range(1, num_rows - 1):  # {1..4}
            for limit in range(page_size + 1, num_rows):  # {[page_size+1]..5}
                print(f"page_size={page_size}, limit={limit}")
                stmt = SimpleStatement(f'SELECT pk, ck2 FROM {table} WHERE ck1 = 1 LIMIT {limit}', fetch_size=page_size)
                result = list(cql.execute(stmt))
                expected_all = [(1,1), (1,2), (1,3), (2,1), (2,2), (2,3)]
                assert sorted(result) == sorted(expected_all[:limit])


# Test that a query using a secondary index can handle "short reads" from base table.
#
# A read is short when the query is paged and the page size (in bytes) hits an
# internal memory limit (`query_page_size_in_bytes` cfg option; default is 1MiB).
# In this case, the page is cut before reaching the user's requested page size
# (in number of rows).
#
# Reproduces #25839 - The test fails because the third row (i.e., the last row
# of the first partition) is missing from the query result. This happens because
# the first page is cut short (2 rows suffice to hit the limit), but the code
# assumes that the last partition of the previous page was fully read, so it
# completely ignores it when preparing the second page. This logic is
# implemented in `find_index_partition_ranges()` during the construction of the
# partition range vector.
def test_short_read(cql, test_keyspace):
    page_memory_limit = 1024 if is_scylla(cql) else 1024 * 1024  # 1MiB in Cassandra, 1KiB in Scylla (for faster execution)
    row_size = page_memory_limit // 2  # will cause short read after 2 rows
    with ExitStack() as stack:
        table = stack.enter_context(new_test_table(cql, test_keyspace, 'pk int, ck1 int, ck2 int, data text, primary key (pk, ck1, ck2)'))
        if is_scylla(cql):
            stack.enter_context(config_value_context(cql, 'query_page_size_in_bytes', str(page_memory_limit)))
        cql.execute(f'CREATE INDEX ON {table}(ck1)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck1, ck2, data) VALUES (?, ?, ?, ?)')
        cql.execute(stmt, [1, 1, 1, 'A' * row_size])
        cql.execute(stmt, [1, 1, 2, 'B' * row_size])
        cql.execute(stmt, [1, 1, 3, 'C' * row_size])
        cql.execute(stmt, [2, 1, 1, 'D' * row_size])
        rs = cql.execute(f'SELECT pk, ck2, data FROM {table} WHERE ck1 = 1')
        rows = [(col[0], col[1]) for col in list(rs)]
        assert sorted(rows) == [(1,1), (1,2), (1,3), (2,1)]

# Same as test_short_read above, but with an index on a static column. The
# index view has one row per base partition, so the paging state cannot record
# where in the partition a short read stopped, and the next page skips the rest
# of the partition. Reproduces SCYLLADB-6057.
@pytest.mark.xfail(reason="SCYLLADB-6057")
def test_short_read_static_column(cql, test_keyspace):
    page_memory_limit = 1024 if is_scylla(cql) else 1024 * 1024  # 1MiB in Cassandra, 1KiB in Scylla (for faster execution)
    row_size = page_memory_limit // 2  # will cause short read after 2 rows
    with ExitStack() as stack:
        table = stack.enter_context(new_test_table(cql, test_keyspace, 'pk int, ck int, s int static, data text, primary key (pk, ck)'))
        if is_scylla(cql):
            stack.enter_context(config_value_context(cql, 'query_page_size_in_bytes', str(page_memory_limit)))
        cql.execute(f'CREATE INDEX ON {table}(s)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck, s, data) VALUES (?, ?, ?, ?)')
        cql.execute(stmt, [1, 1, 1, 'A' * row_size])
        cql.execute(stmt, [1, 2, 1, 'B' * row_size])
        cql.execute(stmt, [1, 3, 1, 'C' * row_size])
        cql.execute(stmt, [2, 1, 1, 'D' * row_size])
        rs = cql.execute(f'SELECT pk, ck, data FROM {table} WHERE s = 1')
        rows = [(col[0], col[1]) for col in list(rs)]
        assert sorted(rows) == [(1,1), (1,2), (1,3), (2,1)]

# Same as test_short_read above, but with an index on the map values of a
# static column, and two map entries with the queried value, so the index view
# has two rows for the same partition. With a page size of 1, each comes in its
# own page. The paging state cannot record where in the partition the short
# read on the first page stopped, so on the second page the deduplication of
# partition keys across pages treats the partition as fully read and skips it,
# losing the rest of it. Reproduces SCYLLADB-6057.
@pytest.mark.xfail(reason="SCYLLADB-6057")
def test_short_read_static_column_map_values(cql, test_keyspace):
    page_memory_limit = 1024 if is_scylla(cql) else 1024 * 1024  # 1MiB in Cassandra, 1KiB in Scylla (for faster execution)
    row_size = page_memory_limit // 2  # will cause short read after 2 rows
    with ExitStack() as stack:
        table = stack.enter_context(new_test_table(cql, test_keyspace, 'pk int, ck int, m map<int, int> static, data text, primary key (pk, ck)'))
        if is_scylla(cql):
            stack.enter_context(config_value_context(cql, 'query_page_size_in_bytes', str(page_memory_limit)))
        cql.execute(f'CREATE INDEX ON {table}(m)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck, m, data) VALUES (?, ?, ?, ?)')
        cql.execute(stmt, [1, 1, {1: 2, 3: 2}, 'A' * row_size])
        cql.execute(stmt, [1, 2, {1: 2, 3: 2}, 'B' * row_size])
        cql.execute(stmt, [1, 3, {1: 2, 3: 2}, 'C' * row_size])
        stmt = SimpleStatement(f'SELECT pk, ck, data FROM {table} WHERE m CONTAINS 2', fetch_size=1)
        rs = cql.execute(stmt)
        rows = [(col[0], col[1]) for col in list(rs)]
        assert sorted(rows) == [(1,1), (1,2), (1,3)]

# Another reproducer for issue #25839, this time asking for a count() as
# a user tried in #28026 and noticing that adding an additional column
# to the selection causes the count to become smaller.
def test_short_count(cql, test_keyspace):
    # Newer Scylla have configurable query_page_size_in_bytes so we can set
    # it low to have a faster test. Older Scylla and Cassandra have hard-coded
    # 1MB setting for this so we need to use larger data in this test.
    config = 'query_page_size_in_bytes'
    configurable = is_scylla(cql) and list(cql.execute(f"SELECT value FROM system.config WHERE name='{config}'")) != []
    page_memory_limit = 1024 if configurable else 1024 * 1024
    row_size = page_memory_limit // 2  # will cause short read after 2 rows
    with ExitStack() as stack:
        table = stack.enter_context(new_test_table(cql, test_keyspace, 'pk int, ck1 int, ck2 int, data text, primary key (pk, ck1, ck2)'))
        if configurable:
            stack.enter_context(config_value_context(cql, 'query_page_size_in_bytes', str(page_memory_limit)))
        cql.execute(f'CREATE INDEX ON {table}(ck1)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck1, ck2, data) VALUES (?, ?, ?, ?)')
        cql.execute(stmt, [1, 1, 1, 'A' * row_size])
        cql.execute(stmt, [1, 1, 2, 'B' * row_size])
        cql.execute(stmt, [1, 1, 3, 'C' * row_size])
        cql.execute(stmt, [2, 1, 1, 'D' * row_size])
        rs = list(cql.execute(f'SELECT count(*) FROM {table} WHERE ck1 = 1'))
        assert len(rs) == 1
        assert rs[0].count == 4
        rs = list(cql.execute(f'SELECT count(*), pk, data FROM {table} WHERE ck1 = 1'))
        assert len(rs) == 1
        assert rs[0].count == 4

# Reproducer for the first bug of SCYLLADB-4057: a base page which ends on a
# range tombstone bound resumes after the bound's key, not before it.
# The index on the first clustering column makes the base read cover a slice
# of the partition. The first page returns (0,0,0) and stops on the range
# tombstone which opens before (0,0,1). The paging state loses the bound
# weight, so the next page would start after (0,0,1) and skip it.
# Issue #25839 hides this bug: the next page skips the rest of partition 0,
# because find_index_partition_ranges() skips every index entry of the
# partition which the paging state names.
@pytest.mark.xfail(reason="SCYLLADB-4057, issue #25839")
def test_index_paging_resumes_before_range_tombstone_bound(cql, test_keyspace, scylla_only):
    schema = 'pk int, ck1 int, ck2 int, PRIMARY KEY (pk, ck1, ck2)'
    with new_test_table(cql, test_keyspace, schema, extra=" WITH tombstone_gc = {'mode': 'disabled'}") as table:
        cql.execute(f'CREATE INDEX ON {table}(ck1)')
        cql.execute(f'INSERT INTO {table} (pk, ck1, ck2) VALUES (0, 0, 0)')
        cql.execute(f'DELETE FROM {table} WHERE pk=0 AND ck1=0 AND ck2 >= 1 AND ck2 <= 2')
        for ck2 in (1, 2, 3):
            cql.execute(f'INSERT INTO {table} (pk, ck1, ck2) VALUES (0, 0, {ck2})')
        with config_value_context(cql, 'query_tombstone_page_limit', '1'):
            stmt = SimpleStatement(f'SELECT pk, ck1, ck2 FROM {table} WHERE ck1 = 0')
            assert list(cql.execute(stmt)) == [(0, 0, 0), (0, 0, 1), (0, 0, 2), (0, 0, 3)]

# The number of reads of `table` which the node served as a replica. Each
# read of one partition of the table counts once.
def table_reads(cql, table):
    ks, cf = table.split('.')
    metrics = ScyllaMetrics.query(cql)
    return metrics.get('scylla_column_family_read_latency_count', {'ks': ks, 'cf': cf}) or 0

# An indexed query must stop reading the base table when a base table read
# ends the page short. Each base table read of an index page continues a
# short result which may not end the page. It reads the rest of the cursor's
# partition, and then the rest of the read's partitions. If the read of the
# rest of the partition is short again and ends the page, the read of the
# rest of the partitions is wasted work, since the page drops its result.
# If it failed, the page would fail.
# The partitions are, in token order: p1 = 9, 7, 4, and then six more. They
# all have p2 = 1, and the query reads them through the index on p2 with a
# tombstone limit of 3. A swallowed view update failure leaves an index entry
# for the deleted row of partition 9, so its read returns no row. The next
# read reads partitions 7 and 4. Partition 7 has the live row c=3 between
# three row tombstones on each side. Its read stops on the first three
# tombstones, before it returns a row, so the page goes on with the rest of
# partition 7. That read returns c=3 and stops short on the last three
# tombstones, which ends the page. So the first page reads at most four
# partitions: 9, 7, 4 and the rest of 7. Without READ_FRONTIERS, the page
# ends with the read of partitions 7 and 4, after three.
def test_partition_key_index_stops_reading_after_short_page(cql, test_keyspace, scylla_only):
    injection = 'view_update_generation_failure'
    schema = 'p1 int, p2 int, c int, PRIMARY KEY ((p1, p2), c)'
    with new_test_table(cql, test_keyspace, schema, extra=" WITH tombstone_gc = {'mode': 'disabled'}") as table:
        cql.execute(f'CREATE INDEX ON {table}(p2)')
        others = [0, 5, 8, 6, 2, 1, 3]
        cql.execute(f'INSERT INTO {table} (p1, p2, c) VALUES (9, 1, 0)')
        try:
            rest_api.post_request(cql, f'v2/error_injection/injection/{injection}?one_shot=True')
            if injection not in rest_api.get_request(cql, 'v2/error_injection/injection'):
                skip_env("error injection not enabled in this build")
            cql.execute(f'DELETE FROM {table} WHERE p1 = 9 AND p2 = 1 AND c = 0')
        finally:
            rest_api.delete_request(cql, f'v2/error_injection/injection/{injection}')
        for c in (0, 1, 2, 4, 5, 6):
            cql.execute(f'DELETE FROM {table} WHERE p1 = 7 AND p2 = 1 AND c = {c}')
        cql.execute(f'INSERT INTO {table} (p1, p2, c) VALUES (7, 1, 3)')
        for p1 in [4] + others:
            cql.execute(f'INSERT INTO {table} (p1, p2, c) VALUES ({p1}, 1, 0)')
        # The index lists the partitions in token order, with the stale entry
        # of partition 9 first.
        assert [r.p1 for r in cql.execute(f'SELECT p1 FROM {table}_p2_idx_index WHERE p2 = 1')] == [9, 7, 4] + others
        with config_value_context(cql, 'query_tombstone_page_limit', '3'):
            stmt = SimpleStatement(f'SELECT p1, c FROM {table} WHERE p2 = 1', fetch_size=100)
            reads_before = table_reads(cql, table)
            cql.execute(stmt)
            first_page_reads = table_reads(cql, table) - reads_before
            assert first_page_reads <= 4

# Reproducer for the second bug of SCYLLADB-4057: a base page without rows
# makes the next page start after the end of the index page, so the keys
# which the base page did not read are skipped.
# A swallowed view update failure leaves an index entry for the deleted row
# (0,0). The base read of (0,0) stops on the row tombstone before it returns
# a row. The next page then starts after (0,2), the end of the index page,
# and (0,1) and (0,2) are skipped.
@pytest.mark.xfail(reason="SCYLLADB-4057")
def test_index_paging_resumes_after_empty_base_page(cql, test_keyspace, scylla_only):
    injection = 'view_update_generation_failure'
    schema = 'pk int, ck int, v int, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema, extra=" WITH tombstone_gc = {'mode': 'disabled'}") as table:
        cql.execute(f'CREATE INDEX ON {table}(v)')
        for ck in range(6):
            cql.execute(f'INSERT INTO {table} (pk, ck, v) VALUES (0, {ck}, 7)')
        try:
            rest_api.post_request(cql, f'v2/error_injection/injection/{injection}?one_shot=True')
            if injection not in rest_api.get_request(cql, 'v2/error_injection/injection'):
                skip_env("error injection not enabled in this build")
            cql.execute(f'DELETE FROM {table} WHERE pk=0 AND ck=0')
        finally:
            rest_api.delete_request(cql, f'v2/error_injection/injection/{injection}')
        with config_value_context(cql, 'query_tombstone_page_limit', '1'):
            stmt = SimpleStatement(f'SELECT pk, ck FROM {table} WHERE v = 7', fetch_size=3)
            assert list(cql.execute(stmt)) == [(0, ck) for ck in range(1, 6)]

# A paged query on an index of a static column must return the static-only
# row of a partition whose base table read stops inside the partition.
# Partition `pending_pk` has a live static row and more row tombstones than
# the tombstone limit, so the base table read stops inside it before it can
# tell whether the partition has a live clustering row. The coordinator then
# leaves out the partition's static-only row, and the base table read must
# continue the partition to decide it. Otherwise the row is lost: the page
# either returns the index view's paging state unchanged, when the base read
# returned no row, which also loses the other partitions of the index view
# page, or names the partition, so that the next page starts after it.
# Partition 5 is the first one in token order, and partition 8 the
# third one, so that a base table read of 2 partitions returns a row before
# it stops inside partition 8.
@pytest.mark.parametrize("pending_pk", [5, 8])
@pytest.mark.parametrize("fetch_size", [1, 3, 100])
def test_static_column_index_static_row_after_tombstones(cql, test_keyspace, pending_pk, fetch_size, scylla_only):
    schema = 'pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)'
    with new_test_table(cql, test_keyspace, schema, extra=" WITH tombstone_gc = {'mode': 'disabled'}") as table:
        cql.execute(f'CREATE INDEX ON {table}(s)')
        for pk in range(10):
            if pk == pending_pk:
                cql.execute(f'INSERT INTO {table} (pk, s) VALUES ({pk}, 1)')
                for ck in range(10):
                    cql.execute(f'DELETE FROM {table} WHERE pk = {pk} AND ck = {ck}')
            else:
                cql.execute(f'INSERT INTO {table} (pk, ck, s, v) VALUES ({pk}, 0, 1, {pk})')
        expected = [(pk, None if pk == pending_pk else 0, 1) for pk in range(10)]
        with config_value_context(cql, 'query_tombstone_page_limit', '3'):
            stmt = SimpleStatement(f'SELECT pk, ck, s FROM {table} WHERE s = 1', fetch_size=fetch_size)
            assert sorted(cql.execute(stmt)) == expected

# A paged query on an index of a partition key column must not return a
# static-only row for a partition whose rows an earlier page returned.
# Partition (0, 1) has a live static row and the live rows c=0 and c=1, which
# the first page returns. A swallowed view update failure leaves an index
# entry for the deleted row c=5, so the second page reads the partition from
# after c=1 up to c=5. The rows c=2..4 were deleted without ever being
# written, so the base table has their tombstones and the index view has
# nothing for them. The base table read stops on these tombstones, inside the
# partition, before it returns a row. The read which continues it finds no
# live row either.
# A replica returns a static-only row only to a read which selects the whole
# partition or asks for static content. The read of the second page starts
# after c=1, so it can never yield a static-only row, and the read which
# continues it must not ask for one. If the continuation asked for static
# content, as for a partition whose static-only row is pending, the second
# page would return the row (0, null, 1).
# With tombstone_limit=1, several reads continue the page. With
# tombstone_limit=3, one read stops after the three tombstones, and the next
# one reaches the end of its range.
@pytest.mark.parametrize("tombstone_limit", [1, 3])
def test_partition_key_index_no_static_only_row_after_returned_rows(cql, test_keyspace, tombstone_limit, scylla_only):
    injection = 'view_update_generation_failure'
    schema = 'p1 int, p2 int, c int, s int static, v int, PRIMARY KEY ((p1, p2), c)'
    with new_test_table(cql, test_keyspace, schema, extra=" WITH tombstone_gc = {'mode': 'disabled'}") as table:
        cql.execute(f'CREATE INDEX ON {table}(p2)')
        for c in (0, 1, 5):
            cql.execute(f'INSERT INTO {table} (p1, p2, c, s, v) VALUES (0, 1, {c}, 1, 1)')
        for c in (2, 3, 4):
            cql.execute(f'DELETE FROM {table} WHERE p1 = 0 AND p2 = 1 AND c = {c}')
        try:
            rest_api.post_request(cql, f'v2/error_injection/injection/{injection}?one_shot=True')
            if injection not in rest_api.get_request(cql, 'v2/error_injection/injection'):
                skip_env("error injection not enabled in this build")
            cql.execute(f'DELETE FROM {table} WHERE p1 = 0 AND p2 = 1 AND c = 5')
        finally:
            rest_api.delete_request(cql, f'v2/error_injection/injection/{injection}')
        # The index still lists the deleted row c=5.
        assert 5 in [r.c for r in cql.execute(f'SELECT c FROM {table}_p2_idx_index WHERE p2 = 1')]
        with config_value_context(cql, 'query_tombstone_page_limit', str(tombstone_limit)):
            stmt = SimpleStatement(f'SELECT p1, c, s FROM {table} WHERE p2 = 1', fetch_size=2)
            assert [tuple(row) for row in cql.execute(stmt)] == [(0, 0, 1), (0, 1, 1)]

# Test that a LIMIT works correctly when the query is paged and the base table
# reads are short.
#
# Basically the same as test_short_read above, but with a LIMIT.
#
# Reproduces #22158 - The test triggers the second scenario listed in the comment for
# test_limit_partition_slice_across_pages, that is a short read from the base table.
# This causes the limit to be exceeded.
#
# The first partition has a row past the limit, so the base table read of the
# page after the short read must also stop at the limit.
#
# The test is also affected by #25839, which causes the rest of the first
# partition to be missing from the result, but this is not the main point of
# this test.
def test_limit_partition_slice_short_read(cql, test_keyspace):
    page_memory_limit = 1024 * 1024  # 1MiB
    row_size = page_memory_limit // 2  # will cause short read after 2 rows
    with new_test_table(cql, test_keyspace, 'pk int, ck1 int, ck2 int, data text, primary key (pk, ck1, ck2)') as table:
        cql.execute(f'CREATE INDEX ON {table}(ck1)')
        stmt = cql.prepare(f'INSERT INTO {table} (pk, ck1, ck2, data) VALUES (?, ?, ?, ?)')
        cql.execute(stmt, [1, 1, 1, 'A' * row_size])
        cql.execute(stmt, [1, 1, 2, 'B' * row_size])
        cql.execute(stmt, [1, 1, 3, 'C' * row_size])
        cql.execute(stmt, [1, 1, 4, 'X' * row_size])
        cql.execute(stmt, [2, 1, 1, 'D' * row_size])
        cql.execute(stmt, [2, 1, 2, 'E' * row_size])
        stmt = SimpleStatement(f'SELECT pk, ck2, data FROM {table} WHERE ck1 = 1 LIMIT 3')
        rs = list(cql.execute(stmt))
        rows = [(col[0], col[1]) for col in rs]
        assert rows == [(1,1), (1,2), (1,3)]


def test_index_metrics(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int") as table:
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")
        wait_for_index(cql, test_keyspace, index_name)
        initial_metrics = ScyllaMetrics.query(cql)
        initial_count = initial_metrics.get(f'scylla_index_query_latencies_count', {"idx": index_name, "ks": test_keyspace})
        if initial_count is None:
            initial_count = 0
        cql.execute(f"SELECT * FROM {table} WHERE v=1")
        current_metrics = ScyllaMetrics.query(cql)
        current_count = current_metrics.get(f'scylla_index_query_latencies_count', {"idx": index_name, "ks": test_keyspace})
        assert current_count - initial_count == 1

# An aggregation (such as sum()) returns only one row, but needs to use some
# paging when it is reads data internally. select_internal_page_size controls
# the page size of this internal paging, and defaults to a high number 10,000.
# This fixture allows a test to temporarily set a lower internal page size
# so we can write smaller tests with less data. This fixture sets the internal
# page size temporarily to 50 - and returns that number 50.
# In Cassandra, this configuration option is meaningless, so this function
# returns the same value 50 without changing anything in the configuration,
# to allow tests using this fixture to continue passing on Cassandra.
@pytest.fixture(scope="function")
def small_select_internal_page_size(cql, test_keyspace):
    select_internal_page_size = 50
    if not is_scylla(cql):
        yield select_internal_page_size
    else:
        with config_value_context(cql, 'select_internal_page_size', str(select_internal_page_size)):
            yield select_internal_page_size

# Test combination of indexing, paging and aggregation.
# Indexed queries used to erroneously return partial per-page results
# for aggregation queries, as described in issue #4540. This test
# (originally written in C++ in commit 3d9a37f28fe) reproduced that bug.
def test_indexing_paging_and_aggregation(cql, test_keyspace, small_select_internal_page_size):
    row_count = 2 * small_select_internal_page_size + 42
    with new_test_table(cql, test_keyspace, 'id int primary key, v int') as table:
        cql.execute(f'CREATE INDEX ON {table}(v)')
        stmt = cql.prepare(f'INSERT INTO {table} (id, v) VALUES (?, ?)')
        for i in range(row_count):
            cql.execute(stmt, [i + 1, i % 2])
        # In Scylla, in a single-node test materialized views and therefore
        # secondary indexes have synchronous updates, so we can read the
        # indexed data immediately. In Cassandra, secondary indexes are
        # always synchronously updated (they don't use materialized views).
        res = list(cql.execute(f'SELECT sum(id) FROM {table} WHERE v = 1'))
        # Aggregation (like sum(id)) internally pages through the data
        # select_internal_page_size rows at a time, but even though
        # we have more rows than that in the table, it must only return a
        # single result row when all the data was aggregated - the CQL API
        # doesn't allow it to return return partial, per-page, results.
        # The expression in the following assert computes the sum of the
        # v=1 entries, which are the even-numbered ids up to row_count.
        # A short proof sketch (remember that row_count is even):
        #  2 + 4 + 6 + ... row_count
        #           = 2 * (1 + 2 + 3 + ... row_count/2)
        # According to Gauss's summation formula (easily proved by a child),
        #           = 2 * (row_count/2 * (row_count/2 + 1)) / 2
        #           = row_count/2 * (row_count/2 + 1)
        #           = row_count*row_count/4 + row_count/2
        # We have below several other similar formulas, the margin is too
        # narrow to include the proofs for all of them :-)
        assert res == [(row_count * row_count // 4 + row_count // 2,)]
        # If we specify a page size ("fetch_size") on the request, it is not
        # expected to change anything, since the output is just one row.
        # However, the aggregation may use this page size to control its
        # internal paging through the data instead of using
        # select_internal_page_size. This test doesn't actually check
        # which of those are used, but that whatever is used, should work.
        stmt = SimpleStatement(f'SELECT sum(id) FROM {table} WHERE v = 0', fetch_size=2)
        assert list(cql.execute(stmt)) == [(row_count * row_count // 4,)]
        # Same check as we did for sum(), but for avg()
        res = list(cql.execute(f'SELECT avg(id) FROM {table} WHERE v = 1'))
        assert res == [(row_count // 2 + 1,)]

    # Test the same thing again, but this time the indexed column is a
    # clustering key column, not the first one. After issue #3405 we
    # have a special code path for indexing composite non-prefix clustering
    # keys, so we want to exercise it too.
    with new_test_table(cql, test_keyspace, 'id int, c1 int, c2 int, primary key(id, c1, c2)') as table:
        cql.execute(f'CREATE INDEX ON {table}(c2)')
        stmt = cql.prepare(f'INSERT INTO {table} (id, c1, c2) VALUES (?, ?, ?)')
        for i in range(row_count):
            cql.execute(stmt, [i + 1, i + 1, i % 2])
        stmt = SimpleStatement(f'SELECT sum(id) FROM {table} WHERE c2 = 0', fetch_size=2)
        assert list(cql.execute(stmt)) == [(row_count * row_count // 4,)]
        stmt = SimpleStatement(f'SELECT avg(id) FROM {table} WHERE c2 = 1', fetch_size=3)
        assert list(cql.execute(stmt)) == [(row_count / 2 + 1,)]

# Verify that a newly created secondary index has
# the property `tombstone_gc` set to some value.
#
# Reproducer of scylladb/scylladb#26542
def test_tombstone_gc_property(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int") as table:
        index_name = unique_name()
        cql.execute(f"CREATE INDEX {index_name} ON {table}(v)")

        desc_row = cql.execute(f"DESCRIBE MATERIALIZED VIEW {test_keyspace}.{index_name}_index").one()
        assert "tombstone_gc = {" in desc_row.create_statement

# Verify that a newly created unnamed secondary index has
# the property `tombstone_gc` set to some value.
#
# Reproducer of scylladb/scylladb#26542
def test_tombstone_gc_property_unnamed_index(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int") as table:
        cql.execute(f"CREATE INDEX ON {table}(v)")

        desc_row = cql.execute(f"DESCRIBE MATERIALIZED VIEW {table}_v_idx_index").one()
        assert "tombstone_gc = {" in desc_row.create_statement

# Verify that if a write includes a static row update on a table with a secondary
# index on a regular (non-static) collection column, it doesn't fail.
#
# Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-2030
def test_static_row_update_with_regular_set_index(cql, test_keyspace):
    schema = 'pk int, ck int, s int STATIC, x set<text>, PRIMARY KEY(pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(x)")

        # Test updating both static and non-static columns in the same write
        cql.execute(f"INSERT INTO {table} (pk, ck, s, x) VALUES (1, 2, 3, {{'test'}})")
        assert [(1, 2, 3, {'test'})] == list(cql.execute(f"SELECT * FROM {table} WHERE pk = 1 AND ck = 2"))
        assert [(1, 2, 3, {'test'})] == list(cql.execute(f"SELECT * FROM {table} WHERE x CONTAINS 'test'"))

        # Test updating just the static column
        cql.execute(f"UPDATE {table} SET s = 4 WHERE pk = 1")
        assert [(1, 2, 4, {'test'})] == list(cql.execute(f"SELECT * FROM {table} WHERE pk = 1 AND ck = 2"))
        assert [(1, 2, 4, {'test'})] == list(cql.execute(f"SELECT * FROM {table} WHERE x CONTAINS 'test'"))

# Verify that if a write includes a regular row update on a table with a secondary
# index on a static collection column, it doesn't fail.
#
# Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-2030
def test_regular_row_update_with_static_set_index(cql, test_keyspace):
    schema = 'pk int, ck int, s set<text> STATIC, x int, PRIMARY KEY(pk, ck)'
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE INDEX ON {table}(s)")

        # Test updating both static and non-static columns in the same write
        cql.execute(f"INSERT INTO {table} (pk, ck, s, x) VALUES (1, 2, {{'test'}}, 3)")
        assert [(1, 2, {'test'}, 3)] == list(cql.execute(f"SELECT * FROM {table} WHERE pk = 1"))
        assert [(1, 2, {'test'}, 3)] == list(cql.execute(f"SELECT * FROM {table} WHERE s CONTAINS 'test'"))

        # Test updating just the regular column
        cql.execute(f"UPDATE {table} SET x = 4 WHERE pk = 1 AND ck = 2")
        assert [(1, 2, {'test'}, 4)] == list(cql.execute(f"SELECT * FROM {table} WHERE pk = 1 AND ck = 2"))
        assert [(1, 2, {'test'}, 4)] == list(cql.execute(f"SELECT * FROM {table} WHERE s CONTAINS 'test'"))

# Test that IS NULL and IS NOT NULL operators work on indexed columns
# but require ALLOW FILTERING since secondary indexes cannot efficiently
# support null checks. The materialized view backing the secondary index
# has a partition for each value of the indexed column, but does not have
# a partition for the NULL key (NULL cannot be a key in a materialized view).
# IS [NOT] NULL in a regular SELECT filter is a Scylla extension - Cassandra
# only accepts IS NOT NULL in materialized view creation - so the test is
# scylla_only.
# Reproducer for issue #8517
def test_is_null_with_secondary_index(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, "p int, c int, v int, PRIMARY KEY (p, c)") as table:
        # Create secondary index on v
        cql.execute(f"CREATE INDEX ON {table}(v)")

        # Insert test data with some NULL values in indexed column
        cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (1, 1, 10)")
        cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (1, 2, 20)")
        cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (1, 3, NULL)")
        cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (2, 1, 10)")
        cql.execute(f"INSERT INTO {table} (p, c, v) VALUES (2, 2, NULL)")

        # IS NULL on indexed column should require ALLOW FILTERING
        # because the index cannot efficiently support it
        with pytest.raises(InvalidRequest, match='ALLOW FILTERING'):
            cql.execute(f"SELECT * FROM {table} WHERE v IS NULL")

        # IS NOT NULL on indexed column should also require ALLOW FILTERING
        with pytest.raises(InvalidRequest, match='ALLOW FILTERING'):
            cql.execute(f"SELECT * FROM {table} WHERE v IS NOT NULL")

        # With ALLOW FILTERING, IS NULL should work correctly
        result = list(cql.execute(f"SELECT * FROM {table} WHERE v IS NULL ALLOW FILTERING"))
        assert {(r.p, r.c) for r in result} == {(1, 3), (2, 2)}

        # With ALLOW FILTERING, IS NOT NULL should work correctly
        result = list(cql.execute(f"SELECT * FROM {table} WHERE v IS NOT NULL ALLOW FILTERING"))
        assert {(r.p, r.c) for r in result} == {(1, 1), (1, 2), (2, 1)}

        # Can combine IS NULL with partition key restriction
        result = list(cql.execute(f"SELECT * FROM {table} WHERE p = 1 AND v IS NULL ALLOW FILTERING"))
        assert [r.c for r in result] == [3]

        # Regular EQ query on indexed column should work without ALLOW FILTERING
        result = list(cql.execute(f"SELECT * FROM {table} WHERE v = 10"))
        assert {(r.p, r.c) for r in result} == {(1, 1), (2, 1)}

# Reproducer for SCYLLADB-2817: force the index (a materialized view) to
# diverge from the base table, then check that an indexed query still returns
# only rows matching the WHERE clause. The orchestration, via error injections:
#  1. Write rows and flush BEFORE creating the index - backfill reads the
#     sstable snapshot, which has (1,1,1,1) = v3.
#  2. Create the index and step the builder with two pauses, pinning the
#     ordering: it scans the flushed snapshot now (before the overwrites
#     below), but holds the generated postings unapplied.
#  3. Overwrite (1,1,1,1) to v=4 then v=5, with the v=4 view update dropped
#     by an injected, swallowed failure - so no tombstone will cover the
#     builder's stale v=3 posting. Re-insert the other v=3 rows normally.
#  4. Query (correct), release the builder: the stale v=3 -> (1,1,1,1)
#     posting lands, pointing at a base row that has v=5.
#  5. Query again: the stale posting must not produce a v=5 row for "v = 3".
#     The read path re-validates the indexed column against the base row, so
#     the stale posting stays in the view but is filtered out of the result.
# The test is skipped without tablets: the bug isn't tablets-specific, but
# this orchestration pauses the view building worker, which only builds
# views of tables using tablets (see docs/dev/view-building-coordinator.md).
# Views of tables using vnodes are built differently, without these pauses.
def test_index_query_with_stale_index_entry(cql, test_keyspace, skip_without_tablets):
    def inj_enable(err, one_shot=False):
        rest_api.post_request(cql, f'v2/error_injection/injection/{err}?one_shot={one_shot}')
        if err not in rest_api.get_request(cql, 'v2/error_injection/injection'):
            skip_env("error injection not enabled in this build")
    def inj_disable(err):
        rest_api.delete_request(cql, f'v2/error_injection/injection/{err}')
    def inj_message(err):
        rest_api.post_request(cql, f'v2/error_injection/injection/{err}/message')
    def inj_enters(err):
        try:
            return int(rest_api.get_request(cql, f'v2/error_injection/injection/{err}/enters'))
        except Exception:
            return -1
    def wait_for(what, cond):
        deadline = time.time() + 60
        while not cond():
            assert time.time() < deadline, f"timed out waiting for {what}"
            time.sleep(0.2)

    pause_scan = "view_building_worker_pause_build_range_task"
    pause_apply = "populate_views_pause_before_apply"
    fail_update = "view_update_generation_failure"

    schema = 'pk int, c1 int, c2 int, c3 int, v int, PRIMARY KEY (pk, c1, c2, c3)'
    with new_test_table(cql, test_keyspace, schema) as table:
        ins = f"INSERT INTO {table} (pk, c1, c2, c3, v) VALUES"
        q_range = f"SELECT * FROM {table} WHERE pk = 1 AND c1 > 0 AND c1 < 5 AND c2 = 1 AND v = 3 ALLOW FILTERING"
        q_in = f"SELECT * FROM {table} WHERE pk = 1 AND c1 IN(0,1,2) AND c2 = 1 AND v = 3 ALLOW FILTERING"
        expected = [(1, 1, 1, 3, 3)]
        try:
            # (1) data before the index exists; flush - backfill reads sstables.
            for i in (1, 2, 3):
                cql.execute(f"{ins} (1, 1, 1, 1, {i})")
                cql.execute(f"{ins} (1, 1, 1, {i}, {i})")
                cql.execute(f"{ins} (1, 1, {i}, {i}, {i})")
                cql.execute(f"{ins} (1, {i}, {i}, {i}, {i})")
            nodetool.flush(cql, table)

            # (2) create the index; pause the builder before its scan...
            inj_enable(pause_scan)
            inj_enable(pause_apply)
            cql.execute(f"CREATE INDEX v_idx_2817 ON {table} (v)")
            wait_for("builder to reach the scan pause", lambda: inj_enters(pause_scan) >= 1)

            # ...release the scan; generation runs and parks before apply.
            inj_message(pause_scan)
            inj_disable(pause_scan)
            wait_for("builder to reach the apply pause", lambda: inj_enters(pause_apply) >= 1)

            # (3) legit v3 rows via the regular write path...
            cql.execute(f"{ins} (1, 1, 1, 3, 3)")
            cql.execute(f"{ins} (1, 1, 3, 3, 3)")
            cql.execute(f"{ins} (1, 3, 3, 3, 3)")
            # ...and the overwrites; the v=4 write's view update is swallowed.
            inj_enable(fail_update, one_shot=True)
            cql.execute(f"{ins} (1, 1, 1, 1, 4)")
            cql.execute(f"{ins} (1, 1, 1, 4, 4)")
            cql.execute(f"{ins} (1, 1, 4, 4, 4)")
            cql.execute(f"{ins} (1, 4, 4, 4, 4)")
            for i in (5,):
                cql.execute(f"{ins} (1, 1, 1, 1, {i})")
                cql.execute(f"{ins} (1, 1, 1, {i}, {i})")
                cql.execute(f"{ins} (1, 1, {i}, {i}, {i})")
                cql.execute(f"{ins} (1, {i}, {i}, {i}, {i})")

            # The base is correct: (1,1,1,1) has v=5.
            assert [r.v for r in cql.execute(f"SELECT v FROM {table} WHERE pk=1 AND c1=1 AND c2=1 AND c3=1")] == [5]

            # (4) before the stale posting lands, both queries are correct.
            assert sorted(tuple(r) for r in cql.execute(q_range)) == expected
            assert sorted(tuple(r) for r in cql.execute(q_in)) == expected

            # (5) release the apply; wait until the stale v=3 posting for
            # (1,1,1,1) is in the index view.
            inj_message(pause_apply)
            inj_disable(pause_apply)
            ks = table.split('.')[0]
            viewq = f'SELECT pk, c1, c2, c3 FROM {ks}."v_idx_2817_index" WHERE v = 3'
            wait_for("stale posting to land",
                     lambda: (1, 1, 1, 1) in [tuple(r) for r in cql.execute(viewq)])

            # The index has now diverged from the base: it claims (1,1,1,1)
            # has v=3, the base says v=5. The queries must still be correct -
            # a returned row must match the WHERE clause.
            assert sorted(tuple(r) for r in cql.execute(q_in)) == expected
            assert sorted(tuple(r) for r in cql.execute(q_range)) == expected
        finally:
            for err in (pause_scan, pause_apply, fail_update):
                try:
                    inj_disable(err)
                except Exception:
                    pass

#############################################################################
# The following tests were translated from scylla-dtest's
# secondary_indexes_test.py.
#############################################################################

# Test that a query using an index on a table with many partitions finds
# all the matching rows, both in a regular table and in a COMPACT STORAGE
# table (CASSANDRA-11104 was about such queries missing rows when the
# partitions are spread over many token ranges - vnodes - so the test also
# runs on a keyspace with vnodes).
# Translated from scylla-dtest's secondary_indexes_test.py::TestSecondaryIndexes::test_query_indexes_with_vnodes.
@pytest.mark.parametrize('test_keyspace', ['tablets', 'vnodes'], indirect=True)
@pytest.mark.parametrize('extra', ['', 'WITH COMPACT STORAGE'])
def test_index_query_many_partitions(cql, test_keyspace, compact_storage, extra):
    with new_test_table(cql, test_keyspace, 'key int PRIMARY KEY, b int', extra) as table:
        index = unique_name()
        cql.execute(f'CREATE INDEX {index} ON {table}(b)')
        wait_for_index(cql, test_keyspace, index)
        insert = cql.prepare(f'INSERT INTO {table} (key, b) VALUES (?, ?)')
        for i in range(100):
            cql.execute(insert, [i, i % 2])
        assert sorted(cql.execute(f'SELECT * FROM {table} WHERE b = 0')) == [(i, 0) for i in range(0, 100, 2)]

# Test that an index on two or more columns can't be created, unless it is
# a CUSTOM index.
# Translated from scylla-dtest's secondary_indexes_test.py::TestSecondaryIndexes::test_multi_column_index.
def test_index_multiple_columns(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'key int PRIMARY KEY, b int, c int, d int, e int, f int, g int') as table:
        for columns in ['b, c', 'b, c, d, e, f, g']:
            with pytest.raises(InvalidRequest, match='Only CUSTOM indexes support multiple columns'):
                cql.execute(f'CREATE INDEX ON {table}({columns})')

# Like test_index_multiple_columns, for a local index: a local index can
# only index one column in addition to the partition key. Local indexes are
# a Scylla-only feature.
# Translated from scylla-dtest's secondary_indexes_test.py::TestLocalIndexes::test_multi_column_local_index.
def test_local_index_multiple_columns(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'key int PRIMARY KEY, b int, c int, d int, e int, f int, g int') as table:
        for columns in ['b, c', 'b, c, d, e, f, g']:
            with pytest.raises(InvalidRequest, match='Only CUSTOM indexes support multiple columns'):
                cql.execute(f'CREATE INDEX ON {table}((key), {columns})')

# The following tests check that when the indexed column's value expires
# (its TTL passes), the row is no longer found through the index, and that
# a TTL on a non-indexed column doesn't affect the index. They create a
# table with an index on column b, and a row with b=1, c=2.
@contextmanager
def table_with_index_for_ttl(cql, test_keyspace, local=False):
    with new_test_table(cql, test_keyspace, 'key int PRIMARY KEY, b int, c int') as table:
        cql.execute(f'INSERT INTO {table} (key, b, c) VALUES (0, 1, 2)')
        index = unique_name()
        cql.execute(f'CREATE INDEX {index} ON {table}({"(key), " if local else ""}b)')
        wait_for_index(cql, test_keyspace, index)
        yield table, f'{test_keyspace}.{index}_index'

# Test that when the indexed column expires, the row is no longer found
# through the index.
# Translated (except the checks of the index's view, which are in
# test_index_ttl_indexed_column_view below) from
# scylla-dtest's secondary_indexes_test.py::TestSecondaryIndexes::test_ttl_index_column.
def test_index_ttl_indexed_column(cql, test_keyspace, clock):
    with table_with_index_for_ttl(cql, test_keyspace) as (table, _):
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 1')) == [(0, 1, 2)]
        cql.execute(f'UPDATE {table} USING TTL {clock.ttl} SET b = 3 WHERE key = 0')
        assert list(cql.execute(f'SELECT * FROM {table} WHERE key = 0')) == [(0, 3, 2)]
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 3')) == [(0, 3, 2)]
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 1')) == []
        clock.jump(clock.ttl + 1)
        assert list(cql.execute(f'SELECT * FROM {table} WHERE key = 0')) == [(0, None, 2)]
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 3')) == []
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 1')) == []

# Test that when the indexed column expires, its row in the materialized
# view which Scylla uses to implement the index expires too. This is
# scylla_only because it reads that view directly.
# Translated from the view checks of
# scylla-dtest's secondary_indexes_test.py::TestSecondaryIndexes::test_ttl_index_column.
def test_index_ttl_indexed_column_view(cql, test_keyspace, clock, scylla_only):
    with table_with_index_for_ttl(cql, test_keyspace) as (table, view):
        cql.execute(f'UPDATE {table} USING TTL {clock.ttl} SET b = 3 WHERE key = 0')
        assert list(cql.execute(f'SELECT key, b FROM {view}')) == [(0, 3)]
        clock.jump(clock.ttl + 1)
        assert list(cql.execute(f'SELECT key, b FROM {view}')) == []

# Test that the expiration of a non-indexed column doesn't affect the index.
# Translated (except the checks of the index's view, which are in
# test_index_ttl_non_indexed_column_view below) from
# scylla-dtest's secondary_indexes_test.py::TestSecondaryIndexes::test_ttl_non_index_column.
def test_index_ttl_non_indexed_column(cql, test_keyspace, clock):
    with table_with_index_for_ttl(cql, test_keyspace) as (table, _):
        cql.execute(f'UPDATE {table} USING TTL {clock.ttl} SET c = 3 WHERE key = 0')
        assert list(cql.execute(f'SELECT * FROM {table} WHERE key = 0')) == [(0, 1, 3)]
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 1')) == [(0, 1, 3)]
        clock.jump(clock.ttl + 1)
        assert list(cql.execute(f'SELECT * FROM {table} WHERE key = 0')) == [(0, 1, None)]
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 1')) == [(0, 1, None)]

# Test that the expiration of a non-indexed column doesn't affect the
# materialized view which Scylla uses to implement the index. This is
# scylla_only because it reads that view directly.
# Translated from the view checks of
# scylla-dtest's secondary_indexes_test.py::TestSecondaryIndexes::test_ttl_non_index_column.
def test_index_ttl_non_indexed_column_view(cql, test_keyspace, clock, scylla_only):
    with table_with_index_for_ttl(cql, test_keyspace) as (table, view):
        cql.execute(f'UPDATE {table} USING TTL {clock.ttl} SET c = 3 WHERE key = 0')
        assert list(cql.execute(f'SELECT key, b FROM {view}')) == [(0, 1)]
        clock.jump(clock.ttl + 1)
        assert list(cql.execute(f'SELECT key, b FROM {view}')) == [(0, 1)]

# Like test_index_ttl_indexed_column and test_index_ttl_indexed_column_view,
# for a local index. Local indexes are a Scylla-only feature.
# Translated from scylla-dtest's secondary_indexes_test.py::TestLocalIndexes::test_ttl_local_index_column.
def test_local_index_ttl_indexed_column(cql, test_keyspace, clock, scylla_only):
    with table_with_index_for_ttl(cql, test_keyspace, local=True) as (table, view):
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 1 AND key = 0')) == [(0, 1, 2)]
        cql.execute(f'UPDATE {table} USING TTL {clock.ttl} SET b = 3 WHERE key = 0')
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 3 AND key = 0')) == [(0, 3, 2)]
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 1 AND key = 0')) == []
        assert list(cql.execute(f'SELECT key, b FROM {view}')) == [(0, 3)]
        clock.jump(clock.ttl + 1)
        assert list(cql.execute(f'SELECT * FROM {table} WHERE key = 0')) == [(0, None, 2)]
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 3 AND key = 0')) == []
        assert list(cql.execute(f'SELECT * FROM {table} WHERE b = 1 AND key = 0')) == []
        assert list(cql.execute(f'SELECT key, b FROM {view}')) == []

# Test indexes on tuple columns - tuples of one, two and three elements,
# and a nested tuple: a query on a tuple column requires ALLOW FILTERING
# before it is indexed, and after it is indexed, the index finds the rows
# written before the index was created, rows written after it, and rows
# whose tuple was modified.
# Translated from scylla-dtest's secondary_indexes_test.py::TestSecondaryIndexesOnCollections::test_tuple_indexes.
# The dtest used 50 values, written 5 times before creating the indexes and
# 3 times after, and modified the rows of 5 values; this test uses 10
# values, written twice before and once after, and modifies the rows of 3.
def test_index_tuple(cql, test_keyspace):
    templates = {'single_tuple': '({0})', 'double_tuple': '({0},{0})', 'triple_tuple': '({0},{0},{0})', 'nested_one': '({0},({0},{0}))'}
    schema = 'key uuid PRIMARY KEY, normal_col int, single_tuple tuple<int>, double_tuple tuple<int, int>, triple_tuple tuple<int, int, int>, nested_one tuple<int, tuple<int, int>>'
    with new_test_table(cql, test_keyspace, schema) as table:
        def insert_all():
            for n in range(10):
                cql.execute(f'INSERT INTO {table} (key, normal_col, single_tuple, double_tuple, triple_tuple, nested_one) '
                            f'VALUES (uuid(), {n}, ({n}), ({n},{n}), ({n},{n},{n}), ({n},({n},{n})))')
        def count(column, value):
            return len(list(cql.execute(f'SELECT * FROM {table} WHERE {column} = {templates[column].format(value)}')))
        insert_all()
        insert_all()
        with pytest.raises(InvalidRequest, match='ALLOW FILTERING'):
            cql.execute(f'SELECT * FROM {table} WHERE single_tuple = (1)')
        indexes = [unique_name() for column in templates]
        for index, column in zip(indexes, templates):
            cql.execute(f'CREATE INDEX {index} ON {table}({column})')
        for index in indexes:
            wait_for_index(cql, test_keyspace, index)
        # Check that the indexes find the rows written before they were created
        for n in range(10):
            for column in templates:
                assert count(column, n) == 2
                assert count(column, -1) == 0
        # Check that the indexes find rows written after they were created
        insert_all()
        for n in range(10):
            for column in templates:
                assert count(column, n) == 3
        # Check that the indexes find rows after their tuple is modified
        for n in range(3):
            for column, template in templates.items():
                for row in cql.execute(f'SELECT key FROM {table} WHERE {column} = {template.format(n)}'):
                    cql.execute(f'UPDATE {table} SET {column} = {template.format(-999)} WHERE key = {row.key}')
        for n in range(3):
            for column in templates:
                assert count(column, n) == 0
        for column in templates:
            assert count(column, -999) == 9

# Test that a plain index (not full()) can't be created on a frozen
# collection column.
# Translated (except the local index, which is in
# test_local_index_frozen_collection below) from
# scylla-dtest's secondary_indexes_test.py::TestSecondaryIndexesOnCollections tests
# test_frozen_list_indexes, test_frozen_set_indexes and test_frozen_map_indexes.
@pytest.mark.parametrize('typ', ['frozen<list<uuid>>', 'frozen<set<uuid>>', 'frozen<map<uuid, uuid>>'])
def test_index_frozen_collection(cql, test_keyspace, typ):
    with new_test_table(cql, test_keyspace, f'key uuid PRIMARY KEY, email text, uuids {typ}') as table:
        with pytest.raises(InvalidRequest, match='Cannot create .*index on .*frozen'):
            cql.execute(f'CREATE INDEX ON {table}(uuids)')

# Like test_index_frozen_collection, for a local index. Local indexes are a
# Scylla-only feature.
# Translated from the local index part of
# scylla-dtest's secondary_indexes_test.py::TestSecondaryIndexesOnCollections tests
# test_frozen_list_indexes, test_frozen_set_indexes and test_frozen_map_indexes.
@pytest.mark.parametrize('typ', ['frozen<list<uuid>>', 'frozen<set<uuid>>', 'frozen<map<uuid, uuid>>'])
def test_local_index_frozen_collection(cql, test_keyspace, typ, scylla_only):
    with new_test_table(cql, test_keyspace, f'key uuid PRIMARY KEY, email text, uuids {typ}') as table:
        with pytest.raises(InvalidRequest, match='Cannot create index on (index_values|value) of frozen'):
            cql.execute(f'CREATE INDEX ON {table}((key), uuids)')

# Test an index on one of the columns of a composite partition key, and
# queries which restrict this column (and the other one) with ALLOW FILTERING.
# Translated from scylla-dtest's cql_additional_tests.py::TestCQL::test_partition_key_as_secondary_index.
def test_index_on_partition_key_column_with_filtering(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'a bigint, b bigint, c bigint, PRIMARY KEY ((a, b))') as table:
        cql.execute(f'CREATE INDEX ON {table}(a)')
        for a, b, c in [(0, 2, 1), (1, 2, 3), (2, 2, 4)]:
            cql.execute(f'INSERT INTO {table} (a, b, c) VALUES ({a}, {b}, {c})')
        assert set(cql.execute(f'SELECT * FROM {table} WHERE a > 0 AND b = 2 ALLOW FILTERING')) == {(1, 2, 3), (2, 2, 4)}
        assert set(cql.execute(f'SELECT b, c FROM {table} WHERE a >= 2 ALLOW FILTERING')) == {(2, 4)}

# Test selecting columns other than the indexed column which the query
# restricts.
# Translated from scylla-dtest's cql_additional_tests.py::TestCQL::test_restricted_column_not_in_select_clause.
def test_index_restricted_column_not_selected(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'a bigint, b bigint, c bigint, d int, e int, PRIMARY KEY ((a, b), c)') as table:
        cql.execute(f'CREATE INDEX ON {table}(d)')
        cql.execute(f'INSERT INTO {table} (a, b, c, d, e) VALUES (1, 2, 3, 4, 5)')
        cql.execute(f'INSERT INTO {table} (a, b, c, d, e) VALUES (11, 22, 33, 44, 55)')
        assert list(cql.execute(f'SELECT c, e FROM {table} WHERE d = 44')) == [(33, 55)]
        assert list(cql.execute(f'SELECT a FROM {table} WHERE d > 43 ALLOW FILTERING')) == [(11,)]

# Test a query which restricts an indexed column twice, to two different
# values ("c0 = 'a' AND c0 = 'b'"), so no row matches. Reproduces #7772,
# where such a query crashed Scylla. Cassandra rejects restricting a column
# with an equality more than once, so this test is scylla_only.
# Translated from scylla-dtest's secondary_indexes_test.py::TestSecondaryIndexes::test_index_same_key_twice.
def test_index_restricted_twice(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'key uuid PRIMARY KEY, c0 text, c1 text') as table:
        cql.execute(f'CREATE INDEX ON {table}(c0)')
        for c0, c1 in [('a', 'b'), ('a', 'b'), ('q', 'b'), ('a', 'e')]:
            cql.execute(f"INSERT INTO {table} (key, c0, c1) VALUES (uuid(), '{c0}', '{c1}')")
        assert list(cql.execute(f"SELECT count(*) FROM {table} WHERE c0 = 'a' AND c0 = 'b'")) == [(0,)]
