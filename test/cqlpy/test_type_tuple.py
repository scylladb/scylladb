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
from cassandra.protocol import InvalidRequest
from .util import new_test_table, unique_key_int, config_value_context
from .nodetool import flush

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

# Utility function for the two tests below. Given a table whose clustering key
# is (c tuple<int, int>, d int), and has in partition 0 the given rows (x, d)
# with c = (x, null), check that c = (20, null) finds its rows, and check
# slices of c bounded by (20, 5). A null component is sorted before any other
# value, so (20, null) is before (20, 5).
def check_slices_of_tuple_with_null(cql, table, rows, bypass_cache=''):
    for restriction, expected in [
            ('c = (20, null)', (20,)),
            ('c < (20, 5)', (10, 20)),
            ('c <= (20, 5)', (10, 20)),
            ('c = (20, 5)', ()),
            ('c >= (20, 5)', (30,)),
            ('c > (20, 5)', (30,))]:
        for order in ['ASC', 'DESC']:
            result = [(r.c[0], r.d) for r in cql.execute(
                f'SELECT c, d FROM {table} WHERE p = 0 AND {restriction} ORDER BY c {order} {bypass_cache}')]
            assert result == sorted([r for r in rows if r[0] in expected], reverse=(order == 'DESC'))

# Check slices of a clustering key which is a tuple with a null component.
# This is also a sanity check for the next test, which can't run on Cassandra:
# it shows that the results which that test expects are correct.
@pytest.mark.parametrize('table_order', ['ASC', 'DESC'])
def test_clustering_key_tuple_with_null_slice(cql, test_keyspace, table_order):
    with new_test_table(cql, test_keyspace, 'p int, c tuple<int, int>, d int, PRIMARY KEY (p, c, d)',
            f'WITH CLUSTERING ORDER BY (c {table_order}, d {table_order})') as table:
        rows = [(x, d) for x in (10, 20, 30) for d in range(4)]
        for x, d in rows:
            cql.execute(f'INSERT INTO {table} (p, c, d) VALUES (0, ({x}, null), {d})')
        check_slices_of_tuple_with_null(cql, table, rows)

# Check that after a tuple in a clustering key is changed to a longer one, a
# slice bounded by a longer tuple returns the existing rows. The index of an
# existing sstable was searched using the old, shorter, type, which ignores the
# additional component, so rows with c = (20) were missed by c < (20, 5).
# The bug was in three separate places, so there are three cases:
# * A partition large enough to have an index of its rows in the sstable. This
#   index has two implementations: the promoted index (used by the "me" format)
#   and the trie index (used by newer formats, such as "mt").
# * TimeWindowCompactionStrategy, where a read skips an entire sstable if its
#   range of clustering keys doesn't match. This doesn't use the index, so the
#   partition is small, to check only this.
# The slices are read in both orders from tables of both orders, because a
# reversed read has a reversed schema, but the sstable needs the table's schema.
# The reads bypass the cache to use the sstables.
# test_udt.py has a similar test for adding a field to a user type.
# This test is scylla_only because Cassandra doesn't support changing the type
# of a column (CASSANDRA-12443).
# Reproduces SCYLLADB-7810.
@pytest.mark.parametrize('sstable_format,compaction,length', [
    ('me', 'IncrementalCompactionStrategy', 4000),
    ('mt', 'IncrementalCompactionStrategy', 4000),
    ('mt', 'TimeWindowCompactionStrategy', 1),
])
@pytest.mark.parametrize('table_order', ['ASC', 'DESC'])
def test_alter_clustering_key_longer_tuple_slice(cql, test_keyspace, scylla_only, sstable_format, compaction, length, table_order):
    with new_test_table(cql, test_keyspace, 'p int, c tuple<int>, d int, v text, PRIMARY KEY (p, c, d)',
            f"WITH CLUSTERING ORDER BY (c {table_order}, d {table_order}) AND compaction = {{'class': '{compaction}'}}") as table, \
            config_value_context(cql, 'sstable_format', sstable_format):
        rows = [(x, d) for x in (10, 20, 30) for d in range(4)]
        # Each value of c is in a separate sstable, so if the read of a slice
        # wrongly skips an sstable, its rows are missed.
        for x in (10, 20, 30):
            for d in range(4):
                cql.execute(f"INSERT INTO {table} (p, c, d, v) VALUES (0, ({x}), {d}, '{'x' * length}')")
            flush(cql, table)
        cql.execute(f'ALTER TABLE {table} ALTER c TYPE tuple<int, int>')
        # The existing (x) is now the same as (x, null).
        check_slices_of_tuple_with_null(cql, table, rows, 'BYPASS CACHE')
