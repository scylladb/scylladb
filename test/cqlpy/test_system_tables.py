# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Various tests for the content of system tables. Many of these tables have
# content that was defined by Cassandra, and applications and driver assume,
# or may assume, that Scylla provides similar content.
#
# Some system tables are tested in other test files. For example,
# test_secondary_index.py has tests for the system tables that are
# specific to secondary indexes.
#############################################################################

from .util import new_test_table
import pytest
import struct
from . import nodetool
from cassandra.metadata import Murmur3Token
from cassandra.protocol import Unauthorized
from cassandra.query import SimpleStatement
from test.pylib.skip_types import skip_env

#############################################################################
# system.size_estimates.partitions_count
# Provides an estimate for the number of partitions in a table. A node
# publishes separate estimates per *primary range* it owns (i.e., a vnode that
# it is its primary replica). This allows to easily and efficiently sum up
# the counts received from all nodes in a DC to get an estimated total number
# of partitions across the entire DC.
#############################################################################

# The test_partitions_estimate_simple_* tests below look at just the
# simplest case: we write N different partitions to a table, and look at how
# close the partition count estimate is to the truth.

# Utility function creating a temporary table, writing N partitions into
# it and then returning the total size_estimates.partitions_count for this
# table:
def write_table_and_estimate_partitions(cql, test_keyspace, N):
    with new_test_table(cql, test_keyspace, 'k int PRIMARY KEY') as table:
        write = cql.prepare(f"INSERT INTO {table} (k) VALUES (?)")
        for i in range(N):
            cql.execute(write, [i])
        # Both Cassandra and Scylla do not include memtable data in their
        # estimates, so a nodetool.flush() is required to get a count.
        nodetool.flush(cql, table)
        # In Cassandra, the estimates may not be available until a
        # nodetool.refreshsizeestimates(). In Scylla it is not needed.
        nodetool.refreshsizeestimates(cql)
        # The size_estimates table has, for a keyspace/table partition, a
        # separate row for separate token ranges. We need to sum those up.
        table_name = table[len(test_keyspace)+1:]
        counts = [x.partitions_count for x in cql.execute(
            f"SELECT partitions_count FROM system.size_estimates WHERE keyspace_name = '{test_keyspace}' AND table_name = '{table_name}'")]
        count = sum(counts)
        print(counts)
        print(count)
        return count

# We expect that when write_table_and_estimate_partitions writes N partitions
# and returns Scylla's or Cassandra's estimate on the number of partitions,
# this estimate would be *around* N. However, we don't know how close it should
# be to N. Experimentally, in Cassandra the accuracy is better for larger
# tables, i.e. the error is larger for smaller tables. The following is a small
# and quick test, with N=1000. Experimentally, for N=897 through N=1024,
# Cassandra returns same estimate 1024 - so the inaccuracy of the estimate is
# up to 14%. So just to be generous let's allow a 25% inaccuracy for this
# small test. In issue #9083 we noted that Scylla had much larger errors -
# reporting as much as 10880 (!) partitions when we have just 1000.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_partitions_estimate_simple_small(cql, test_keyspace):
    N = 1000
    count = write_table_and_estimate_partitions(cql, test_keyspace, N)
    assert count > N/1.25 and count < N*1.25

# For a larger test, the estimation accuracy should be better:
# Experimentally, for 10,000 rows, Cassandra's estimation error goes
# down to just 1.3%. Let's be generous and allow a 5% inaccuracy:
# This is a relatively long test (takes around 2 seconds), and isn't
# needed to reproduce #9083 (the previous shorter test does it too),
# so we skip this test.
@pytest.mark.tier2
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_partitions_estimate_simple_large(cql, test_keyspace):
    N = 10000
    count = write_table_and_estimate_partitions(cql, test_keyspace, N)
    assert count > N/1.05 and count < N*1.05

# If we write the *same* 1000 partitions to two sstables (by flushing twice,
# and assuming that 1000 tiny partitions easily fit a memtable), and check
# if the partition estimate, it should *not* return double the accurate count
# just because it naively sums up the estimates for the different sstables.
# Rather it should use the cardinality estimator to estimate the overlap.
# Cassandra fails this test.
@pytest.mark.parametrize("test_keyspace", ["tablets", pytest.param("vnodes", marks=pytest.mark.xfail(
    reason="#9070: a vnode range holds a small share of each sstable, so overlap is not discounted"))], indirect=True)
def test_partitions_estimate_full_overlap(cassandra_bug, cql, test_keyspace):
    N = 500
    with new_test_table(cql, test_keyspace, 'k int PRIMARY KEY') as table:
        # Disable autocompaction to prevent the two sstables from being
        # compacted together before we read the size estimates.
        with nodetool.no_autocompaction_context(cql, table):
            write = cql.prepare(f"INSERT INTO {table} (k) VALUES (?)")
            for i in range(N):
                cql.execute(write, [i])
            nodetool.flush(cql, table)
            # And a second copy of the *same* data will end up in a second sstable:
            for i in range(N):
                cql.execute(write, [i])
            nodetool.flush(cql, table)
            nodetool.refreshsizeestimates(cql)
            table_name = table[len(test_keyspace)+1:]
            counts = [x.partitions_count for x in cql.execute(
                f"SELECT partitions_count FROM system.size_estimates WHERE keyspace_name = '{test_keyspace}' AND table_name = '{table_name}'")]
            count = sum(counts)
            print(counts)
            print(count)
            assert count > N/1.5 and count < N*1.5

# Partial overlap: 500 keys in the first sstable, 250 of them plus 250 new keys
# in the second. There are 750 distinct partitions; the plain sum is 1000.
@pytest.mark.parametrize("test_keyspace", ["tablets", pytest.param("vnodes", marks=pytest.mark.xfail(
    reason="#9070: a vnode range holds a small share of each sstable, so overlap is not discounted"))], indirect=True)
def test_partitions_estimate_partial_overlap(cassandra_bug, cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'k int PRIMARY KEY') as table:
        with nodetool.no_autocompaction_context(cql, table):
            write = cql.prepare(f"INSERT INTO {table} (k) VALUES (?)")
            for i in range(500):
                cql.execute(write, [i])
            nodetool.flush(cql, table)
            for i in range(250, 750):
                cql.execute(write, [i])
            nodetool.flush(cql, table)
            nodetool.refreshsizeestimates(cql)
            table_name = table[len(test_keyspace)+1:]
            count = sum(x.partitions_count for x in cql.execute(
                f"SELECT partitions_count FROM system.size_estimates WHERE keyspace_name = '{test_keyspace}' AND table_name = '{table_name}'"))
            assert count > 750/1.2 and count < 750*1.2

# Disjoint sstables: there is no overlap to discount (the sketch ratio is
# within noise of 1), so the estimate must stay near the plain sum.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_partitions_estimate_no_overlap(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'k int PRIMARY KEY') as table:
        with nodetool.no_autocompaction_context(cql, table):
            write = cql.prepare(f"INSERT INTO {table} (k) VALUES (?)")
            for start in (0, 500):
                for i in range(start, start + 500):
                    cql.execute(write, [i])
                nodetool.flush(cql, table)
            nodetool.refreshsizeestimates(cql)
            table_name = table[len(test_keyspace)+1:]
            count = sum(x.partitions_count for x in cql.execute(
                f"SELECT partitions_count FROM system.size_estimates WHERE keyspace_name = '{test_keyspace}' AND table_name = '{table_name}'"))
            assert count > 1000/1.25 and count < 1000*1.25

# Sstables that only partially overlap a vnode range: sstable A holds 1000 keys in range R and 3000
# in the next range S, sstable B a single key in R and the same 3000 keys of S. A and B overlap
# heavily in S but hardly in R, so discounting R by their whole-sstable overlap would undercount it.
@pytest.mark.parametrize("test_keyspace", ["vnodes"], indirect=True)
def test_partitions_estimate_partial_overlap_across_ranges(scylla_only, cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'k int PRIMARY KEY') as table:
        table_name = table[len(test_keyspace)+1:]
        rows = sorted(cql.execute(f"SELECT range_start, range_end FROM system.size_estimates WHERE keyspace_name = '{test_keyspace}' AND table_name = '{table_name}'"),
                      key=lambda r: int(r.range_start))
        ranges = [(int(r.range_start), int(r.range_end)) for r in rows if int(r.range_start) < int(r.range_end)]
        pairs = [(r, s) for r in ranges for s in ranges if s[0] == r[1]]
        if not pairs:
            skip_env("needs two contiguous non-wrapping vnode ranges")
        # Wide ranges keep the key-hashing loop short.
        (rs, re), (ss, se) = max(pairs, key=lambda p: min(p[0][1] - p[0][0], p[1][1] - p[1][0]))
        in_r, in_s = [], []
        k = 0
        while len(in_r) < 1001 or len(in_s) < 3000:
            t = Murmur3Token.hash_fn(struct.pack('>i', k))
            if rs < t <= re and len(in_r) < 1001:
                in_r.append(k)
            elif ss < t <= se and len(in_s) < 3000:
                in_s.append(k)
            k += 1
        write = cql.prepare(f"INSERT INTO {table} (k) VALUES (?)")
        with nodetool.no_autocompaction_context(cql, table):
            for key in in_r[:1000] + in_s:
                cql.execute(write, [key])
            nodetool.flush(cql, table)
            for key in [in_r[1000]] + in_s:
                cql.execute(write, [key])
            nodetool.flush(cql, table)
            for r in cql.execute(f"SELECT k, token(k) FROM {table} LIMIT 20"):
                assert Murmur3Token.hash_fn(struct.pack('>i', r.k)) == r[1]
            nodetool.refreshsizeestimates(cql)
            row = cql.execute(f"SELECT partitions_count FROM system.size_estimates WHERE keyspace_name = '{test_keyspace}' "
                              f"AND table_name = '{table_name}' AND range_start = '{rs}' AND range_end = '{re}'").one()
            assert row is not None
            assert row.partitions_count > 1000 * 0.85

# A tablet table reports one row per tablet, and clustering restrictions on
# table_name and range_start select the same rows as filtering the full list.
@pytest.mark.parametrize("test_keyspace", ["tablets"], indirect=True)
def test_size_estimates_tablets_clustering_restrictions(cql, test_keyspace):
    def ranges(where='', limit=''):
        return [(r.table_name, r.range_start, r.range_end) for r in cql.execute(
            f"SELECT table_name, range_start, range_end FROM system.size_estimates WHERE keyspace_name = '{test_keyspace}' {where} {limit}")]
    tablets = " WITH tablets = {'min_tablet_count': 100}"
    with new_test_table(cql, test_keyspace, 'k int PRIMARY KEY', tablets) as t1, \
         new_test_table(cql, test_keyspace, 'k int PRIMARY KEY', tablets) as t2:
        n1, n2 = sorted([t1.split('.')[1], t2.split('.')[1]])
        rows = ranges()
        assert rows == sorted(rows)
        r1 = [r for r in rows if r[0] == n1]
        assert len(r1) >= 100 and len(rows) == 2 * len(r1)
        assert ranges(f"AND table_name = '{n1}'") == r1
        assert ranges(f"AND table_name > '{n1}'") == rows[len(r1):]
        assert ranges(limit='LIMIT 7') == rows[:7]
        x, y = r1[10][1], r1[20][1]
        assert ranges(f"AND table_name = '{n1}' AND range_start > '{x}'") == r1[11:]
        assert ranges(f"AND table_name = '{n1}' AND range_start >= '{x}' AND range_start < '{y}'") == r1[10:20]
        assert ranges(f"AND table_name = '{n2}' AND range_start <= '{x}'") == [r for r in rows if r[0] == n2 and r[1] <= x]

# Reversed reads return the same rows as a forward read, in reverse order.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_size_estimates_reversed(scylla_only, request, cql, test_keyspace):
    def ranges(where='', order='', limit=''):
        return [(r.table_name, r.range_start, r.range_end) for r in cql.execute(
            f"SELECT table_name, range_start, range_end FROM system.size_estimates WHERE keyspace_name = '{test_keyspace}' {where} {order} {limit}")]
    tablets = " WITH tablets = {'min_tablet_count': 16}" if request.node.callspec.params['test_keyspace'] == 'tablets' else ''
    desc = 'ORDER BY table_name DESC'
    with new_test_table(cql, test_keyspace, 'k int PRIMARY KEY', tablets) as t1, \
         new_test_table(cql, test_keyspace, 'k int PRIMARY KEY', tablets) as t2:
        n1, n2 = sorted([t1.split('.')[1], t2.split('.')[1]])
        rows = ranges()
        r1 = [r for r in rows if r[0] == n1]
        assert len(r1) > 12 and len(rows) >= 2 * len(r1)
        assert ranges(order=desc) == rows[::-1]
        assert ranges(f"AND table_name = '{n1}'", desc) == r1[::-1]
        assert ranges(order=desc, limit='LIMIT 5') == rows[-5:][::-1]
        assert ranges(order=desc, limit='PER PARTITION LIMIT 3') == rows[-3:][::-1]
        assert ranges(f"AND table_name = '{n1}'", desc, 'PER PARTITION LIMIT 3') == r1[-3:][::-1]
        stmt = SimpleStatement(f"SELECT table_name, range_start, range_end FROM system.size_estimates WHERE keyspace_name = '{test_keyspace}' {desc}", fetch_size=7)
        assert [(r.table_name, r.range_start, r.range_end) for r in cql.execute(stmt)] == rows[::-1]
        x = r1[5][1]
        assert ranges(f"AND table_name = '{n1}' AND range_start > '{x}'", desc) == [r for r in r1 if r[1] > x][::-1]

# Test that deleted partitions should not be counted by the estimated
# partitions count. Unfortunately, the current state of both Cassandra
# and Scylla is that they *are* counted.
# This is the simplest test involving deletions: we *only* delete partitions
# (there are no insertions at all), so the database has no live partitions
# at all, just tombstones - yet the count returns the number of these
# tombstones.
@pytest.mark.xfail(reason="partition count estimator doesn't handle deletions")
def test_partitions_estimate_only_deletions(cassandra_bug, cql, test_keyspace):
    N = 1000
    with new_test_table(cql, test_keyspace, 'k int PRIMARY KEY') as table:
        delete = cql.prepare(f"DELETE FROM {table} WHERE k=?")
        for i in range(N):
            cql.execute(delete, [i])
        nodetool.flush(cql, table)
        nodetool.refreshsizeestimates(cql)
        table_name = table[len(test_keyspace)+1:]
        counts = [x.partitions_count for x in cql.execute(
            f"SELECT partitions_count FROM system.size_estimates WHERE keyspace_name = '{test_keyspace}' AND table_name = '{table_name}'")]
        count = sum(counts)
        print(counts)
        print(count)
        # Count should be close to 0, not to N
        assert count < N/1.25

# See issue #21223
# Test possibility to set 'memtable_flush_period_in_ms' option for system tables
# and this option only: it is impossible to modify it with any other options together
# This test is Scylla-only because this is a Scylla feature - Cassandra
# doesn't allow altering any option of system tables.
def test_alter_system_table_properties(cql, test_keyspace, scylla_only):
    with pytest.raises(Unauthorized):
        cql.execute("ALTER TABLE system.compaction_history WITH comment = ''")

    with pytest.raises(Unauthorized):
        cql.execute("ALTER TABLE system.compaction_history WITH memtable_flush_period_in_ms = 80000 AND comment = ''")

    cql.execute("ALTER TABLE system.compaction_history WITH memtable_flush_period_in_ms = 80000")
