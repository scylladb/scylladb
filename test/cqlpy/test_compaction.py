# Copyright 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

import concurrent.futures
import pytest
import requests
from .util import new_materialized_view, new_test_keyspace, new_test_table, unique_name, sleep_till_whole_second
from . import nodetool
from .rest_api import scylla_inject_error, wait_for_injection_parameter, message_injection
from .test_materialized_view import wait_for_view_built

def test_tombstone_gc_with_conflict_in_memtable(scylla_only, cql, test_keyspace):
    """
    Regression test for fixed https://github.com/scylladb/scylladb/issues/20423
    """
    schema = "k int, v int, primary key (k, v)"
    with new_test_table(cql, test_keyspace, schema, extra="with gc_grace_seconds = 0") as table:
        with nodetool.no_autocompaction_context(cql, table):
            # Insert initial data into the base table:
            # Row 1 is expected to be garbage collected after expiration
            # This test case tests the ttl case, while `test_tombstone_gc_with_delete_in_memtable`
            # test also explicit deletion.
            cql.execute(f"insert into {table} (k, v) values (1, 1) using timestamp 1 and ttl 1")
            cql.execute(f"insert into {table} (k, v) values (1, 2) using timestamp 2")
            nodetool.flush(cql, table)
            # Delete row 2, this deletion is expected to be kept
            # when we insert backdated live data into the memtable
            cql.execute(f"delete from {table} using timestamp 3 where k=1 and v=2")
            # Flush all tables explicitly now, since this is skipped in the test on purpose by next major compaction.
            nodetool.flush_all(cql)

            sleep_till_whole_second()
            # Re-insert backdated data into the memtable.  It should inhibit tombstone_gc
            cql.execute(f"insert into {table} (k, v) values (1, 3) using timestamp 2")
            # do not flush before major compaction
            nodetool.compact(cql, table, flush_memtables=False)

            res = cql.execute(f"select * from mutation_fragments({table})")
            sstables = set()
            keys = set()
            rows = set()
            for r in res:
                if "sstable" in r.mutation_source:
                    if r.mutation_fragment_kind == "partition start":
                        sstables.add(r.mutation_source)
                        keys.add(r.k)
                    elif r.mutation_fragment_kind == "clustering row":
                        rows.add(r.v)
                        if r.v == 2:
                            assert "tombstone" in r.metadata

            assert len(sstables) == 1, f"Expected single sstable but saw {len(sstables)}: res={list(res)}"
            assert keys == {1}, f"Expected keys=={1} but got {keys}: res={list(res)}"
            assert rows == {2}, f"Expected rows=={2} but got {rows}: res={list(res)}"

def test_tombstone_gc_with_delete_in_memtable(scylla_only, cql, test_keyspace):
    """
    Reproduce https://github.com/scylladb/scylladb/issues/20423
    """
    schema = "k int, v int, primary key (k, v)"
    with new_test_table(cql, test_keyspace, schema, extra="with gc_grace_seconds = 0") as table:
        with nodetool.no_autocompaction_context(cql, table):
            # Insert initial data into the base table
            # This test case tests the explicit deletion case, while `test_tombstone_gc_with_conflict_in_memtable
            # tests the ttl expiration case
            cql.execute(f"insert into {table} (k, v) values (1, 1) using timestamp 1 and ttl 1")
            cql.execute(f"insert into {table} (k, v) values (1, 2) using timestamp 2")
            cql.execute(f"insert into {table} (k, v) values (1, 3) using timestamp 3")
            nodetool.flush(cql, table)
            cql.execute(f"delete from {table} using timestamp 4 where k=1 and v=2")
            # Flush all tables explicitly now, since this is skipped in the test on purpose by next major compaction.
            nodetool.flush_all(cql)

            sleep_till_whole_second()
            # Insert backdated delete into the memtable.  It should not inhibit tombstone_gc
            cql.execute(f"delete from {table} using timestamp 2 where k=1 and v=3")
            # The following insert should not inhibit tombstone_gc since its timestamp is greater than the tombstones
            cql.execute(f"insert into {table} (k, v) values (1, 4) using timestamp 5")
            # do not flush before major compaction
            nodetool.compact(cql, table, flush_memtables=False)

            res = cql.execute(f"select * from mutation_fragments({table})")
            sstables = set()
            keys = set()
            rows = set()
            for r in res:
                if "sstable" in r.mutation_source:
                    print(r)
                    if r.mutation_fragment_kind == "partition start":
                        sstables.add(r.mutation_source)
                        keys.add(r.k)
                    elif r.mutation_fragment_kind == "clustering row":
                        rows.add(r.v)
                        assert not "tombstone" in r.metadata

            assert len(sstables) == 1, f"Expected single sstable but saw {len(sstables)}: res={list(res)}"
            assert keys == {1}, f"Expected keys=={1} but got {keys}: res={list(res)}"
            assert rows == {3}, f"Expected rows=={3} but got {rows}: res={list(res)}"

def test_tombstone_gc_with_materialized_view_update_in_memtable(scylla_only, cql, test_keyspace):
    """
    Reproduce https://github.com/scylladb/scylladb/issues/20424
    """
    schema = "k int primary key, v int, w int"
    with new_test_table(cql, test_keyspace, schema) as table:
        # Create a materialized view with same partition key as the base, and using a regular column in the base as a clustering key in the view
        with new_materialized_view(cql, table, '*', 'k, v', 'k is not null and v is not null', extra="with gc_grace_seconds = 0") as mv:
            wait_for_view_built(cql, mv)
            with nodetool.no_autocompaction_context(cql, mv):
                # Insert initial data into the base table
                cql.execute(f"insert into {table} (k, v, w) values (1, 1, 1)")
                # Flush the memtable so the following update won't get compacted in the memtable
                nodetool.flush_keyspace(cql, test_keyspace)
                # Update the regular column in the base table, causing a view update
                # with a shadowable row tombstone for the old value and recent row_marker for the new value
                cql.execute(f"insert into {table} (k, v) values (1, 2)")
                # Flush all tables explicitly now, since this is skipped in the test on purpose by next major compaction.
                nodetool.flush_all(cql)

                sleep_till_whole_second()
                # Insert new view update into the memtable by updating the regular column in the base table.
                # It will generate a view update with a shadowable row tombstone for the previous value
                # and the value of a new row with the old value of `w` (with timestamp 1) - that inhibits the purging
                # of the shadowable tombstone in the sstable without the fix for #20424
                cql.execute(f"insert into {table} (k, v) values (1, 3)")
                # do not flush before major compaction
                nodetool.compact(cql, mv, flush_memtables=False)

                res = cql.execute(f"select * from mutation_fragments({mv})")
                sstables = set()
                keys = set()
                rows = set()
                for r in res:
                    if "sstable" in r.mutation_source:
                        if r.mutation_fragment_kind == "partition start":
                            sstables.add(r.mutation_source)
                            keys.add(r.k)
                        elif r.mutation_fragment_kind == "clustering row":
                            rows.add(r.v)
                            assert "shadowable_tombstone" not in r.metadata

                assert len(sstables) == 1, f"Expected single sstable but saw {len(sstables)}: res={list(res)}"
                assert keys == {1}, f"Expected keys=={1} but got {keys}: res={list(res)}"
                assert rows == {2}, f"Expected rows=={2} but got {keys}: res={list(res)}"

def get_compaction_stats(cql, table):
    ks, cf = table.split('.')
    res = requests.get(f'{nodetool.rest_api_url(cql)}/compaction_manager/metrics/pending_tasks_by_table')
    res.raise_for_status()
    stats = res.json()
    tasks = 0
    for s in stats:
        if s['ks'] == ks and s['cf'] == cf:
            tasks += int(s['task'])
    return tasks, stats

# When using tablets, the test test_compactionstats_after_major_compaction
# assumes there is just one tablet - otherwise if there are many, each may
# have so little data that no compation will be required. So the following
# fixture is a keyspace that ensures it either uses vnodes or when using
# tablets - it uses just one.
@pytest.fixture(scope="module")
def test_keyspace_1(cql, this_dc, has_tablets, test_keyspace):
    if has_tablets:
        name = unique_name()
        cql.execute("CREATE KEYSPACE " + name + " WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', '" + this_dc + "' : 1 } AND TABLETS = {'enabled': true, 'initial': 1 }")
        yield name
    else:
        # The regular test_keyspace is fine, no need to create another one
        yield test_keyspace
    cql.execute("DROP KEYSPACE " + name)

@pytest.mark.parametrize("compaction_strategy", ["LeveledCompactionStrategy", "SizeTieredCompactionStrategy", "TimeWindowCompactionStrategy"])
def test_compactionstats_after_major_compaction(scylla_only, cql, test_keyspace_1, compaction_strategy):
    """
    Test that compactionstats show no pending compaction after major compaction
    """
    num_sstables = 16
    extra_strategy_options = ""
    if compaction_strategy == "LeveledCompactionStrategy":
        extra_strategy_options = ", 'sstable_size_in_mb':1"
        num_sstables *= 4   # Need enough data to trigger level 0 compaction
    value = 'x' * 128*1024
    with new_test_table(cql, test_keyspace_1,
                        schema="p int PRIMARY KEY, v text",
                        extra=f"WITH compression={{}} AND compaction={{'class':'{compaction_strategy}'{extra_strategy_options}}}") as table:
        with nodetool.no_autocompaction_context(cql, table):
            for i in range(num_sstables):
                cql.execute(f"INSERT INTO {table} (p, v) VALUES ({i}, '{value}')")
                nodetool.flush(cql, table)
            tasks, stats = get_compaction_stats(cql, table)
            assert tasks > 0, f"Found no pending compaction tasks as expected: stats={stats}"
            nodetool.compact(cql, table)
            tasks, stats = get_compaction_stats(cql, table)
            assert tasks == 0, f"Found {tasks} pending compaction tasks unexpectedly: stats={stats}"

# A simple test to exercise nodetool.compact() and nodetool.compact_keyspace()
# for both Scylla and Cassandra. It is less of a test for Scylla, more of a
# test for these utility functions which have different code paths for Scylla
# and Cassandra. We just check the operation doesn't fail - not what it does.
# Unlike Cassandra's nodetool, our nodetool.compact() utility function can
# flush memtables before compacting (and does this by default), so we want
# to check this option enabled and disabled.
def test_nodetool_py_compact(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY, v int") as table:
        for i in range(2):
            cql.execute(f"INSERT INTO {table} (p, v) VALUES ({i}, {i})")
            nodetool.flush(cql, table)
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (3, 3)")
        nodetool.compact(cql, table, flush_memtables=False)
        nodetool.compact(cql, table, flush_memtables=True)
        nodetool.compact_keyspace(cql, test_keyspace, flush_memtables=False)
        nodetool.compact_keyspace(cql, test_keyspace, flush_memtables=True)

# The tests above check that compaction doesn't purge a tombstone that deletes
# data in a memtable. But a flush can move such data out of the memtable into a
# new sstable while a compaction runs, after the compaction took its snapshot of
# the table's sstables, so the compaction finds the data in neither place,
# purges the tombstone, and the deleted data comes back to life. This test
# reproduces this race (SCYLLADB-4747), with an error injection that pauses the
# compaction while the flush happens. The table uses "immediate" mode tombstone
# GC, which purges a tombstone a second after the deletion. When this test was
# written, this was also what the default "repair" mode did in an RF=1 keyspace,
# but we set it explicitly so the test doesn't depend on that. The keyspace has
# a single tablet, so the table has a single compaction, which the injection
# pauses.
@pytest.mark.xfail(reason='SCYLLADB-4747', strict=True)
def test_tombstone_gc_with_memtable_flushed_during_compaction(scylla_only, cql):
    injection = 'compaction_wait_before_reading'
    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}"
    # The row cache may still have the purged tombstone, and hide the bug, so
    # disable it, and read from the memtables and sstables.
    table_opts = "WITH caching = {'enabled': 'false'} AND tombstone_gc = {'mode': 'immediate'}"
    with new_test_keyspace(cql, ks_opts) as ks, \
            new_test_table(cql, ks, 'p int, c int, v int, primary key (p, c)', extra=table_opts) as table:
        # Write a row at timestamp 1, and delete it at timestamp 2, into two
        # sstables.
        cql.execute(f'INSERT INTO {table} (p, c, v) VALUES (1, 1, 1) USING TIMESTAMP 1')
        nodetool.flush(cql, table)
        cql.execute(f'DELETE FROM {table} USING TIMESTAMP 2 WHERE p = 1 AND c = 1')
        nodetool.flush(cql, table)
        # In a later second than the deletion (so the tombstone can be purged),
        # write the row again at timestamp 1, into the memtable.
        sleep_till_whole_second()
        cql.execute(f'INSERT INTO {table} (p, c, v) VALUES (1, 1, 1) USING TIMESTAMP 1')
        # Check that the deletion still deletes the row
        assert list(cql.execute(f'SELECT * FROM {table}')) == []
        # Compact the table without flushing its memtable first. While the
        # compaction is paused before it reads its sstables, flush_all() moves
        # the row from the memtable to a new sstable, and drops the commitlog
        # segments that kept the tombstone from being purged.
        with scylla_inject_error(cql, injection, parameters={'table_name': table}):
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
                compaction = executor.submit(nodetool.compact, cql, table, flush_memtables=False)
                # Always resume the compaction, or it waits for the injection's timeout.
                try:
                    wait_for_injection_parameter(cql, injection, 'suspended')
                    nodetool.flush_all(cql)
                finally:
                    message_injection(cql, injection)
                compaction.result()
        # Check that the deletion still deletes the row
        assert list(cql.execute(f'SELECT * FROM {table}')) == []

