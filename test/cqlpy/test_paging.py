# Copyright 2020-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

from .util import config_value_context, new_test_table
from cassandra.query import SimpleStatement
import pytest
from . import nodetool

# Test that the _stop flag set in the compactor at the end of a page is not
# sticky and doesn't remain set on the following page. If it does it can cause
# the next page (and consequently the entire query) to be terminated prematurely.
# This can happen if the code path on the very first consumed fragment doesn't
# reset this flag. Currently this is the case for rows completely covered by a
# higher level tombstone.
def test_sticky_stop_flag(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'pk int, ck int, v int, PRIMARY KEY (pk, ck)') as table:
        insert_row_id = cql.prepare(f"INSERT INTO {table} (pk, ck, v) VALUES (?, ?, ?)")

        pk = 0

        # Flush the row to disk, to prevent it being compacted away in the
        # memtable upon writing the partition tombstone.
        cql.execute(insert_row_id, (pk, 100, 0))
        nodetool.flush(cql, table)
        cql.execute(f"DELETE FROM {table} WHERE pk = {pk}")

        for ck in range(0, 200):
            if ck == 100:
                continue
            cql.execute(insert_row_id, (pk, ck, 0))

        statement = SimpleStatement(f"SELECT * FROM {table} WHERE pk = {pk}", fetch_size=100)

        res = list(cql.execute(statement))

        assert len(res) == 199

# In this test we verify that setting page_size=0 truly disables paging in
# a request:
# Scylla's paging not only ends pages after a query-defined "page_size" rows,
# it also ends a page when reaching (roughly) a predefined size cutoff - 1MB.
# In this test we verify that setting page_size = 0 truly disables paging,
# i.e., it also disables that size cutoff, and the single page of response
# can grow beyond 1MB.
#
# This is a Scylla-only test because Cassandra cuts pages only by row counts,
# so if rows are long we can end up with extremely large pages in the
# response, even when paging is enabled.
def test_page_size_0(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, 'p int, c int, s text, PRIMARY KEY (p, c)') as table:
        # We want the data below to span more than the 1MB page size
        # cutoff, so choose long_len * nrows > 1MB.
        long_len = 100000
        nrows = 15
        stmt = cql.prepare(f'INSERT INTO {table} (p, c, s) VALUES (?, ?, ?)')
        p = 0
        long = 'x'*long_len
        for c in range(nrows):
            cql.execute(stmt, [p, c, long])
        # Reading with fetch_size = 3 should return a page with just three rows.
        r = cql.execute(SimpleStatement(f'SELECT * FROM {table} WHERE p={p}', fetch_size=3))
        assert len(r.current_rows) == 3
        # Reading with fetch_size = 100000 will not return all rows - it will
        # stop after the 1MB cutoff, while returning all the rows would have
        # taken more than 1MB. So there will be fewer results than nrows.
        r = cql.execute(SimpleStatement(f'SELECT * FROM {table} WHERE p={p}', fetch_size=100000))
        assert len(r.current_rows) < nrows
        # If we set fetch_size = 0, paging is completely disabled so the query
        # doesn't stop after reaching 1MB and we get all nrows results:
        r = cql.execute(SimpleStatement(f'SELECT * FROM {table} WHERE p={p}', fetch_size=0))
        assert len(r.current_rows) == nrows
        # Since commit 08c81427b9e we use page_size = -1 for internal unpaged
        # queries. Let's verify that page_size = -1 also means unpaged.
        # However, we don't recommend that users actually use page_size = -1,
        # it's better to stick to the traditional page_size = 0.
        r = cql.execute(SimpleStatement(f'SELECT * FROM {table} WHERE p={p}', fetch_size=-1))
        assert len(r.current_rows) == nrows

# The static row of a partition whose live rows were all on the previous page must not
# count as a result: the page was one row short, which ended the scan. Reproduces SCYLLADB-7787.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
@pytest.mark.parametrize("live_rows", [0, 1, 3])
def test_paged_scan_with_static_column_and_deleted_rows(cql, test_keyspace, live_rows):
    with new_test_table(cql, test_keyspace, "p int, c int, s int static, PRIMARY KEY (p, c)") as table:
        for p in range(10):
            cql.execute(f"INSERT INTO {table} (p, s) VALUES ({p}, {p})")
            for c in range(live_rows):
                cql.execute(f"INSERT INTO {table} (p, c) VALUES ({p}, {c})")
            cql.execute(f"DELETE FROM {table} WHERE p = {p} AND c = {live_rows}")
        expected = [(p, c, p) for p in range(10) for c in (range(live_rows) if live_rows else [None])]
        for page_size in range(1, 8):
            rows = cql.execute(SimpleStatement(f"SELECT p, c, s FROM {table}", fetch_size=page_size))
            assert sorted(rows) == expected, f"page size {page_size}"

# A page which reaches the tombstone limit at a deleted static row must not end there: the
# next page started after the partition, and skipped its rows. Reproduces SCYLLADB-7788.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
@pytest.mark.parametrize("tombstone_limit", [1, 2, 5])
def test_paged_scan_with_deleted_static_rows(cql, test_keyspace, tombstone_limit, scylla_only):
    # By default, the read ignores the tombstones which are older than a second.
    with new_test_table(cql, test_keyspace, "p int, c int, s int static, PRIMARY KEY (p, c)", extra=" WITH tombstone_gc = {'mode': 'disabled'}") as table:
        for p in range(60):
            cql.execute(f"INSERT INTO {table} (p, c) VALUES ({p}, 1)")
            if p % 2:  # the page can end at this dead row, before the live one
                cql.execute(f"DELETE FROM {table} WHERE p = {p} AND c = 0")
            cql.execute(f"DELETE s FROM {table} WHERE p = {p}")
        with config_value_context(cql, "query_tombstone_page_limit", str(tombstone_limit)):
            assert sorted(cql.execute(f"SELECT p, c FROM {table}")) == [(p, 1) for p in range(60)]

# A client can ask for a larger page than the previous one. With filtering or a per partition
# limit, it got a page of the old size, which ended the query. Reproduces SCYLLADB-7789.
@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
@pytest.mark.parametrize("partition", ["", "p = 1"], ids=["scan", "single_partition"])
@pytest.mark.parametrize("filtering", [False, True])
@pytest.mark.parametrize("per_partition_limit", [None, 25])
def test_increase_page_size_between_pages(cql, test_keyspace, partition, filtering, per_partition_limit):
    with new_test_table(cql, test_keyspace, "p int, c int, v int, PRIMARY KEY (p, c)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, c, v) VALUES (?, ?, 1)")
        for p in range(3):
            for c in range(30):
                cql.execute(insert, (p, c))
        where = " AND ".join(filter(None, [partition, "v = 1" if filtering else ""]))
        query = f"SELECT p, c FROM {table}" + (f" WHERE {where}" if where else "") \
            + (f" PER PARTITION LIMIT {per_partition_limit}" if per_partition_limit else "") + (" ALLOW FILTERING" if filtering else "")
        result = cql.execute(SimpleStatement(query, fetch_size=2))
        rows = list(result.current_rows)
        while result.has_more_pages:
            result = cql.execute(SimpleStatement(query, fetch_size=20), paging_state=result.paging_state)
            rows += result.current_rows
        assert sorted(rows) == [(p, c) for p in ([1] if partition else range(3)) for c in range(per_partition_limit or 30)]
