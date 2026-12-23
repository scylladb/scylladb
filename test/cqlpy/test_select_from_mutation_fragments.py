# -*- coding: utf-8 -*-
# Copyright 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests concerning the SELECT * FROM MUTATION_FRAGMENTS($table) statement, which allows dumping
# the underlying mutation fragment data stream, for a table.


import cassandra.protocol
import cassandra.query
import collections
import json
import os
from . import nodetool
from . import util
from test.pylib.sstable_files import glob_live_sstable_files
import pytest
import re
import requests
import subprocess
import time


@pytest.fixture(scope="module")
def test_table(cql, test_keyspace):
    """ Prepares a table for the mutation dump tests to work with."""
    # Use a very low bloom_filter_fp_chance.
    #
    # These tests check which mutation sources (memtable, row-cache, sstable) a
    # partition is found in, and some of them expect a freshly written partition
    # to be in the row-cache after a flush. With NullCompactionStrategy each flush
    # leaves a separate, never-merged sstable, so bloom filters accumulate
    # quickly, and at the default bloom_filter_fp_chance (0.01) a false positive
    # against them makes a flush skip the cache - see read_into_cache() below,
    # which is what those tests rely on. A low false-positive chance is not enough
    # on its own, but it keeps the rest of the module away from the problem.
    with util.new_test_table(cql, test_keyspace, 'pk1 int, pk2 int, ck1 int, ck2 int, v text, s text static, PRIMARY KEY ((pk1, pk2), ck1, ck2)',
                             "WITH compaction = {'class':'NullCompactionStrategy'} AND tombstone_gc = {'mode': 'disabled'} AND bloom_filter_fp_chance = 0.00008") as table:
        yield table


def read_into_cache(cql, table, pk_restriction):
    """ Read a partition, so that the row-cache has an entry for it.

    Tests which expect a flush to put a partition into the row-cache need this.
    row_cache::update() merges a flushed partition into the cache only if the
    cache already has an entry for it, if the cache is still continuous over its
    range, or if the sstables' bloom filters say the partition cannot be in an
    sstable. A table's cache starts out continuous, but tests in this module drop
    the caches, and from then on a bloom filter false positive is enough to make
    the flush skip the cache, leaving the "row-cache" mutation source absent.
    Reading the partition first takes that decision away from the bloom filters.
    """
    cql.execute(f"SELECT * FROM {table} WHERE {pk_restriction}")


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_smoke(cql, test_table, scylla_only):
    """ Simple smoke tests, this should fail first if something is very wrong. """
    partitions = {}
    for i in range(0, 1):
        pk1 = util.unique_key_int()
        pk2 = 0
        cql.execute(f"DELETE FROM {test_table} WHERE pk1 = {pk1} AND pk2 = {pk2}")
        cql.execute(f"UPDATE {test_table} SET s = 'static val' WHERE pk1 = {pk1} AND pk2 = {pk2}")
        cql.execute(f"DELETE FROM {test_table} WHERE pk1 = {pk1} AND pk2 = {pk2} AND ck1 = 0 AND ck2 > 0 AND ck2 < 3")
        cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, 1, 'regular val')")
        cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, 2, 'regular val')")
        partitions[(pk1, pk2)] = [
                (pk1, pk2, 'sstable:', 0, None, None, None, 'partition start'),
                (pk1, pk2, 'sstable:', 1, None, None, None, 'static row'),
                (pk1, pk2, 'sstable:', 2, 0   , 0   , 1   , 'range tombstone change'),
                (pk1, pk2, 'sstable:', 2, 0   , 1   , 0   , 'clustering row'),
                (pk1, pk2, 'sstable:', 2, 0   , 2   , 0   , 'clustering row'),
                (pk1, pk2, 'sstable:', 2, 0   , 3   , -1  , 'range tombstone change'),
                (pk1, pk2, 'sstable:', 3, None, None, None, 'partition end'),
        ]

    nodetool.compact(cql, f"{test_table}", flush_memtables=True)

    col_names = ('pk1', 'pk2', 'mutation_source', 'partition_region', 'ck1', 'ck2', 'position_weight', 'mutation_fragment_kind')

    def check_partition_rows(rows, expected_rows):
        assert len(rows) == len(expected_rows)

        for expected_col_values, row in zip(expected_rows, rows):
            for col_name, col_value in zip(col_names, expected_col_values):
                assert hasattr(row, col_name)
                if col_name == 'mutation_source':
                    assert getattr(row, col_name).startswith(col_value)
                else:
                    assert getattr(row, col_name) == col_value

    # Point queries
    for (pk1, pk2), expected_rows in partitions.items():
        rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({test_table}) WHERE pk1 = {pk1} AND pk2 = {pk2} AND mutation_source > 'sstable:'"))
        check_partition_rows(rows, expected_rows)

    # Range scan
    all_rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({test_table}) WHERE mutation_source > 'sstable:' ALLOW FILTERING"))
    for (pk1, pk2), expected_rows in partitions.items():
        rows = [r for r in all_rows if r.pk1 == pk1 and r.pk2 == pk2]
        check_partition_rows(rows, expected_rows)


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_order_by(cql, test_table, scylla_only):
    """ ORDER BY is not allowed """
    pk1 = util.unique_key_int()
    pk2 = 0
    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, 0, 'vv')")

    with pytest.raises(cassandra.protocol.InvalidRequest, match="ORDER BY is not supported in SELECT FROM MUTATION_FRAGMENTS\\(\\) statements"):
        cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({test_table}) WHERE pk1 = {pk1} AND pk2 = {pk2} ORDER BY mutation_source DESC")


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_mutation_source(cql, test_table, scylla_only):
    """ Manipulate where the data is located in the node, and check that the corred mutation source is reported. """
    pk1 = util.unique_key_int()
    pk2 = util.unique_key_int()

    def expect_sources(*expected_sources):
        for src in ('memtable', 'row-cache', 'sstable'):
            rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({test_table}) WHERE pk1 = {pk1} AND pk2 = {pk2} AND mutation_source >= '{src}' AND mutation_source < '{src};'"))
            if src in expected_sources:
                assert len(rows) == 3 # partition-start, clustering-row, partition-end
            else:
                assert len(rows) == 0

    # Start with an empty memtable.
    nodetool.flush(cql, f"{test_table}")

    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, 0, 'vv')")
    expect_sources('memtable')

    read_into_cache(cql, test_table, f"pk1 = {pk1} AND pk2 = {pk2}")

    nodetool.flush(cql, f"{test_table}")
    expect_sources('row-cache', 'sstable')

    requests.post(f'{nodetool.rest_api_url(cql)}/system/drop_sstable_caches')
    expect_sources('sstable')

    assert list(cql.execute(f"SELECT v FROM {test_table} WHERE pk1={pk1} AND pk2={pk2} BYPASS CACHE"))[0].v == 'vv'
    expect_sources('sstable')

    assert list(cql.execute(f"SELECT v FROM {test_table} WHERE pk1={pk1} AND pk2={pk2}"))[0].v == 'vv'
    expect_sources('row-cache', 'sstable')

    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, 0, 'vv')")
    expect_sources('memtable', 'row-cache', 'sstable')


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_mutation_dump_range_tombstone_changes(cql, test_table, scylla_only):
    """
    Range tombstones can share the same position.
    This doesn't seem to happen in practice, but this test still tries to produce
    such range tombstone and checks that they are handled correctly.
    """
    pk1 = util.unique_key_int()
    pk2 = util.unique_key_int()
    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, 0, 'vv')")

    rts = 4

    for ck in range(44, 44 - rts, -1):
        cql.execute(f"DELETE FROM {test_table} WHERE pk1={pk1} AND pk2={pk2} AND ck1=0 AND ck2>30 AND ck2<{ck}")
        nodetool.flush(cql, f"{test_table}")

    res = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({test_table}) WHERE pk1 = {pk1} AND pk2 = {pk2} AND mutation_source > 'sstable' AND mutation_source < 'sstable;' AND partition_region = 2 ALLOW FILTERING"))
    # row + 2 * range-tombstone-change
    assert len(res) == 2 * rts + 1


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_count(cql, test_table, scylla_only):
    """ Test aggregation (COUNT). """
    pk1 = util.unique_key_int()
    pk2 = util.unique_key_int()

    cql.execute(f"UPDATE {test_table} SET s = 'static val' WHERE pk1 = {pk1} AND pk2 = {pk2}")

    for ck in range(0, 10):
        cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, {ck}, 'vv')")

    for ck in range(10, 20):
        cql.execute(f"DELETE FROM {test_table} WHERE pk1 = {pk1} AND pk2 = {pk2} AND ck1 = 1 AND ck2 > {ck} AND ck2 < 100")

    nodetool.compact(cql, f"{test_table}", flush_memtables=True)

    def check_count(kind, expected_count):
        res = list(cql.execute(f"SELECT COUNT(*) FROM MUTATION_FRAGMENTS({test_table}) WHERE pk1 = {pk1} AND pk2 = {pk2} AND mutation_source > 'sstable:' AND mutation_fragment_kind = '{kind}' ALLOW FILTERING"))
        assert res[0].count == expected_count

    check_count('partition start', 1)
    check_count('static row', 1)
    check_count('clustering row', 10)
    check_count('range tombstone change', 11)
    check_count('partition end', 1)


def write_two_partitions(cql, test_table):
    """ Writes two partitions of a fresh pk1, one of them in three mutation sources.

    Returns pk1.
    """
    pk1 = util.unique_key_int()
    for pk2 in range(2):
        for ck in range(2):
            cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, {ck}, 'vv')")
    # Puts both partitions in an sstable and the row cache, then one of them in the memtable too.
    nodetool.flush(cql, f"{test_table}")
    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, 1, 0, 2, 'vv')")
    return pk1


def fragment_count(cql, test_table, pk1, pk2):
    """ The number of fragments the dump has for one partition. """
    return len(list(cql.execute(f"SELECT pk2 FROM MUTATION_FRAGMENTS({test_table}) WHERE pk1 = {pk1} AND pk2 = {pk2}")))


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_group_by(cql, test_table, scylla_only):
    """ GROUP BY groups a dump by a prefix of its primary key, like on any table.

    The output primary key is the table's partition key, then mutation_source,
    partition_region, the table's clustering key and position_weight. Without
    an aggregate function a group returns its first row, so grouping by the
    partition key returns the partition start of each partition, and adding
    mutation_source returns the partition start of each source. Regression
    test for SCYLLADB-4509.
    """
    pk1 = write_two_partitions(cql, test_table)
    where = f"WHERE pk1 = {pk1} AND pk2 = 1"

    # Per partition. The table is shared with other tests, so the scan is filtered to pk1.
    rows = [r for r in cql.execute(f"SELECT pk1, pk2, mutation_fragment_kind FROM MUTATION_FRAGMENTS({test_table}) GROUP BY pk1, pk2") if r.pk1 == pk1]
    assert sorted(r.pk2 for r in rows) == [0, 1]
    assert {r.mutation_fragment_kind for r in rows} == {'partition start'}

    # Per source within a partition.
    expected = sorted({r.mutation_source for r in cql.execute(f"SELECT mutation_source FROM MUTATION_FRAGMENTS({test_table}) {where}")})
    assert len(expected) >= 2
    rows = list(cql.execute(f"SELECT mutation_source, mutation_fragment_kind FROM MUTATION_FRAGMENTS({test_table}) {where} GROUP BY pk1, pk2, mutation_source"))
    assert sorted(r.mutation_source for r in rows) == expected
    assert {r.mutation_fragment_kind for r in rows} == {'partition start'}


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_group_by_count(cql, test_table, scylla_only):
    """ COUNT() over a GROUP BY counts the fragments of each group.

    Grouping by the partition key counts the fragments of each partition,
    adding mutation_source counts them per source. Regression test for
    SCYLLADB-4509.
    """
    pk1 = write_two_partitions(cql, test_table)
    where = f"WHERE pk1 = {pk1} AND pk2 = 1"

    # Per partition. The table is shared with other tests, so the scan is filtered to pk1.
    expected = sorted((pk2, fragment_count(cql, test_table, pk1, pk2)) for pk2 in range(2))
    rows = list(cql.execute(f"SELECT pk1, pk2, COUNT(*) FROM MUTATION_FRAGMENTS({test_table}) GROUP BY pk1, pk2"))
    assert sorted((r.pk2, r.count) for r in rows if r.pk1 == pk1) == expected

    # Per source within a partition.
    expected = sorted(collections.Counter(r.mutation_source for r in cql.execute(f"SELECT mutation_source FROM MUTATION_FRAGMENTS({test_table}) {where}")).items())
    assert len(expected) >= 2
    rows = list(cql.execute(f"SELECT mutation_source, COUNT(*) FROM MUTATION_FRAGMENTS({test_table}) {where} GROUP BY pk1, pk2, mutation_source"))
    assert sorted((r.mutation_source, r.count) for r in rows) == expected


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_aggregate_paging(cql, test_table, scylla_only):
    """ An aggregate is read in internal pages, the client gets a single page.

    The read is paged internally, in pages of select_internal_page_size
    fragments, lowered here so that the partition spans several pages. The
    client has to get the whole result in one page, with no paging state,
    whatever page size it asked for. Regression test for SCYLLADB-4509.
    """
    pk1 = util.unique_key_int()
    pk2 = util.unique_key_int()
    for ck in range(10):
        cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, {ck}, 'vv')")
    where = f"WHERE pk1 = {pk1} AND pk2 = {pk2}"
    expected = len(list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({test_table}) {where}")))
    assert expected >= 12  # partition start, 10 rows, partition end, from one source at least

    with util.config_value_context(cql, 'select_internal_page_size', '5'):
        for fetch_size in (0, 1, 5, expected, 1000):
            query = f"SELECT COUNT(*) FROM MUTATION_FRAGMENTS({test_table}) {where}"
            res = cql.execute(cassandra.query.SimpleStatement(query, fetch_size=fetch_size))
            assert [r.count for r in res.current_rows] == [expected], f"fetch_size={fetch_size}"
            assert not res.has_more_pages


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_group_by_paging(cql, test_table, scylla_only):
    """ A group spanning internal pages comes back as a single row.

    Internal paging as in test_aggregate_paging, with GROUP BY: the count has
    to carry from one internal page to the next, and a group ending in the
    middle of a page must not be cut in two rows. The scan is a range scan, so
    that one group follows another inside a page. Regression test for
    SCYLLADB-4509.
    """
    pk1 = util.unique_key_int()
    pk2s = [util.unique_key_int() for _ in range(3)]
    for pk2 in pk2s:
        for ck in range(10):
            cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, {ck}, 'vv')")

    expected = sorted((pk2, fragment_count(cql, test_table, pk1, pk2)) for pk2 in pk2s)
    # partition start, 10 rows, partition end, from one source at least
    assert min(count for _, count in expected) >= 12

    with util.config_value_context(cql, 'select_internal_page_size', '5'):
        # The table is shared with the other tests, so only our own partitions
        # are compared. The small fetch size must not split the result either.
        query = f"SELECT pk1, pk2, COUNT(*) FROM MUTATION_FRAGMENTS({test_table}) GROUP BY pk1, pk2"
        res = cql.execute(cassandra.query.SimpleStatement(query, fetch_size=1))
        assert sorted((r.pk2, r.count) for r in res.current_rows if r.pk1 == pk1) == expected
        assert not res.has_more_pages

@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_many_partition_scan(cql, test_keyspace, scylla_only):
    """
    Full scans work like secondary-index based scans. First, a query is
    issued to obtain partition-keys, then each partition is read individually.
    The former uses paging, reading 1000 partition keys in a page. Stress this
    logic a bit.
    """
    with util.new_test_table(cql, test_keyspace, 'pk int PRIMARY KEY, v text', " WITH tombstone_gc = {'mode': 'disabled'}") as test_table:
        insert_stmt = cql.prepare(f"INSERT INTO {test_table} (pk, v) VALUES (?, ?)")
        delete_stmt = cql.prepare(f"DELETE FROM {test_table} WHERE pk = ?")
        partitions = []
        # the scan algorithm reads 1000 partition / page, so have enough partitions for at least 2 pages
        partition_count = 1312
        for pk in range(0, partition_count):
            cql.execute(insert_stmt, (pk, 'v'))
            if pk % 3 == 0:
                cql.execute(delete_stmt, (pk,))
                partitions.append((pk, False))
            else:
                partitions.append((pk, True))

        nodetool.flush(cql, f"{test_table}")
        requests.post(f'{nodetool.rest_api_url(cql)}/system/drop_sstable_caches')

        # the real test here is that this scan completes without problems
        # since this scan is very slow, we create an extra patient cql connection,
        # with an abundant 10 minutes timeout
        ep = cql.hosts[0].endpoint
        with util.cql_session(ep.address, ep.port, cql.cluster.ssl_context is not None, 'cassandra', 'cassandra', 600) as patient_cql:
            res_all = list(patient_cql.execute(f"SELECT pk, mutation_source, mutation_fragment_kind, metadata FROM MUTATION_FRAGMENTS({test_table});"))

        actual_partitions = {}
        for r in res_all:
            if r.mutation_fragment_kind == "partition start":
                has_tombstone = len(json.loads(r.metadata)["tombstone"]) > 0
                if r.pk in actual_partitions:
                    actual_partitions[r.pk] = actual_partitions[r.pk] or has_tombstone
                else:
                    actual_partitions[r.pk] = has_tombstone

        actual_partitions = sorted((pk, not has_tombstone) for pk, has_tombstone in actual_partitions.items())

        assert len(actual_partitions) == len(partitions)
        assert actual_partitions == partitions


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_metadata_and_value(cql, test_keyspace, scylla_path, scylla_data_dir, scylla_only):
    """
    Test that metadata + value columns allow reconstructing a full sstable dump.
    Meaning that their json representation of metadata and value is the same.
    """
    with util.new_test_table(cql, test_keyspace, 'pk int, ck int, v1 text, v2 map<int, text>, v3 tuple<int, text, boolean>, s text static, PRIMARY KEY (pk, ck)') as test_table:
        insert_stmt = cql.prepare(f"INSERT INTO {test_table} (pk, ck, v1, v2, v3, s) VALUES (?, ?, ?, ?, ?, ?)")
        delete_row_stmt = cql.prepare(f"DELETE FROM {test_table} WHERE pk = ? AND ck = ?")
        delete_row_range_stmt = cql.prepare(f"DELETE FROM {test_table} WHERE pk = ? AND ck > ? AND CK < ?")
        delete_partition_stmt = cql.prepare(f"DELETE FROM {test_table} WHERE pk = ?")
        for pk in range(0, 2):
            for ck in range(0, 10):
                if ck % 4:
                    cql.execute(delete_row_stmt, (pk, ck))
                else:
                    cql.execute(insert_stmt, (pk, ck, 'v1_val', {0: '0_val', 1: '1_val'}, (4, 'tuple_val', ck % 2), 'static_val'))
            cql.execute(delete_row_range_stmt, (pk, 100, 200))
        cql.execute(delete_partition_stmt, (100,))

        nodetool.compact(cql, f"{test_table}", flush_memtables=True)
        nodetool.flush_keyspace(cql, "system_schema")
        requests.post(f'{nodetool.rest_api_url(cql)}/system/drop_sstable_caches')

        table_name = test_table.split('.')[1]
        # The files of the sstables deleted by the compaction can still be there.
        sstables = glob_live_sstable_files(os.path.join(scylla_data_dir, test_keyspace, f"{table_name}-*", "*-Data.db"))

        with nodetool.no_autocompaction_context(cql, "system", "system_schema"):
            res = subprocess.check_output([scylla_path, "sstable", "dump-data", "--merge"] + sstables)

        reference_dump = json.loads(res)["sstables"]["anonymous"]

        for partition in reference_dump:
            del partition["key"]["token"]
            del partition["key"]["raw"]
            for ce in partition.get("clustering_elements", {}):
                del ce["key"]["raw"]

        def merged_value_into_metadata(metadata, value):
            value = json.loads(value)
            for col_name, col_value in metadata.items():
                if "cells" in col_value:
                    for i, cell_value in enumerate(col_value["cells"]):
                        cell_value["value"]["value"] = value[col_name][int(i)]["value"]
                else:
                    col_value["value"] = value[col_name]
            return metadata

        res = cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({test_table})")
        reconstructed_dump = []
        partition = {}
        for row in res:
            kind = row.mutation_fragment_kind
            if kind == "partition start":
                partition = {"key": {"value": str(row.pk)}}
                metadata = json.loads(row.metadata)
                tombstone = metadata["tombstone"]
                if tombstone:
                    partition["tombstone"] = tombstone
            elif kind == "static row":
                partition["static_row"] = json.loads(row.metadata)
                merged_value_into_metadata(partition["static_row"], row.value)
            elif kind == "clustering row":
                cr = {"type": "clustering-row", "key": {"value": str(row.ck)}}
                cr.update(json.loads(row.metadata))
                merged_value_into_metadata(cr["columns"], row.value)
                if "clustering_elements" in partition:
                    partition["clustering_elements"].append(cr)
                else:
                    partition["clustering_elements"] = [cr]
            elif kind == "range tombstone change":
                rtc = {"type": "range-tombstone-change", "key": {"value": str(row.ck)}, "weight": row.position_weight}
                rtc.update(json.loads(row.metadata))
                if "clustering_elements" in partition:
                    partition["clustering_elements"].append(rtc)
                else:
                    partition["clustering_elements"] = [rtc]
            else:
                assert kind == "partition end"
                reconstructed_dump.append(partition)

        reference_dump_json = json.dumps(reference_dump, indent=4, sort_keys=True)
        reconstructed_dump_json = json.dumps(reconstructed_dump, indent=4, sort_keys=True)

        assert reference_dump_json == reconstructed_dump_json


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_paging(cql, test_table, scylla_only):
    """ Test that paging works properly. """
    pk1 = util.unique_key_int()
    pk2 = util.unique_key_int()

    insert_stmt = cql.prepare(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES (?, ?, ?, ?, ?)")
    num_rows = 43
    page_size = 10
    for ck in range(0, num_rows):
        cql.execute(insert_stmt, (pk1, pk2, 0, ck, 'asdasd'))

    nodetool.flush(cql, f"{test_table}")

    count_res = cql.execute(
            f"""SELECT COUNT(*) FROM mutation_fragments({test_table})
            WHERE
                pk1 = {pk1} AND
                pk2 = {pk2} AND
                mutation_source > 'sstable:'""").one()
    expected_mutation_fragments = count_res.count
    assert expected_mutation_fragments >= num_rows + 2

    read_stmt = cassandra.query.SimpleStatement(
            f"""SELECT * FROM mutation_fragments({test_table})
            WHERE
                pk1 = {pk1} AND
                pk2 = {pk2} AND
                mutation_source > 'sstable:'""",
            fetch_size=page_size)
    result = cql.execute(read_stmt)

    remaining = expected_mutation_fragments
    while remaining:
        rows = list(result.current_rows)
        print(f"rows({len(rows)}): {rows}")
        current_page_size = min(page_size, remaining)
        assert len(rows) == current_page_size
        remaining -= current_page_size
        if remaining:
            assert result.has_more_pages
            result.fetch_next_page()


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_paging_across_mutation_sources(cql, test_keyspace, scylla_only):
    """ Test that a page ending inside one mutation source doesn't chop up the next ones.

    MUTATION_FRAGMENTS() output rows are ordered by mutation source first (e.g.
    all "row-cache" rows, then all "sstable:..." rows). A page resumes where the
    previous one stopped, e.g. mid-way through "row-cache", so that becomes the
    starting point of the next page's query. That starting point only makes sense
    for "row-cache" - the "sstable:..." source comes after it and was never reached
    by the previous page, so it should be read from its own beginning, not from
    wherever "row-cache" happened to stop.
    """
    with util.new_test_table(cql, test_keyspace, 'pk int, ck int, v int, s int static, PRIMARY KEY (pk, ck)') as test_table:
        cql.execute(f"UPDATE {test_table} SET s = 0 WHERE pk = 0")
        cql.execute(f"INSERT INTO {test_table} (pk, ck, v) VALUES (0, 0, 0)")
        cql.execute(f"INSERT INTO {test_table} (pk, ck, v) VALUES (0, 1, 1)")
        nodetool.flush(cql, f"{test_table}")
        # Read the partition, so that it is in the row cache as well as in the sstable.
        assert len(list(cql.execute(f"SELECT v FROM {test_table} WHERE pk = 0"))) == 2

        query = f"SELECT * FROM MUTATION_FRAGMENTS({test_table}) WHERE pk = 0"
        expected = list(cql.execute(query))
        # A partition start, a static row, two rows and a partition end, in the
        # row cache and in the sstable.
        assert len(expected) == 10

        # Every page size puts the page boundary somewhere else, including
        # inside the row-cache source, which is what loses the sstable source.
        for page_size in range(1, len(expected)):
            statement = cassandra.query.SimpleStatement(query, fetch_size=page_size)
            assert list(cql.execute(statement)) == expected, f"fetch_size={page_size} lost fragments"


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_slicing_rows(cql, test_table, scylla_only):
    """ Test that slicing rows from underlying works. """
    pk1 = util.unique_key_int()
    pk2 = util.unique_key_int()

    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, 0, 'vv')")
    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, 20, 'vv')")
    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 1, 20, 'vv')")

    nodetool.flush(cql, f"{test_table}")

    all_rows = list(cql.execute(f"""SELECT * FROM MUTATION_FRAGMENTS({test_table})
            WHERE
                pk1 = {pk1} AND
                pk2 = {pk2} AND
                mutation_source > 'sstable:'"""))
    sstable_sources = list(dict.fromkeys(r.mutation_source for r in all_rows))

    def check_slice(ck1, ck2_start_inclusive, ck2_end_exclusive):
        res = []
        for src in sstable_sources:
            res += list(cql.execute(f"""SELECT * FROM MUTATION_FRAGMENTS({test_table})
                WHERE
                    pk1 = {pk1} AND
                    pk2 = {pk2} AND
                    mutation_source = '{src}' AND
                    partition_region = 2 AND
                    ck1 = {ck1} AND
                    ck2 >= {ck2_start_inclusive} AND
                    ck2 < {ck2_end_exclusive}
                """))
        expected_rows = [r for r in all_rows if r.ck1 == ck1 and r.ck2 >= ck2_start_inclusive and r.ck2 < ck2_end_exclusive]
        assert res == expected_rows

    check_slice(0, 0, 1)
    check_slice(0, 1, 10)
    check_slice(0, 1, 20)
    check_slice(0, 1, 21)
    check_slice(0, 20, 21)
    check_slice(0, 21, 210)
    check_slice(1, 0, 2)
    check_slice(1, 0, 20)
    check_slice(1, 0, 22)
    check_slice(2, 0, 100)


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_slicing_range_tombstone_changes(cql, test_table, scylla_only):
    """ Test that slicing range-tombstone-changes from underlying works. """
    pk1 = util.unique_key_int()
    pk2 = util.unique_key_int()
    ck1 = 0

    cql.execute(f"DELETE FROM {test_table} WHERE pk1 = {pk1} AND pk2 = {pk2} AND ck1 = {ck1}")
    cql.execute(f"DELETE FROM {test_table} WHERE pk1 = {pk1} AND pk2 = {pk2} AND ck1 = {ck1} AND ck2 > 10 AND ck2 < 20")
    cql.execute(f"DELETE FROM {test_table} WHERE pk1 = {pk1} AND pk2 = {pk2} AND ck1 = {ck1} AND ck2 > 20 AND ck2 < 30")

    nodetool.compact(cql, f"{test_table}", flush_memtables=True)

    sample_row = list(cql.execute(f"""SELECT * FROM MUTATION_FRAGMENTS({test_table})
        WHERE
            pk1 = {pk1} AND
            pk2 = {pk2} AND
            mutation_source > 'sstable:'
        LIMIT 1"""))
    mutation_source = sample_row[0].mutation_source

    def check_slice_ck1_fixed(ck2_start_inclusive, ck2_end_exclusive, expected_rtcs):
        res = list(cql.execute(f"""SELECT * FROM MUTATION_FRAGMENTS({test_table})
            WHERE
                pk1 = {pk1} AND
                pk2 = {pk2} AND
                mutation_source = '{mutation_source}' AND
                partition_region = 2 AND
                ck1 = {ck1} AND
                ck2 >= {ck2_start_inclusive} AND
                ck2 < {ck2_end_exclusive}
            """))
        assert len(res) == len(expected_rtcs)
        for row, rtc in zip(res, expected_rtcs):
            assert row.ck1 == ck1
            assert row.ck2 == rtc

    check_slice_ck1_fixed(0, 8, [0, 8])
    check_slice_ck1_fixed(1, 10, [1, 10])
    check_slice_ck1_fixed(10, 28, [10, 10, 20, 20, 28])
    check_slice_ck1_fixed(30, 38, [30, 30, 38])


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_ck_in_query(cql, test_table, scylla_only):
    pk1 = util.unique_key_int()
    pk2 = util.unique_key_int()

    read_into_cache(cql, test_table, f"pk1 = {pk1} AND pk2 = {pk2}")

    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, 0, 'vv')")
    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 1, 1, 'vv')")
    nodetool.flush(cql, f"{test_table}")
    cql.execute(f"INSERT INTO {test_table} (pk1, pk2, ck1, ck2, v) VALUES ({pk1}, {pk2}, 0, 0, 'vv')")

    sources_res = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({test_table}) WHERE pk1 = {pk1} AND pk2 = {pk2}"))

    sources = {r.mutation_source.split(":")[0]: r.mutation_source for r in sources_res}
    assert len(sources) == 3
    assert "memtable" in sources
    assert "row-cache" in sources
    assert "sstable" in sources

    res = list(cql.execute(f"""SELECT * FROM MUTATION_FRAGMENTS({test_table})
        WHERE
            pk1 = {pk1} AND
            pk2 = {pk2} AND
            (mutation_source, partition_region, ck1, ck2, position_weight) IN (
                ('{sources["memtable"]}', 2, 0, 0, 0),
                ('{sources["row-cache"]}', 2, 0, 0, 0),
                ('{sources["sstable"]}', 2, 0, 0, 0),
                ('{sources["sstable"]}', 2, 1, 1, 0))
        """))

    columns = ("mutation_source", "partition_region", "ck1", "ck2", "position_weight")
    expected_results = [
            (sources["memtable"], 2, 0, 0, 0),
            (sources["row-cache"], 2, 0, 0, 0),
            (sources["sstable"], 2, 0, 0, 0),
            (sources["sstable"], 2, 1, 1, 0),
    ]

    assert len(res) == len(expected_results)
    for row, expected_row in zip(res, expected_results):
        for col_name, expected_value in zip(columns, expected_row):
            assert hasattr(row, col_name)
            assert getattr(row, col_name) == expected_value


@pytest.mark.parametrize("test_keyspace", ["tablets", "vnodes"], indirect=True)
def test_many_partitions(cql, test_keyspace, scylla_only):
    num_partitions = 5000
    with util.new_test_table(cql, test_keyspace, 'pk int PRIMARY KEY, v int', " WITH tombstone_gc = {'mode': 'disabled'}") as table:
        delete_id = cql.prepare(f"DELETE FROM {table} WHERE pk = ?")
        for pk in range(num_partitions):
            cql.execute(delete_id, (pk,))

        nodetool.flush(cql, f"{table}")

        # since this scan is very slow, we create an extra patient cql connection,
        # with an abundant 10 minutes timeout
        ep = cql.hosts[0].endpoint
        with util.cql_session(ep.address, ep.port, cql.cluster.ssl_context is not None, 'cassandra', 'cassandra', 600) as patient_cql:
            res = list(patient_cql.execute(
                f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE mutation_source > 'sstable:' ALLOW FILTERING"))
        pks = set()
        partition_starts = 0
        partition_ends = 0
        for row in res:
            assert row.pk >= 0 and row.pk < num_partitions
            if row.mutation_fragment_kind == "partition start":
                partition_starts += 1
                pks.add(row.pk)
            elif row.mutation_fragment_kind == "partition end":
                partition_ends += 1
                assert row.pk in pks
            else:
                pytest.fail(f"Unexpected mutation fragment kind: {row.mutation_fragment_kind}")

        assert partition_starts == num_partitions
        assert partition_ends == num_partitions
        assert len(pks) == num_partitions


# Test that token() can be used on SELECT FROM MUTATION_FRAGMENTS(), both
# in a restriction and as a selector, and gives the same tokens as on the
# table itself. Reproduces #18768, where any use of token() was rejected
# because the output schema of MUTATION_FRAGMENTS() is not a real table.
def test_mutation_fragments_vs_token(cql, test_keyspace, scylla_only):
    with util.new_test_table(cql, test_keyspace, 'pk int PRIMARY KEY, c int') as table:
        for pk in range(10):
            cql.execute(f'INSERT INTO {table} (pk, c) VALUES ({pk}, {pk})')
        tokens = {r.pk: r.system_token_pk for r in cql.execute(f'SELECT pk, token(pk) FROM {table}')}
        assert len(tokens) == 10
        mf = f'MUTATION_FRAGMENTS({table})'
        # MUTATION_FRAGMENTS() returns several rows (fragments) for each
        # partition, so we compare sets.
        assert {(r.pk, r.system_token_pk) for r in cql.execute(f'SELECT pk, token(pk) FROM {mf}')} == set(tokens.items())
        t = sorted(tokens.values())[5]
        assert {r.pk for r in cql.execute(f'SELECT pk FROM {mf} WHERE token(pk) <= {t}')} == {pk for pk, tok in tokens.items() if tok <= t}
        assert {r.pk for r in cql.execute(f'SELECT pk FROM {mf} WHERE token(pk) > {t}')} == {pk for pk, tok in tokens.items() if tok > t}
        assert {r.pk for r in cql.execute(f'SELECT pk FROM {mf} WHERE token(pk) = {t}')} == {pk for pk, tok in tokens.items() if tok == t}


# MUTATION_FRAGMENTS() of a table with a non-default partitioner - a CDC log
# table - must use the table's partitioner for token() and for restrictions
# on the partition key. Its output schema used to have the default Murmur3
# partitioner, so token() returned a different token than on the table itself,
# and a partition key equality restriction looked for the partition at the
# wrong token and found nothing. Reproduces SCYLLADB-5390.
def test_mutation_fragments_cdc_log(cql, test_keyspace, scylla_only):
    with util.new_test_table(cql, test_keyspace, 'pk int PRIMARY KEY, c int', "WITH cdc = {'enabled': true}") as table:
        cql.execute(f'INSERT INTO {table} (pk, c) VALUES (1, 1)')
        log = f'{table}_scylla_cdc_log'
        [(stream_id, token)] = cql.execute(f'SELECT "cdc$stream_id", token("cdc$stream_id") FROM {log}')
        mf = f'MUTATION_FRAGMENTS({log})'
        assert {tuple(r) for r in cql.execute(f'SELECT "cdc$stream_id", token("cdc$stream_id") FROM {mf}')} == {(stream_id, token)}
        stmt = cql.prepare(f'SELECT "cdc$stream_id" FROM {mf} WHERE "cdc$stream_id" = ?')
        assert {r[0] for r in cql.execute(stmt, [stream_id])} == {stream_id}
        assert {r[0] for r in cql.execute(f'SELECT "cdc$stream_id" FROM {mf} WHERE token("cdc$stream_id") = {token}')} == {stream_id}


def test_mutation_fragments_scan_includes_dead_partitions(cql, test_keyspace, scylla_only):
    with util.new_test_table(cql, test_keyspace, 'pk int PRIMARY KEY, c int',
                             " WITH compaction = {'class':'NullCompactionStrategy'}"
                             " AND tombstone_gc = {'mode': 'immediate', 'propagation_delay_in_seconds': 0}") as table:
        cql.execute(f'DELETE FROM {table} WHERE pk = 0')
        time.sleep(1) # need one second sleep to make the above tombstone gc-eligible
        res = list(cql.execute(f'SELECT * FROM MUTATION_FRAGMENTS({table})'))
        assert len(res) == 2 # partition start and end fragments


def test_virtual_table(cql, scylla_only):
    clients = list(cql.execute('SELECT * FROM MUTATION_FRAGMENTS(system.clients)'))

    # There should be at least one client -- 'cql'
    assert len(clients) > 0

    for row in clients:
        assert row.mutation_source == "virtual-table"


# Dropping the cache while MUTATION_FRAGMENTS() reads a partition from it left
# the reader to free the cached rows, which crashed the node.
# Reproduces SCYLLADB-7584.
def test_cache_dropped_during_read(cql, test_keyspace, scylla_only):
    with util.new_test_table(cql, test_keyspace, 'pk int, ck int, v text, PRIMARY KEY (pk, ck)') as table:
        insert = cql.prepare(f'INSERT INTO {table} (pk, ck, v) VALUES (0, ?, ?)')
        # Large enough that the read yields before it reaches the end of the partition.
        for ck in range(1000):
            cql.execute(insert, [ck, 'x' * 500])
        nodetool.flush(cql, table)
        dump = f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 0 AND mutation_source = 'row-cache'"
        cached_reads = 0
        for _ in range(5):
            read_into_cache(cql, table, 'pk = 0')
            reads = [cql.execute_async(dump) for _ in range(8)]
            requests.post(f'{nodetool.rest_api_url(cql)}/system/drop_sstable_caches').raise_for_status()
            # A read that starts after the drop finds nothing in the cache.
            cached_reads += sum(1 for r in reads if list(r.result()))
        assert cached_reads > 0
        assert len(list(cql.execute(f'SELECT ck FROM {table} WHERE pk = 0'))) == 1000


# DROP TABLE didn't wait for a MUTATION_FRAGMENTS() read, which then used the
# destroyed table and crashed the node. Reproduces SCYLLADB-7326.
def test_drop_table_during_read(cql, test_keyspace, scylla_only):
    # Large enough that reading the memtable takes longer than the drop.
    rows = 40000
    # All the reads may start after the drop, and then nothing was tested: try again.
    for _ in range(10):
        with util.new_test_table(cql, test_keyspace, 'pk int, ck int, v text, PRIMARY KEY (pk, ck)') as table:
            insert = cql.prepare(f'INSERT INTO {table} (pk, ck, v) VALUES (0, ?, ?)')
            for start in range(0, rows, 200):
                batch = cassandra.query.BatchStatement(cassandra.query.BatchType.UNLOGGED)
                for ck in range(start, start + 200):
                    batch.add(insert, [ck, 'x' * 100])
                cql.execute(batch)
            # Not paged, so that a single read covers the whole partition. Leaves the
            # row cache as the last source, which is opened after the memtable is read.
            dump = cassandra.query.SimpleStatement(
                f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 0 AND mutation_source < 'sstable'", fetch_size=None)
            reads = [cql.execute_async(dump) for _ in range(4)]
            cql.execute(f'DROP TABLE {table}')
            full_reads = 0
            for read in reads:
                try:
                    fragments = list(read.result())
                except Exception as e:
                    # A read that starts after the drop finds no table.
                    assert re.search("does not exist|Can't find a column family", str(e)), e
                    continue
                assert len(fragments) == rows + 2  # partition-start and partition-end
                full_reads += 1
            # new_test_table() drops the table when it exits.
            cql.execute(f'CREATE TABLE {table} (pk int PRIMARY KEY)')
        if full_reads:
            break
    assert full_reads > 0
