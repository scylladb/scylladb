# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for the logstor storage engine. See additional tests, perhaps
# involving multiple nodes, reboots, etc., in test/cluster/test_logstor.py.
#############################################################################

import json

import pytest
from cassandra.protocol import ConfigurationException, InvalidRequest
from cassandra.query import SimpleStatement
from .util import new_test_table, new_materialized_view, new_secondary_index
from . import nodetool
from . import rest_api

# All tests in this file are Scylla-only (logstor is not available on Cassandra).
@pytest.fixture(scope="module", autouse=True)
def logstor_scylla_only(scylla_only):
    pass

# Logstor tables need a keyspace with tablets, so the tests in this file use a
# keyspace with tablets, also when new keyspaces use vnodes by default
# (test/cqlpy/run --vnodes).
@pytest.fixture
def test_keyspace(test_keyspace_tablets):
    return test_keyspace_tablets

# Test basic logstor key-value table, where the value is a single column.
# We check write, overwrite, delete and single-row read.
def test_logstor_single_column(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100)")
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (2, 200)")

        row = cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 1").one()
        assert row.pk == 1 and row.v == 100

        row = cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 2").one()
        assert row.pk == 2 and row.v == 200

        # Missing row
        assert cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 99").one() is None

        # Overwrite
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 999)")
        row = cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 1").one()
        assert row.v == 999

        # Delete
        cql.execute(f"DELETE FROM {table} WHERE pk = 2")
        assert cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 2").one() is None

# Test a whole-table scan of a simple single-column logstor table.
def test_logstor_scan(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 10)")
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (2, 20)")
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (3, 30)")

        rows = cql.execute(f"SELECT pk, v FROM {table}")
        assert {(r.pk, r.v) for r in rows} == {(1, 10), (2, 20), (3, 30)}

# Test token range queries for logstor table.
def test_logstor_range_read(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        # Insert 10 rows
        for i in range(10):
            cql.execute(f"INSERT INTO {table} (pk, v) VALUES ({i}, {i*10})")

        # Test full table scan with tokens
        rows = list(cql.execute(f"SELECT pk, v, token(pk) AS tok FROM {table}"))
        assert len(rows) == 10
        assert sorted([r.pk for r in rows]) == list(range(10))
        for row in rows:
            assert row.v == row.pk * 10

        # Verify rows are sorted by token
        tokens = [row.tok for row in rows]
        assert tokens == sorted(tokens)

        # Test token range query (middle range)
        rows_in_range = list(cql.execute(
            f"SELECT pk, v, token(pk) AS tok FROM {table} "
            f"WHERE token(pk) >= {tokens[2]} AND token(pk) < {tokens[5]}"))
        assert len(rows_in_range) == 3
        assert [row.tok for row in rows_in_range] == tokens[2:5]

        # Test token range query (first half)
        rows_first_half = list(cql.execute(
            f"SELECT pk, v, token(pk) AS tok FROM {table} "
            f"WHERE token(pk) >= {tokens[0]} AND token(pk) < {tokens[5]}"))
        assert len(rows_first_half) == 5
        assert [row.tok for row in rows_first_half] == tokens[0:5]

        # Test token range query (second half)
        rows_second_half = list(cql.execute(
            f"SELECT pk, v, token(pk) AS tok FROM {table} "
            f"WHERE token(pk) >= {tokens[5]}"))
        assert len(rows_second_half) == 5
        assert [row.tok for row in rows_second_half] == tokens[5:10]

# Test a logstor key-value table where the value has *two* columns. This test
# checks the simpler case of INSERT that writes both columns.
def test_logstor_two_columns_full_insert(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v1 int, v2 text",
                        " WITH storage_engine = 'logstor'") as table:
        # Write a row with two value columns - v1 and v2 - and verify it is
        # written.
        cql.execute(f"INSERT INTO {table} (pk, v1, v2) VALUES (1, 10, 'hello')")
        row = cql.execute(f"SELECT pk, v1, v2 FROM {table} WHERE pk = 1").one()
        assert row.pk == 1 and row.v1 == 10 and row.v2 == 'hello'

        # Overwriting an entire row (both columns) works and the new value is
        # read back correctly.
        cql.execute(f"INSERT INTO {table} (pk, v1, v2) VALUES (1, 11, 'bye')")
        row = cql.execute(f"SELECT pk, v1, v2 FROM {table} WHERE pk = 1").one()
        assert row.v1 == 11 and row.v2 == 'bye'

# Test what happens when an INSERT inserts a partial row (setting only one of
# two regular columns). In normal CQL, such a partial INSERT keeps the other
# column unchanged from its previous value (if any). In logstor, the behavior
# is different: Logstor treats every INSERT as a full replacement of the entire
# row. This is surprising because it differs from normal CQL behavior, but it
# is deliberate, and this test verifies that it works as intended.
def test_logstor_two_columns_partial_insert(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v1 int, v2 text",
                        " WITH storage_engine = 'logstor'") as table:
        # Insert only v1; v2 should be NULL.
        cql.execute(f"INSERT INTO {table} (pk, v1) VALUES (1, 42)")
        row = cql.execute(f"SELECT pk, v1, v2 FROM {table} WHERE pk = 1").one()
        assert row.pk == 1 and row.v1 == 42 and row.v2 is None

        # Insert only v2; The old item is replaced entirely - the old v1 is
        # not kept, and v1 becomes NULL.
        cql.execute(f"INSERT INTO {table} (pk, v2) VALUES (1, 'only_text')")
        row = cql.execute(f"SELECT pk, v1, v2 FROM {table} WHERE pk = 1").one()
        assert row.pk == 1 and row.v1 is None and row.v2 == 'only_text'

        # Overwrite pk=1 with only v2; v1 should now be NULL (full replacement).
        cql.execute(f"INSERT INTO {table} (pk, v2) VALUES (1, 'replaced')")
        row = cql.execute(f"SELECT pk, v1, v2 FROM {table} WHERE pk = 1").one()
        assert row.v2 == 'replaced' and row.v1 is None

# Test if we can do exactly the same as we did above with INSERT but using the
# UPDATE statement instead of INSERT. Currently, this doesn't work, we get a
# cassandra.WriteFailure. We mark this test xfail because we should decide
# either this request should be not supported (and fail cleanly with an
# InvalidRequest) or it should be supported and work the same as an INSERT.
@pytest.mark.xfail(reason="Currently UPDATE is not supported on logstor tables, but we should decide whether to support it or reject it cleanly")
def test_logstor_update(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        cql.execute(f"UPDATE {table} SET v = 42 WHERE pk = 1")
        row = cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 1").one()
        assert row.pk == 1 and row.v == 42

# Test that clustering columns are not supported in logstor tables.
# Attempting to create a logstor table with clustering columns should fail.
def test_logstor_clustering_columns_disabled(cql, test_keyspace):
    with pytest.raises(ConfigurationException, match="The 'logstor' storage engine cannot be used with tables that have clustering columns"):
        with new_test_table(cql, test_keyspace, "pk int, ck int, v int, PRIMARY KEY (pk, ck)",
                            " WITH storage_engine = 'logstor'") as table:
            pass

# Test that a logstor table can't be created in a keyspace that uses vnodes.
def test_logstor_vnodes_keyspace_disabled(cql, test_keyspace_vnodes):
    with pytest.raises(ConfigurationException, match="The 'logstor' storage engine requires a keyspace with tablets enabled"):
        with new_test_table(cql, test_keyspace_vnodes, "pk int PRIMARY KEY, v int",
                            " WITH storage_engine = 'logstor'") as table:
            pass

# Test that logstor tables can't be created with counter columns, since
# counters are not supported currently with logstor.
def test_logstor_counter_columns_disabled(cql, test_keyspace):
    with pytest.raises(ConfigurationException, match="The 'logstor' storage engine cannot be used with counter columns"):
        with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, c counter",
                            " WITH storage_engine = 'logstor'") as table:
            pass

# Test that the scylla_encryption_options of a logstor table can't enable
# encryption, in CREATE TABLE or in ALTER TABLE, because logstor does not
# encrypt its files and would keep the data in plain text (SCYLLADB-2394).
def test_logstor_encryption_options_disabled(cql, test_keyspace):
    # The server rejects the options for a logstor table before it opens the
    # key file, so the key file does not have to exist.
    encryption = ("scylla_encryption_options = {'key_provider': 'LocalFileSystemKeyProviderFactory',"
                  " 'secret_key_file': '/nonexistent/data_encryption_key'}")
    error = "The 'logstor' storage engine does not support encryption"
    with pytest.raises(ConfigurationException, match=error):
        with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                            f" WITH storage_engine = 'logstor' AND {encryption}"):
            pass

    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        with pytest.raises(ConfigurationException, match=error):
            cql.execute(f"ALTER TABLE {table} WITH {encryption}")
        # The key provider 'none' gives no encryption, so a logstor table accepts it.
        cql.execute(f"ALTER TABLE {table} WITH scylla_encryption_options = {{'key_provider': 'none'}}")

# Test that storage_engine can't be changed via ALTER TABLE.
def test_logstor_alter_table_storage_engine_disabled(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        with pytest.raises(ConfigurationException, match="Cannot alter storage_engine of an existing table"):
            cql.execute(f"ALTER TABLE {table} WITH storage_engine = 'logstor'")

    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        with pytest.raises(ConfigurationException, match="Cannot alter storage_engine of an existing table"):
            cql.execute(f"ALTER TABLE {table} WITH storage_engine = 'logstor'")

# Same as above, but for ALTER MATERIALIZED VIEW (a separate code path).
def test_logstor_alter_materialized_view_storage_engine_disabled(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        with new_materialized_view(cql, table, "*", "v, pk", "v is not null and pk is not null") as mv:
            with pytest.raises(InvalidRequest, match="Cannot set storage_engine for a materialized view"):
                cql.execute(f"ALTER MATERIALIZED VIEW {mv} WITH storage_engine = 'logstor'")

# Test that CREATE MATERIALIZED VIEW can't set its own storage_engine either.
def test_logstor_create_materialized_view_storage_engine_disabled(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int, c int, v int, PRIMARY KEY (pk, c)") as table:
        with pytest.raises(InvalidRequest, match="Cannot set storage_engine for a materialized view"):
            with new_materialized_view(cql, table, "*", "v, pk, c",
                                       "v is not null and pk is not null and c is not null",
                                       " WITH storage_engine = 'logstor'") as mv:
                pass

# Test that CREATE INDEX can't set its own storage_engine (mixing engines
# between a base table and its index isn't supported).
def test_logstor_create_index_storage_engine_disabled(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        with pytest.raises(InvalidRequest, match="Cannot set storage_engine on an index"):
            cql.execute(f"CREATE INDEX ON {table}(v) WITH storage_engine = 'logstor'")

# Test that a materialized view can't be created on a logstor base table:
# view building doesn't see logstor data and view updates would diverge.
def test_logstor_materialized_view_disabled(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        with pytest.raises(InvalidRequest, match="Cannot create a materialized view on a logstor table"):
            with new_materialized_view(cql, table, "*", "v, pk", "v IS NOT NULL AND pk IS NOT NULL"):
                pass

# Test that a secondary index can't be created on a logstor base table,
# since secondary indexes are backed by materialized views.
def test_logstor_secondary_index_disabled(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        with pytest.raises(InvalidRequest, match="Cannot create an index on a logstor table"):
            with new_secondary_index(cql, table, "v"):
                pass

# Test frozen map column with logstor storage engine.
def test_logstor_frozen_map(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v frozen<map<text, text>>",
                        " WITH storage_engine = 'logstor'") as table:
        # Insert initial map
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, {{'a': 'apple', 'b': 'banana'}})")
        row = cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 1").one()
        assert row.pk == 1 and row.v == {'a': 'apple', 'b': 'banana'}

        # Overwrite with larger map
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, {{'a': 'apple', 'b': 'banana', 'c': 'cherry'}})")
        row = cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 1").one()
        assert row.v == {'a': 'apple', 'b': 'banana', 'c': 'cherry'}

        # Delete
        cql.execute(f"DELETE FROM {table} WHERE pk = 1")
        assert cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 1").one() is None

# Test timestamp-based conflict resolution in logstor.
def test_logstor_timestamp_conflict_resolution(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        # Insert with earlier timestamp
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100) USING TIMESTAMP 1000")
        # Insert the same key with later timestamp - should win
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 200) USING TIMESTAMP 2000")
        row = cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 1").one()
        assert row.v == 200

        # Insert with earlier timestamp - should not overwrite
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 300) USING TIMESTAMP 1500")
        row = cql.execute(f"SELECT pk, v FROM {table} WHERE pk = 1").one()
        assert row.v == 200

# Test that DESCRIBE TABLE shows storage_engine property for logstor tables.
def test_logstor_describe(cql, test_keyspace):
    # Test logstor table has the property
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        result = cql.execute(f"DESCRIBE TABLE {table}")
        create_statement = result.one().create_statement
        assert "storage_engine = 'logstor'" in create_statement

    # Test normal table doesn't have the property
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int", "") as table:
        result = cql.execute(f"DESCRIBE TABLE {table}")
        create_statement = result.one().create_statement
        assert "storage_engine = 'logstor'" not in create_statement

# Test SELECT * FROM MUTATION_FRAGMENTS() on a logstor table. Freshly written
# keys live only in the log, so each partition should consist of a partition
# start, a single clustering row and a partition end, all coming from a single
# "logstor-log:" mutation source naming the log file and segment holding the
# record.
def test_logstor_mutation_fragments(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        for i in range(3):
            cql.execute(f"INSERT INTO {table} (pk, v) VALUES ({i}, {i*10})")

        by_pk = {}
        for row in cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table})"):
            by_pk.setdefault(row.pk, []).append(row)
        assert set(by_pk.keys()) == {0, 1, 2}

        for pk, frags in by_pk.items():
            kinds = [f.mutation_fragment_kind for f in frags]
            assert kinds == ['partition start', 'clustering row', 'partition end']
            # Nothing was read yet, so the data is not cached and all fragments
            # come from a single log record.
            assert len({f.mutation_source for f in frags}) == 1
            assert frags[0].mutation_source.startswith('logstor-log:')
            # A freshly written partition has no tombstone.
            assert json.loads(frags[0].metadata)['tombstone'] == {}
            assert json.loads(frags[1].value) == {'v': str(pk*10)}

        # Single-partition query returns only that partition's fragments.
        rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 1"))
        assert [r.pk for r in rows] == [1, 1, 1]
        assert [r.mutation_fragment_kind for r in rows] == ['partition start', 'clustering row', 'partition end']

# Test that after a key is read (and thus cached), MUTATION_FRAGMENTS() shows
# it in both the logstor cache and the on-disk log, with the same value.
def test_logstor_mutation_fragments_cache(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100)")
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (2, 200)")

        # Read pk=1 to populate the logstor cache with it.
        assert cql.execute(f"SELECT v FROM {table} WHERE pk = 1").one().v == 100

        rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 1"))
        sources = {r.mutation_source for r in rows}
        assert 'logstor-cache' in sources
        log_sources = {s for s in sources if s.startswith('logstor-log:')}
        assert len(log_sources) == 1
        # Both sources hold the same row value.
        for r in rows:
            if r.mutation_fragment_kind == 'clustering row':
                assert json.loads(r.value) == {'v': '100'}
        assert len([r for r in rows if r.mutation_fragment_kind == 'clustering row']) == 2

        # The unread pk=2 is not cached, so only the log source shows up.
        rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 2"))
        assert len(rows) == 3
        assert all(r.mutation_source.startswith('logstor-log:') for r in rows)

        # Restricting the mutation_source clustering column works.
        rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 1 AND mutation_source = 'logstor-cache'"))
        assert len(rows) == 3
        assert all(r.mutation_source == 'logstor-cache' for r in rows)

# Test that a deleted key shows up in MUTATION_FRAGMENTS() as a partition
# tombstone (with no rows), as logstor stores deletions as tombstone records.
def test_logstor_mutation_fragments_tombstone(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'"
                        " AND tombstone_gc = {'mode': 'disabled'}") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100) USING TIMESTAMP 1000")
        cql.execute(f"DELETE FROM {table} USING TIMESTAMP 2000 WHERE pk = 1")

        rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 1"))
        kinds = [r.mutation_fragment_kind for r in rows]
        assert kinds == ['partition start', 'partition end']
        assert rows[0].mutation_source.startswith('logstor-log:')
        tombstone = json.loads(rows[0].metadata)['tombstone']
        assert tombstone['timestamp'] == 2000

# Test that overwriting a key leaves a single log record visible in
# MUTATION_FRAGMENTS(), holding the latest value (logstor replaces the old
# record on overwrite rather than accumulating versions).
def test_logstor_mutation_fragments_overwrite(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100)")
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 200)")

        rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 1"))
        assert len({r.mutation_source for r in rows}) == 1
        row_frags = [r for r in rows if r.mutation_fragment_kind == 'clustering row']
        assert len(row_frags) == 1
        assert json.loads(row_frags[0].value) == {'v': '200'}

# Test that MUTATION_FRAGMENTS() reports nothing at all - not even an empty
# partition - for a key which is not in the index, and likewise when the query
# is restricted to a source the key does not have.
def test_logstor_mutation_fragments_no_source(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100)")

        assert list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 2")) == []
        # pk=1 was never read, so it is not in the logstor cache.
        assert list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 1 AND mutation_source = 'logstor-cache'")) == []

# Test that dumping a key does not populate the logstor cache: the dump reads
# the log record with the cache bypassed, so an uncached key stays uncached no
# matter how often it is dumped.
def test_logstor_mutation_fragments_do_not_populate_cache(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100)")

        for _ in range(2):
            rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 1"))
            assert len(rows) == 3
            assert all(r.mutation_source.startswith('logstor-log:') for r in rows)

# Test that a logstor table with caching disabled never reports a cache source,
# not even for a key which was read.
def test_logstor_mutation_fragments_caching_disabled(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'"
                        " AND caching = {'enabled': 'false'}") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100)")
        assert cql.execute(f"SELECT v FROM {table} WHERE pk = 1").one().v == 100

        rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = 1"))
        assert len(rows) == 3
        assert all(r.mutation_source.startswith('logstor-log:') for r in rows)

def is_cached(cql, table, pk):
    return bool(list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = {pk} AND mutation_source = 'logstor-cache'")))

# Test that ALTER TABLE ... WITH caching = {'enabled': 'false'} takes effect at once.
def test_logstor_alter_caching_disable(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        cql.execute(f"ALTER TABLE {table} WITH caching = {{'enabled': 'false'}}")
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100)")
        assert cql.execute(f"SELECT v FROM {table} WHERE pk = 1").one().v == 100
        assert not is_cached(cql, table, 1)

# Test that ALTER TABLE ... WITH caching = {'enabled': 'true'} takes effect at once.
def test_logstor_alter_caching_enable(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'"
                        " AND caching = {'enabled': 'false'}") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100)")
        assert cql.execute(f"SELECT v FROM {table} WHERE pk = 1").one().v == 100
        assert not is_cached(cql, table, 1)
        cql.execute(f"ALTER TABLE {table} WITH caching = {{'enabled': 'true'}}")
        assert cql.execute(f"SELECT v FROM {table} WHERE pk = 1").one().v == 100
        assert is_cached(cql, table, 1)

# A write while caching is disabled must evict a partition cached before, so that a read after
# caching is enabled again does not return the old value.
def test_logstor_alter_caching_overwrite_while_disabled(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100)")
        assert cql.execute(f"SELECT v FROM {table} WHERE pk = 1").one().v == 100
        assert is_cached(cql, table, 1)
        cql.execute(f"ALTER TABLE {table} WITH caching = {{'enabled': 'false'}}")
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 200)")
        assert not is_cached(cql, table, 1)
        cql.execute(f"ALTER TABLE {table} WITH caching = {{'enabled': 'true'}}")
        assert cql.execute(f"SELECT v FROM {table} WHERE pk = 1").one().v == 200

# Test that an ALTER of another option keeps the cached partitions.
def test_logstor_alter_other_option_keeps_cache(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int",
                        " WITH storage_engine = 'logstor'") as table:
        cql.execute(f"INSERT INTO {table} (pk, v) VALUES (1, 100)")
        assert cql.execute(f"SELECT v FROM {table} WHERE pk = 1").one().v == 100
        assert is_cached(cql, table, 1)
        cql.execute(f"ALTER TABLE {table} WITH comment = 'new comment'")
        assert is_cached(cql, table, 1)
        assert cql.execute(f"SELECT v FROM {table} WHERE pk = 1").one().v == 100

# Test that the log source name identifies the segment holding the record, and
# is therefore shared by all the partitions stored in that segment - the way an
# sstable source is shared by the partitions of one sstable. A dump can be
# restricted to a single source, or to the log sources of all the partitions.
def test_logstor_mutation_fragments_source_restriction(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v text",
                        " WITH storage_engine = 'logstor'") as table:
        # 50KB values, 8 of them: bigger than a whole 128KB segment (the
        # default segment size), so they are spread across several segments,
        # and therefore several log sources.
        large_value = 'x' * (50 * 1024)
        for i in range(8):
            cql.execute(f"INSERT INTO {table} (pk, v) VALUES ({i}, '{i}-{large_value}')")

        # A write returns before the separator moves its record out of the
        # shared active segment, and the record's source name changes when it
        # moves. Flush the table, which flushes its separator buffers, so that no
        # record moves between the dump and the restricted queries below.
        nodetool.flush(cql, table)

        # Group the partitions by the log source holding them.
        pks_by_source = {}
        for row in cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table})"):
            assert row.mutation_source.startswith('logstor-log:')
            pks_by_source.setdefault(row.mutation_source, set()).add(row.pk)
        assert set().union(*pks_by_source.values()) == set(range(8))
        assert len(pks_by_source) > 1

        # Restricting the query to one source returns exactly the partitions
        # stored in it, with all their fragments.
        for source, pks in pks_by_source.items():
            rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE mutation_source = '{source}' ALLOW FILTERING"))
            assert {r.pk for r in rows} == pks
            assert len(rows) == 3 * len(pks)

        # A range over the source kind returns all the log sources.
        rows = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table})"
                                f" WHERE mutation_source > 'logstor-log' AND mutation_source < 'logstor-log;' ALLOW FILTERING"))
        assert len(rows) == 24

# Test large text values to verify segment switching in logstor.
def test_logstor_large_values(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v text",
                        " WITH storage_engine = 'logstor'") as table:
        # Create large values approximately 100KB
        large_value = 'x' * (100 * 1024)

        # Insert multiple large values
        for i in range(4):
            cql.execute(f"INSERT INTO {table} (pk, v) VALUES ({i}, '{i}-{large_value}')")

        # Verify all values are correctly stored and retrieved
        for i in range(4):
            row = cql.execute(f"SELECT pk, v FROM {table} WHERE pk = {i}").one()
            assert row.pk == i
            assert row.v == f"{i}-{large_value}"

# Test that the column_family API reports the partition count and the
# partition sizes of a logstor table. nodetool cfstats and nodetool
# tablehistograms read this API.
# The index of a logstor table has one entry for each key, so the count is
# exact at any time, without a flush and without a compaction. The test runs
# on one node, so the node holds all the keys of the table.
def test_logstor_partition_estimates(cql, test_keyspace):
    key_count = 100
    value_size = 1000
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v text",
                        " WITH storage_engine = 'logstor'") as table:
        def get_metric(name):
            return rest_api.get_column_family_metric(cql, name, table)

        # Returns the partition count of the table and its mean partition
        # size.
        def get_estimates():
            return (get_metric('estimated_row_count'), get_metric('mean_row_size'))

        # Returns the minimum and the maximum partition size of the table,
        # and the count of its partition size histogram.
        def get_size_range():
            histogram = get_metric('estimated_row_size_histogram')
            return (get_metric('min_row_size'), get_metric('max_row_size'), sum(histogram['buckets']))

        assert get_estimates() == (0, 0)
        assert get_size_range() == (0, 0, 0)

        insert = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
        for pk in range(key_count):
            cql.execute(insert, [pk, 'x' * value_size])

        count, mean_size = get_estimates()
        assert count == key_count
        # The size of a partition adds the size of its key and of its
        # metadata to the size of its value.
        assert value_size < mean_size < 2 * value_size
        # The histogram counts the sizes in buckets, so the minimum and the
        # maximum are the bounds of buckets, and the mean is between them.
        min_size, max_size, histogram_count = get_size_range()
        assert 0 < min_size <= mean_size <= max_size
        assert histogram_count == key_count

        # An overwrite replaces the index entry of its key, so the count does
        # not change. The new values are short, so the mean size drops.
        for pk in range(key_count // 2):
            cql.execute(insert, [pk, 'x'])
        count, mean_size_after_overwrites = get_estimates()
        assert count == key_count
        assert mean_size_after_overwrites < mean_size
        # The histogram moves each overwritten key to the smaller bucket of
        # its new size, so the minimum drops and the histogram still counts
        # each key once.
        min_size_after_overwrites, max_size_after_overwrites, histogram_count = get_size_range()
        assert min_size_after_overwrites < min_size
        assert min_size_after_overwrites <= mean_size_after_overwrites <= max_size_after_overwrites
        assert histogram_count == key_count

        cql.execute(f"TRUNCATE {table}")
        assert get_estimates() == (0, 0)
        assert get_size_range() == (0, 0, 0)
