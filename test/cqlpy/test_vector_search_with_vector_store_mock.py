# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

###############################################################################
# Tests for vector search (SELECT with ANN ordering).
#
# These tests use a mock vector store HTTP server to verify that Scylla
# correctly translates CQL queries with ANN ordering into HTTP requests
# for the vector store service and returns the expected results.
###############################################################################

from http import HTTPStatus
from itertools import combinations
import json
import time

import pytest
from cassandra.protocol import InvalidRequest
from cassandra.query import SimpleStatement

from .util import VECTOR_STORE_TIMEOUT, config_value_context, new_test_keyspace, new_test_table, unique_name
from .vector_store_mock import VectorStoreMock


def wait_for_vector_store_node_recovery(cql, table, vector_store_mock):
    vector_store_mock.set_next_status_response(200, '"SERVING"')
    vector_store_mock.set_next_ann_response(200, json.dumps({
        "primary_keys": {"pk1": [], "pk2": [], "ck1": [], "ck2": []},
        "similarity_scores": [],
    }))
    timeout_s = 10
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            cql.execute(
                f"SELECT pk1, pk2, ck1, ck2 FROM {table} WHERE pk1 IN (5, 6) ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 2")
            return
        except InvalidRequest:
            time.sleep(0.5)
    pytest.fail(
        "Timed out waiting for vector store node to recover after bootstrapping")


# Poll system.custom_indexes until a row matching the predicate appears,
# or the timeout elapses. Returns the matching row, or None on timeout.
def _wait_for_vector_store_index_row(cql, keyspace, index, predicate, timeout=30):
    deadline = time.monotonic() + timeout
    last_rows = []
    while time.monotonic() < deadline:
        rows = list(cql.execute(
            "SELECT * FROM system.custom_indexes "
            f"WHERE keyspace_name = '{keyspace}' AND index_name = '{index}'"))
        last_rows = rows
        for row in rows:
            if predicate(row):
                return row
        time.sleep(0.5)
    # Help debugging on failure by surfacing what was actually observed.
    print(f"last observed rows for {keyspace}.{index}: {last_rows}")
    return None


# Verify that partition key IN restriction is forwarded to the vector store.
def test_vector_search_ann_with_partition_key_in_restriction(cql, test_keyspace, vector_store_mock, skip_without_tablets):

    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(
            f"CREATE CUSTOM INDEX {index_name} ON {table}(embedding) USING 'vector_index'")
        cql.execute(
            f"INSERT INTO {table} (pk1, pk2, ck1, ck2, embedding) VALUES (5, 7, 9, 2, [0.1, 0.2, 0.3])")
        vector_store_mock.set_next_ann_response(200, json.dumps({"primary_keys": {
                                                "pk1": [5], "pk2": [7], "ck1": [9], "ck2": [2]}, "similarity_scores": [0.1]}))

        result = cql.execute(
            f"SELECT pk1, pk2, ck1, ck2 FROM {table} WHERE pk1 IN (5, 6) ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 2")

        # Assert CQL SELECT results are returned according to the vector store mock response.
        assert list(result) == [(5, 7, 9, 2)]

        # Assert Scylla sent the expected ANN request to the vector store mock.
        requests = vector_store_mock.ann_requests
        assert len(requests) == 1
        assert requests[0].path == f"/api/v1/indexes/{test_keyspace}/{index_name}/ann"
        assert json.loads(requests[0].body) == {
            "vector": [0.1, 0.2, 0.3],
            "limit": 2,
            "filter": {
                "restrictions": [{"type": "IN", "lhs": "pk1", "rhs": [5, 6]}],
                "allow_filtering": False,
            },
        }


# Verify that HTTP error responses from the vector store are propagated through CQL InvalidRequest.
def test_vector_search_cql_error_contains_http_error_description(cql, test_keyspace, vector_store_mock, skip_without_tablets):

    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(
            f"CREATE CUSTOM INDEX ON {table}(embedding) USING 'vector_index'")

        vector_store_mock.set_next_ann_response(HTTPStatus.NOT_FOUND, "index does not exist")

        with pytest.raises(InvalidRequest, match="404.*index does not exist"):
            cql.execute(
                f"SELECT * FROM {table} ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 5")


# Create a vector index with an additional filtering column.
# Because the local secondary index logic was used to determine the index target column,
# the implementation wrongly selects last column as the target(vectors) column, leading to
# an exception on the SELECT query:
#     ANN ordering by vector requires the column to be indexed using 'vector_index'.
# Reproduces SCYLLADB-635.
def test_vector_search_vector_index_with_additional_filtering_column(cql, test_keyspace, vector_store_mock, skip_without_tablets):

    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(
            f"CREATE CUSTOM INDEX ON {table}(embedding, ck1) USING 'vector_index'")

        cql.execute(
            f"SELECT * FROM {table} ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 5")


def test_vector_search_local_vector_index_create_and_query_do_not_fail(cql, test_keyspace, vector_store_mock, skip_without_tablets):

    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(
            f"CREATE CUSTOM INDEX ON {table}((pk1, pk2), embedding) USING 'vector_index'")

        cql.execute(
            f"SELECT * FROM {table} WHERE pk1 = 1 AND pk2 = 2 ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 5")


# Verify that a paging warning is emitted when page size is smaller than LIMIT.
def test_vector_search_paging_warning_when_page_size_smaller_than_limit(cql, test_keyspace, vector_store_mock, skip_without_tablets):

    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(
            f"CREATE CUSTOM INDEX ON {table}(embedding) USING 'vector_index'")

        result = cql.execute(SimpleStatement(
            f"SELECT * FROM {table} ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 100", fetch_size=5))

        warnings = result.response_future.warnings
        assert warnings
        assert len(warnings) == 1
        assert "Paging is not supported for Vector search queries. The entire result set has been returned." == warnings[0]


# Verify no paging warning is emitted when paging is disabled (fetch_size=0).
def test_vector_search_no_paging_warning_when_paging_disabled(cql, test_keyspace, vector_store_mock, skip_without_tablets):

    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(
            f"CREATE CUSTOM INDEX ON {table}(embedding) USING 'vector_index'")

        result = cql.execute(SimpleStatement(
            f"SELECT * FROM {table} ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 100", fetch_size=0))

        assert not result.response_future.warnings


# Verify no paging warning is emitted when LIMIT is less than page size.
def test_vector_search_no_paging_warning_when_limit_less_than_page_size(cql, test_keyspace, vector_store_mock, skip_without_tablets):

    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(
            f"CREATE CUSTOM INDEX ON {table}(embedding) USING 'vector_index'")

        result = cql.execute(SimpleStatement(
            f"SELECT * FROM {table} ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 5", fetch_size=100))

        assert not result.response_future.warnings

# Vector Search allows filtering on partition and clustering key columns in any combination.
# It also assumes responsibility for filtering, so post-filtering in the coordinator is not allowed:
# only selected columns are retrieved from the base table, and remaining columns are unavailable for filtering.
# 
# This test verifies all the combinations of partition key and clustering key columns filtering.
# It reproduces bugs from when post filtering was not disabled in general and the normal filtering logic was used.
# In that case some combinations triggered post-filtering, which failed or crashed (on primary key columns)
# due to missing columns in the SELECT result set.
#
# Reproduces SCYLLADB-2737 (all cases without pk1 or pk2)
def test_vector_search_ann_with_restricted_key_column_not_selected(cql, test_keyspace, vector_store_mock, skip_without_tablets):

    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, category int, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(
            f"CREATE CUSTOM INDEX {index_name} ON {table}(embedding) USING 'vector_index'")
        cql.execute(
            f"INSERT INTO {table} (pk1, pk2, ck1, ck2, category, embedding) VALUES (5, 7, 9, 1, 7, [0.1, 0.2, 0.3])")
        cql.execute(
            f"INSERT INTO {table} (pk1, pk2, ck1, ck2, category, embedding) VALUES (5, 7, 9, 2, 8, [0.1, 0.2, 0.3])")
        vector_store_mock.set_next_ann_response(200, json.dumps({
            "primary_keys": {"pk1": [5, 5], "pk2": [7, 7], "ck1": [9, 9], "ck2": [2, 1]},
            "similarity_scores": [0.2, 0.1],
        }))

        restriction_tokens = [
            "pk1 = 5",
            "pk2 = 7",
            "ck1 = 9",
            "ck2 IN (1, 2)",
        ]

        for size in range(1, len(restriction_tokens) + 1):
            for subset in combinations(restriction_tokens, size):
                where_clause = " AND ".join(subset)
                print(f"Testing ANN query with restrictions: {where_clause}")
                result = cql.execute(
                    f"SELECT category FROM {table} WHERE {where_clause} ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 2")

                assert list(result) == [(8,), (7,)]


# Regression test: a map subscript restriction in a vector ANN query
# (e.g. WHERE metadata_s['source'] = 'docs') was silently dropped by
# binary_operator_to_prepared instead of raising an error, causing the
# vector store to receive a request with no filter and return results
# that violated the predicate.
def test_vector_search_map_subscript_restriction_raises_error(cql, test_keyspace, vector_store_mock, skip_without_tablets):
    schema = "pk text, metadata_s map<text, text>, embedding vector<float, 3>, PRIMARY KEY (pk)"

    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(embedding) USING 'vector_index'")

        with pytest.raises(InvalidRequest, match="Unsupported restriction"):
            cql.execute(
                f"SELECT pk FROM {table}"
                " WHERE metadata_s['source'] = 'docs'"
                " ORDER BY embedding ANN OF [1.0, 0.0, 0.0]"
                " LIMIT 10 ALLOW FILTERING"
            )


# Reproduces SCYLLADB-3209: the vector store embeds the reason directly in the 503 body:
#
# {"reason":"NODE_BOOTSTRAPPING"} - the node has not finished its startup sequence and is
# not yet ready to serve any traffic. Scylla must treat this as a node-level outage: mark
# the node down (so future requests are not routed there) and report a service unavailable
# error if no other nodes are available to failover.
def test_vector_search_503_from_ann_when_vector_store_is_bootstrapping(cql, test_keyspace, vector_store_mock, skip_without_tablets):

    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(
            f"CREATE CUSTOM INDEX ON {table}(embedding) USING 'vector_index'")

        vector_store_mock.set_next_ann_response(
            HTTPStatus.SERVICE_UNAVAILABLE, '{"reason":"NODE_BOOTSTRAPPING"}')
        cql.execute(
            f"INSERT INTO {table} (pk1, pk2, ck1, ck2, embedding) VALUES (5, 7, 9, 2, [0.1, 0.2, 0.3])")

        try:
            with pytest.raises(InvalidRequest, match="Vector Store service is unavailable"):
                cql.execute(
                    f"SELECT pk1, pk2, ck1, ck2 FROM {table} WHERE pk1 IN (5, 6) ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 2")
        finally:
            # Restore the node to a healthy state so subsequent tests are not affected
            # by the node-down state left behind by this test.
            wait_for_vector_store_node_recovery(cql, table, vector_store_mock)


# Reproduces SCYLLADB-3209 (complement to the BOOTSTRAPPING case above): when /ann returns
# HTTP 503 with {"reason":"INDEX_BUILDING","message":...} the node itself is healthy - the 503
# signals an index-specific condition: index is still being built after creation.
# Scylla must NOT mark the node as down; instead it should forward the "message" field from the
# 503 body to the CQL caller as an InvalidRequest error.
def test_vector_search_503_from_ann_when_vector_store_is_serving(cql, test_keyspace, vector_store_mock, skip_without_tablets):

    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(
            f"CREATE CUSTOM INDEX ON {table}(embedding) USING 'vector_index'")
        cql.execute(
            f"INSERT INTO {table} (pk1, pk2, ck1, ck2, embedding) VALUES (5, 7, 9, 2, [0.1, 0.2, 0.3])")

        vector_store_mock.set_next_ann_response(
            HTTPStatus.SERVICE_UNAVAILABLE,
            '{"reason":"INDEX_BUILDING","message":"Index is not available yet as it is still being constructed, progress: 33.333%"}')
        with pytest.raises(InvalidRequest, match="index is still building.*still being constructed"):
            cql.execute(
                f"SELECT pk1, pk2, ck1, ck2 FROM {table} WHERE pk1 IN (5, 6) ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 2")


# The system.custom_indexes virtual table reports, per vector store node,
# the state of each vector index. For a serving index the row exposes the index
# state, build progress, size and the index options as stored in the schema.
def test_custom_indexes_serving(cql, test_keyspace, vector_store_mock, skip_without_tablets):
    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(
            f"CREATE CUSTOM INDEX {index_name} ON {table}(embedding) "
            "USING 'vector_index' WITH OPTIONS = {'similarity_function': 'cosine'}")
        vector_store_mock.set_index_status(test_keyspace, index_name, "SERVING", 123, 100.0)

        row = _wait_for_vector_store_index_row(
            cql, test_keyspace, index_name,
            lambda r: r.node_status == 'up' and r.index_state == 'SERVING')
        assert row is not None
        assert row.role == 'primary'
        assert row.index_type == 'vector'
        assert row.node_status == 'up'
        assert row.index_state == 'SERVING'
        assert row.build_progress == 100.0
        assert row.size == 123
        assert row.options['similarity_function'] == 'cosine'
        assert row.options['class_name'] == 'vector_index'


# While the index is still being built, the table reports the BOOTSTRAPPING
# state together with the partial build progress reported by the vector store.
def test_custom_indexes_building_stage(cql, test_keyspace, vector_store_mock, skip_without_tablets):
    schema = "pk1 tinyint, pk2 tinyint, ck1 tinyint, ck2 tinyint, embedding vector<float, 3>, PRIMARY KEY ((pk1, pk2), ck1, ck2)"

    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(
            f"CREATE CUSTOM INDEX {index_name} ON {table}(embedding) USING 'vector_index'")
        # Simulate a paused/in-progress backfill scan: the index is bootstrapping
        # and only 42% of the initial table scan has completed.
        vector_store_mock.set_index_status(test_keyspace, index_name, "BOOTSTRAPPING", 42, 42.0)

        row = _wait_for_vector_store_index_row(
            cql, test_keyspace, index_name,
            lambda r: r.node_status == 'up' and r.index_state == 'BOOTSTRAPPING')
        assert row is not None
        assert row.index_state == 'BOOTSTRAPPING'
        assert row.build_progress == 42.0
        assert row.size == 42


# Fulltext indexes are served by the same external search service and are
# reported in system.custom_indexes alongside vector indexes.
def test_custom_indexes_fulltext(cql, test_keyspace, vector_store_mock, skip_without_tablets):
    schema = "pk text, content text, PRIMARY KEY (pk)"

    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(
            f"CREATE CUSTOM INDEX {index_name} ON {table}(content) USING 'fulltext_index'")
        vector_store_mock.set_index_status(test_keyspace, index_name, "SERVING", 7, 100.0)

        row = _wait_for_vector_store_index_row(
            cql, test_keyspace, index_name,
            lambda r: r.node_status == 'up' and r.index_state == 'SERVING')
        assert row is not None
        assert row.index_type == 'fulltext'
        assert row.size == 7
        assert row.options['class_name'] == 'fulltext_index'


# Indexes of different types, in different states and in different keyspaces
# are reported side by side, each in its own keyspace's partition and with its
# own state.
def test_custom_indexes_several_keyspaces(cql, test_keyspace, this_dc, vector_store_mock, skip_without_tablets):
    ks_opts = f"WITH REPLICATION = {{ 'class' : 'NetworkTopologyStrategy', '{this_dc}' : 1 }}"
    with new_test_keyspace(cql, ks_opts) as other_keyspace, \
            new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, embedding vector<float, 3>") as vector_table, \
            new_test_table(cql, other_keyspace, "pk text PRIMARY KEY, content text") as fulltext_table:
        vector_index = unique_name()
        fulltext_index = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {vector_index} ON {vector_table}(embedding) USING 'vector_index'")
        cql.execute(f"CREATE CUSTOM INDEX {fulltext_index} ON {fulltext_table}(content) USING 'fulltext_index'")
        vector_store_mock.set_index_status(test_keyspace, vector_index, "SERVING", 10, 100.0)
        vector_store_mock.set_index_status(other_keyspace, fulltext_index, "BOOTSTRAPPING", 3, 30.0)

        vector_row = _wait_for_vector_store_index_row(
            cql, test_keyspace, vector_index,
            lambda r: r.node_status == 'up' and r.index_state == 'SERVING')
        assert vector_row is not None
        assert vector_row.index_type == 'vector'
        assert vector_row.build_progress == 100.0
        assert vector_row.size == 10

        fulltext_row = _wait_for_vector_store_index_row(
            cql, other_keyspace, fulltext_index,
            lambda r: r.node_status == 'up' and r.index_state == 'BOOTSTRAPPING')
        assert fulltext_row is not None
        assert fulltext_row.index_type == 'fulltext'
        assert fulltext_row.build_progress == 30.0
        assert fulltext_row.size == 3

        # Each keyspace's partition holds only its own index.
        for keyspace, index in [(test_keyspace, vector_index), (other_keyspace, fulltext_index)]:
            rows = list(cql.execute(f"SELECT index_name FROM system.custom_indexes WHERE keyspace_name = '{keyspace}'"))
            assert [r.index_name for r in rows] == [index]


# Validates fix for VECTOR-179: a vector search with tracing enabled
# used to crash Scylla instead of returning an error.
def test_vector_search_when_tracing_is_enabled(cql, test_keyspace, vector_store_mock, scylla_only, skip_without_tablets):
    schema = "p int primary key, v vector<float, 3>"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")
        vector_store_mock.set_next_ann_response(200, json.dumps({"primary_keys": {"p": []}, "similarity_scores": []}))
        cql.execute(
            f"SELECT * FROM {table} ORDER BY v ANN OF [0.2,0.3,0.4] LIMIT 1",
            trace=True,
        )


# Reproduces SCYLLADB-7067: now() in the restrictions of a prepared vector
# search must be evaluated on each execution, not once when the statement
# is prepared.
@pytest.mark.parametrize("prepared", [True, False])
def test_vector_search_now_is_evaluated_per_execution(cql, test_keyspace, vector_store_mock, skip_without_tablets, prepared):
    schema = "p int, c timeuuid, v vector<float, 3>, PRIMARY KEY (p, c)"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")
        query = f"SELECT p FROM {table} WHERE p = 1 AND c < now() ORDER BY v ANN OF [0.1, 0.2, 0.3] LIMIT 1"
        stmt = cql.prepare(query) if prepared else SimpleStatement(query)

        def sent_now():
            vector_store_mock.set_next_ann_response(200, json.dumps({"primary_keys": {"p": [], "c": []}, "similarity_scores": []}))
            cql.execute(stmt)
            return json.loads(vector_store_mock.ann_requests[-1].body)["filter"]["restrictions"][-1]["rhs"]

        first = sent_now()
        assert sent_now() != first


# Reproduces VECTOR-1217: the index is still being built on the primary vector store node,
# but the secondary node already serves it. Scylla must send the query to the secondary node
# instead of returning the 503 to the client.
def test_vector_search_ann_falls_back_to_secondary_node_when_index_is_building(cql, test_keyspace, vector_store_mock, skip_without_tablets):
    host = cql.hosts[0].endpoint.address
    primary = vector_store_mock
    secondary = VectorStoreMock()
    secondary.start(host)
    try:
        with new_test_table(cql, test_keyspace, "p int primary key, v vector<float, 3>") as table, \
                config_value_context(cql, "vector_store_secondary_uri", f"http://{host}:{secondary.port}"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")
            cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, [0.1, 0.2, 0.3])")
            primary.set_next_ann_response(
                HTTPStatus.SERVICE_UNAVAILABLE,
                '{"reason":"INDEX_BUILDING","message":"Index is not available yet as it is still being constructed, progress: 33.333%"}')
            secondary.set_next_ann_response(200, json.dumps({"primary_keys": {"p": [1]}, "similarity_scores": [0.5]}))

            rows = list(cql.execute(f"SELECT p FROM {table} ORDER BY v ANN OF [0.1, 0.2, 0.3] LIMIT 1"))

            # The primary node was asked.
            assert len(primary.ann_requests) == 1
            # The secondary node answers the query.
            assert [r.p for r in rows] == [1]
    finally:
        secondary.stop()


# The index is still being built on the primary vector store node and the secondary node
# cannot serve the query either (it does not know the index yet). Scylla must return
# the primary's "still building" error, not the secondary's 404.
def test_vector_search_ann_returns_index_building_error_when_secondary_node_fails(cql, test_keyspace, vector_store_mock, skip_without_tablets):
    host = cql.hosts[0].endpoint.address
    primary = vector_store_mock
    secondary = VectorStoreMock()
    secondary.start(host)
    try:
        with new_test_table(cql, test_keyspace, "p int primary key, v vector<float, 3>") as table, \
                config_value_context(cql, "vector_store_secondary_uri", f"http://{host}:{secondary.port}"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")
            primary.set_next_ann_response(
                HTTPStatus.SERVICE_UNAVAILABLE,
                '{"reason":"INDEX_BUILDING","message":"Index is not available yet as it is still being constructed, progress: 33.333%"}')
            secondary.set_next_ann_response(HTTPStatus.NOT_FOUND, "index does not exist")

            with pytest.raises(InvalidRequest, match="index is still building.*still being constructed"):
                cql.execute(f"SELECT p FROM {table} ORDER BY v ANN OF [0.1, 0.2, 0.3] LIMIT 1")
    finally:
        secondary.stop()


# The index is still being built on one primary vector store node, but another primary
# node already serves it. Scylla must send the query to the other node instead of
# returning the 503 to the client.
def test_vector_search_ann_falls_back_to_next_primary_node_when_index_is_building(cql, test_keyspace, vector_store_mock, skip_without_tablets):
    host = cql.hosts[0].endpoint.address
    building = vector_store_mock
    serving = VectorStoreMock()
    serving.start(host)
    try:
        with new_test_table(cql, test_keyspace, "p int primary key, v vector<float, 3>") as table, \
                config_value_context(cql, "vector_store_primary_uri", f"http://{host}:{building.port},http://{host}:{serving.port}"):
            cql.execute(f"CREATE CUSTOM INDEX ON {table}(v) USING 'vector_index'")
            cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, [0.1, 0.2, 0.3])")
            building.set_next_ann_response(
                HTTPStatus.SERVICE_UNAVAILABLE,
                '{"reason":"INDEX_BUILDING","message":"Index is not available yet as it is still being constructed, progress: 33.333%"}')
            serving.set_next_ann_response(200, json.dumps({"primary_keys": {"p": [1]}, "similarity_scores": [0.5]}))

            # The load balancer picks nodes in random order, so query until the building node is asked.
            deadline = time.monotonic() + VECTOR_STORE_TIMEOUT
            while not building.ann_requests and time.monotonic() < deadline:
                rows = list(cql.execute(f"SELECT p FROM {table} ORDER BY v ANN OF [0.1, 0.2, 0.3] LIMIT 1"))

            # The building node was asked.
            assert building.ann_requests
            # The serving node answers the query.
            assert [r.p for r in rows] == [1]
    finally:
        serving.stop()
