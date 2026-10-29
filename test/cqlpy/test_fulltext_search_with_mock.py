# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

###############################################################################
# Tests for full-text search (FTS) query execution.
#
# These tests use the shared Vector Store mock from vector_store_mock.py to
# verify that Scylla correctly translates CQL queries with BM25 ordering into
# HTTP POST requests to the `/bm25` endpoint of the Vector Store service,
# and returns results in BM25 rank order.
###############################################################################

import json
import re

import pytest
from cassandra.protocol import InvalidRequest
from test.pylib.skip_types import skip_env
from cassandra.query import SimpleStatement
from http import HTTPStatus

from .util import new_function, new_test_table, unique_name

NUM_ROWS = 5
RESPONSE_PK_REVERSED = list(reversed(range(NUM_ROWS)))


def bm25_response(ids, scores=None):
    if scores is None:
        scores = [1.0 / (i + 1) for i in range(len(ids))]
    return json.dumps({"primary_keys": {"id": ids}, "scores": scores})


def highlight_response(fragments):
    """A `/highlight` reply. Entries are positional and may be None, meaning no fragment for that document."""
    return json.dumps({"highlights": fragments})


@pytest.fixture(scope="module", autouse=True)
def all_tests_are_tablets_and_scylla_only(scylla_only, has_tablets):
    if not has_tablets:
        skip_env("Full-Text Search needs tablets enabled")


@pytest.fixture(scope="module")
def fts_table(cql, test_keyspace):
    table = test_keyspace + "." + unique_name()
    idx = unique_name()
    cql.execute(f"CREATE TABLE {table} (id int primary key, content text)")
    cql.execute(f"CREATE CUSTOM INDEX {idx} ON {table}(content) USING 'fulltext_index'")
    for i in range(NUM_ROWS):
        cql.execute(f"INSERT INTO {table} (id, content) VALUES ({i}, 'hello')")
    yield table, idx
    cql.execute(f"DROP TABLE {table}")


@pytest.fixture(scope="function")
def fts_setup_with_mock(fts_table, vector_store_mock):
    table, idx = fts_table
    vector_store_mock.set_next_bm25_response(200, bm25_response(RESPONSE_PK_REVERSED))
    return table, idx


def test_fts_basic_query_executes(cql, fts_setup_with_mock):
    """A basic BM25 query with a string literal should execute end-to-end against the vector store, returning rows in BM25 rank order."""
    table, _ = fts_setup_with_mock

    rows = list(cql.execute(f"SELECT id FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}"))
    assert [r.id for r in rows] == RESPONSE_PK_REVERSED


def test_bm25_score_alone_orders_by_the_index(cql, fts_setup_with_mock):
    """ORDER BY BM25_SCORE() alone means the index's own order, as ORDER BY BM25() does."""
    table, _ = fts_setup_with_mock

    rows = cql.execute(f"SELECT id FROM {table} WHERE BM25(content, 'hello') > 0 "
                       f"ORDER BY BM25_SCORE(content, 'hello') LIMIT {NUM_ROWS}")
    assert [r.id for r in rows] == RESPONSE_PK_REVERSED


def test_bm25_rank_cannot_order_rows(cql, fts_table):
    """A rank called directly is an int, not something ORDER BY can sort by."""
    table, _ = fts_table
    with pytest.raises(InvalidRequest, match=r"BM25_RANK\(\) cannot be used as a scoring function in ORDER BY"):
        cql.prepare(f"SELECT id FROM {table} WHERE BM25(content, 'hello') > 0 "
                    f"ORDER BY BM25_RANK(content, 'hello') LIMIT {NUM_ROWS}")


def test_bm25_rank_orders_rows_through_a_function(cql, fts_setup_with_mock):
    """Only a bare rank is rejected. A function of ranks is a score like any other, sorted highest
    first, so it is the function that decides the order: 1 / rank gives the index's own, and the
    rank itself the reverse."""
    table, _ = fts_setup_with_mock
    keyspace = table.split(".")[0]
    for expression, expected in [("1 / r", RESPONSE_PK_REVERSED), ("r", list(reversed(RESPONSE_PK_REVERSED)))]:
        body = f"(r int) RETURNS NULL ON NULL INPUT RETURNS float LANGUAGE lua AS 'return {expression}'"
        with new_function(cql, keyspace, body) as f:
            rows = cql.execute(f"SELECT id FROM {table} WHERE BM25(content, 'hello') > 0 "
                               f"ORDER BY {keyspace}.{f}(BM25_RANK(content, 'hello')) LIMIT {NUM_ROWS}")
            assert [r.id for r in rows] == expected


def test_fts_bind_markers_execute(cql, fts_setup_with_mock):
    """A BM25 query with bind markers (?) should execute end-to-end against the vector store."""
    table, _ = fts_setup_with_mock

    stmt = cql.prepare(f"SELECT id FROM {table} WHERE BM25(content, ?) > 0 ORDER BY BM25(content, ?) LIMIT {NUM_ROWS}")
    rows = list(cql.execute(stmt, ["hello", "hello"]))
    assert [r.id for r in rows] == RESPONSE_PK_REVERSED


def test_bm25_mixed_constant_and_bind_marker_search_term(cql, fts_setup_with_mock):
    """Both WHERE and ORDER BY must use the same search term, even if that term is a bind marker."""
    table, _ = fts_setup_with_mock

    stmt = cql.prepare(f"SELECT * FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, ?) LIMIT {NUM_ROWS}")
    with pytest.raises(InvalidRequest, match="the search term differs"):
        cql.execute(stmt, ['world'])
    cql.execute(stmt, ['hello'])

    stmt = cql.prepare(f"SELECT * FROM {table} WHERE BM25(content, ?) > 0 ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}")
    with pytest.raises(InvalidRequest, match="the search term differs"):
        cql.execute(stmt, ['world'])
    cql.execute(stmt, ['hello'])


def test_bm25_two_bind_markers_search_term(cql, fts_setup_with_mock):
    """Both WHERE and ORDER BY must use the same search term, even if both are bind markers."""
    table, _ = fts_setup_with_mock

    stmt = cql.prepare(f"SELECT * FROM {table} WHERE BM25(content, ?) > 0 ORDER BY BM25(content, ?) LIMIT {NUM_ROWS}")
    with pytest.raises(InvalidRequest, match=re.escape("BM25() in WHERE must match a BM25 search in ORDER BY, with the same column and search term; the search term differs")):
        cql.execute(stmt, ['hello', 'world'])
    cql.execute(stmt, ['hello', 'hello'])


def test_bm25_named_bind_markers_search_term(cql, fts_setup_with_mock):
    """BM25 query with named bind markers (:name) should execute."""
    table, _ = fts_setup_with_mock

    stmt = cql.prepare(f"SELECT id FROM {table} WHERE BM25(content, :term) > 0 ORDER BY BM25(content, :term) LIMIT {NUM_ROWS}")
    rows = list(cql.execute(stmt, {"term": "hello"}))
    assert [r.id for r in rows] == RESPONSE_PK_REVERSED


def test_fts_request_sent_to_correct_endpoint(cql, test_keyspace, vector_store_mock, fts_setup_with_mock):
    """Scylla must POST to /api/v1/indexes/<ks>/<idx>/bm25 with the query term and limit."""
    table, idx = fts_setup_with_mock

    cql.execute(
        f"SELECT id FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT 67")

    reqs = vector_store_mock.bm25_requests
    assert len(reqs) == 1
    assert reqs[0].path == f"/api/v1/indexes/{test_keyspace}/{idx}/bm25"
    body = json.loads(reqs[0].body)
    assert body["query"] == "hello"
    assert body["limit"] == 67


def test_fts_limit_returns_correct_number_of_rows(cql, fts_table, vector_store_mock):
    """A BM25 query with LIMIT N should return exactly N rows when the index returns exactly N keys."""
    table, _ = fts_table
    limit = 3
    ids = list(reversed(range(limit)))
    vector_store_mock.set_next_bm25_response(200, bm25_response(ids))

    rows = list(cql.execute(f"SELECT id FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {limit}"))
    assert len(rows) == limit
    assert [r.id for r in rows] == ids


def test_fts_http_error_propagated_as_invalid_request(cql, vector_store_mock, fts_setup_with_mock):
    """An HTTP error from the vector store must be surfaced as an InvalidRequest."""
    table, _ = fts_setup_with_mock
    vector_store_mock.set_next_bm25_response(HTTPStatus.NOT_FOUND, "index does not exist")

    with pytest.raises(InvalidRequest, match="404.*index does not exist"):
        cql.execute(f"SELECT id FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}")


def test_fts_limit_exceeds_max_raises_error(cql, fts_setup_with_mock):
    """A LIMIT exceeding max_query_limit (1000) must be rejected."""
    table, _ = fts_setup_with_mock

    with pytest.raises(InvalidRequest, match="1000"):
        cql.execute(f"SELECT id FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT 1001")


def test_fts_paging_warning_emitted(cql, fts_setup_with_mock):
    """A paging warning should be emitted when page_size < LIMIT."""
    table, _ = fts_setup_with_mock

    result = cql.execute(
        SimpleStatement(f"SELECT id FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT 100",
        fetch_size=5))

    warnings = result.response_future.warnings
    assert warnings
    assert any("Paging is not supported" in w for w in warnings)


def test_fts_with_clustering_key_returns_rows_in_bm25_order(cql, test_keyspace, vector_store_mock):
    """FTS on a table with clustering keys must also preserve BM25 ordering."""
    schema = "p int, c int, content text, PRIMARY KEY (p, c)"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(content) USING 'fulltext_index'")
        for p, c in [(1, 10), (1, 20), (2, 30)]:
            cql.execute(f"INSERT INTO {table} (p, c, content) VALUES ({p}, {c}, 'hello')")

        # Return (2, 30) first, then (1, 10).
        vector_store_mock.set_next_bm25_response(200, json.dumps({
            "primary_keys": {"p": [2, 1], "c": [30, 10]},
            "scores": [0.9, 0.5],
        }))

        rows = list(cql.execute(f"SELECT p, c FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT 2"))
        assert [(r.p, r.c) for r in rows] == [(2, 30), (1, 10)]


# Verifies a temporary behaviour: once SCYLLADB-5693 is fixed, a BM25 query
# restricted to a partition will search a local full-text index instead.
def test_fts_local_index_is_not_used(cql, test_keyspace, vector_store_mock):
    """A BM25 query does not use a local full-text index, because Vector Store cannot search one yet."""
    schema = "p int, c int, content text, PRIMARY KEY (p, c)"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((p, c), content) USING 'fulltext_index'")
        with pytest.raises(InvalidRequest, match="No fulltext index found for full-text search query"):
            cql.execute(f"SELECT p, c FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT 1")
        assert len(vector_store_mock.bm25_requests) == 0


@pytest.mark.xfail(reason="SCYLLADB-5693")
def test_fts_local_index_is_used(cql, test_keyspace, vector_store_mock):
    """A BM25 query restricted to a partition searches a local full-text index in Vector Store."""
    schema = "p int, c int, content text, PRIMARY KEY (p, c)"
    with new_test_table(cql, test_keyspace, schema) as table:
        index_name = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {index_name} ON {table}((p), content) USING 'fulltext_index'")
        cql.execute(f"INSERT INTO {table} (p, c, content) VALUES (1, 10, 'hello')")
        vector_store_mock.set_next_bm25_response(200, json.dumps({
            "primary_keys": {"p": [1], "c": [10]},
            "scores": [0.5],
        }))

        rows = list(cql.execute(f"SELECT p, c FROM {table} WHERE p = 1 AND BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT 1"))
        assert [(r.p, r.c) for r in rows] == [(1, 10)]
        reqs = vector_store_mock.bm25_requests
        assert len(reqs) == 1
        assert reqs[0].path == f"/api/v1/indexes/{test_keyspace}/{index_name}/bm25"


def test_fts_global_index_used_next_to_local_index(cql, test_keyspace, vector_store_mock):
    """A BM25 query uses the global full-text index when a local one is on the same column."""
    schema = "p int, c int, content text, PRIMARY KEY (p, c)"
    with new_test_table(cql, test_keyspace, schema) as table:
        local_idx = unique_name()
        global_idx = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {local_idx} ON {table}((p, c), content) USING 'fulltext_index'")
        cql.execute(f"CREATE CUSTOM INDEX {global_idx} ON {table}(content) USING 'fulltext_index'")
        cql.execute(f"INSERT INTO {table} (p, c, content) VALUES (1, 10, 'hello')")
        vector_store_mock.set_next_bm25_response(200, json.dumps({
            "primary_keys": {"p": [1], "c": [10]},
            "scores": [0.5],
        }))

        rows = list(cql.execute(f"SELECT p, c FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT 1"))
        assert [(r.p, r.c) for r in rows] == [(1, 10)]
        reqs = vector_store_mock.bm25_requests
        assert len(reqs) == 1
        assert reqs[0].path == f"/api/v1/indexes/{test_keyspace}/{global_idx}/bm25"


@pytest.fixture(scope="module")
def filter_table(cql, test_keyspace):
    schema = ("p int, c1 int, c2 int, r int, t text, l list<int>, m map<text, text>, global text, local text, "
              "PRIMARY KEY (p, c1, c2)")
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(global) USING 'fulltext_index'")
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((p, c1), local) USING 'fulltext_index'")
        yield table


def key_response():
    return json.dumps({"primary_keys": {"p": [1], "c1": [10], "c2": [20]}, "scores": [0.5]})


def restriction(type, lhs, rhs):
    return {"type": type, "lhs": lhs, "rhs": rhs}


def eq(column, value):
    return restriction("==", column, value)


def bm25_filter(cql, table, vector_store_mock, where, suffix="", *, column):
    """Runs a BM25 query on the column with the given WHERE restrictions and returns the filter sent with it (None if none)."""
    vector_store_mock.set_next_bm25_response(200, key_response())
    restrictions = f"{where} AND " if where else ""
    cql.execute(f"SELECT p FROM {table} WHERE {restrictions}BM25({column}, 'hello') > 0 "
                f"ORDER BY BM25({column}, 'hello') LIMIT 1{suffix}")
    return json.loads(vector_store_mock.bm25_requests[-1].body).get("filter")


@pytest.mark.xfail(reason="SCYLLADB-5693")
def test_fts_local_index_restrictions_are_sent(cql, test_keyspace, vector_store_mock):
    """The restrictions of a query on a local full-text index are sent to the index."""
    schema = "p int, c int, content text, PRIMARY KEY (p, c)"
    with new_test_table(cql, test_keyspace, schema) as table:
        idx = unique_name()
        cql.execute(f"CREATE CUSTOM INDEX {idx} ON {table}((p, c), content) USING 'fulltext_index'")
        cql.execute(f"INSERT INTO {table} (p, c, content) VALUES (1, 10, 'hello')")
        vector_store_mock.set_next_bm25_response(200, json.dumps({
            "primary_keys": {"p": [1], "c": [10]},
            "scores": [0.5],
        }))

        rows = list(cql.execute(f"SELECT p, c FROM {table} WHERE p = 1 AND c = 10 AND BM25(content, 'hello') > 0 "
                                f"ORDER BY BM25(content, 'hello') LIMIT 2"))
        assert [(r.p, r.c) for r in rows] == [(1, 10)]

        reqs = vector_store_mock.bm25_requests
        assert len(reqs) == 1
        assert reqs[0].path == f"/api/v1/indexes/{test_keyspace}/{idx}/bm25"
        assert json.loads(reqs[0].body) == {
            "query": "hello",
            "limit": 2,
            "filter": {
                "restrictions": [
                    {"type": "==", "lhs": "p", "rhs": 1},
                    {"type": "==", "lhs": "c", "rhs": 10},
                ],
                "allow_filtering": False,
            },
        }


@pytest.mark.parametrize("column", ["global", pytest.param("local", marks=pytest.mark.xfail(reason="SCYLLADB-5693"))])
def test_fts_restrictions_are_sent(cql, filter_table, vector_store_mock, column):
    """Each kind of restriction a BM25 query can carry is sent to the index, global or local; the index decides whether it can apply it."""
    cases = [
        # The partition key.
        ("p = 1", [eq("p", 1)]),
        ("p IN (1, 2)", [restriction("IN", "p", [1, 2])]),
        ("p < 1", [restriction("<", "p", 1)]),
        ("p <= 1", [restriction("<=", "p", 1)]),
        ("p > 1", [restriction(">", "p", 1)]),
        ("p >= 1", [restriction(">=", "p", 1)]),
        # A clustering column, with or without the partition.
        ("c1 = 10", [eq("c1", 10)]),
        ("p = 1 AND c1 = 10", [eq("p", 1), eq("c1", 10)]),
        ("p = 1 AND c1 IN (10, 20)", [eq("p", 1), restriction("IN", "c1", [10, 20])]),
        ("p = 1 AND c1 < 10", [eq("p", 1), restriction("<", "c1", 10)]),
        ("p = 1 AND c1 <= 10", [eq("p", 1), restriction("<=", "c1", 10)]),
        ("p = 1 AND c1 > 10", [eq("p", 1), restriction(">", "c1", 10)]),
        ("p = 1 AND c1 >= 10", [eq("p", 1), restriction(">=", "c1", 10)]),
        # Several clustering columns as one tuple.
        ("p = 1 AND (c1, c2) = (10, 20)", [eq("p", 1), restriction("()==()", ["c1", "c2"], [10, 20])]),
        ("p = 1 AND (c1, c2) IN ((10, 20), (30, 40))", [eq("p", 1), restriction("()IN()", ["c1", "c2"], [[10, 20], [30, 40]])]),
        ("p = 1 AND (c1, c2) < (10, 20)", [eq("p", 1), restriction("()<()", ["c1", "c2"], [10, 20])]),
        ("p = 1 AND (c1, c2) <= (10, 20)", [eq("p", 1), restriction("()<=()", ["c1", "c2"], [10, 20])]),
        ("p = 1 AND (c1, c2) > (10, 20)", [eq("p", 1), restriction("()>()", ["c1", "c2"], [10, 20])]),
        ("p = 1 AND (c1, c2) >= (10, 20)", [eq("p", 1), restriction("()>=()", ["c1", "c2"], [10, 20])]),
        # Regular columns.
        ("r = 2", [eq("r", 2)]),
        ("r IN (2, 3)", [restriction("IN", "r", [2, 3])]),
        ("r < 2", [restriction("<", "r", 2)]),
        ("r <= 2", [restriction("<=", "r", 2)]),
        ("r > 2", [restriction(">", "r", 2)]),
        ("r >= 2", [restriction(">=", "r", 2)]),
        ("r > 2 AND r < 5", [restriction(">", "r", 2), restriction("<", "r", 5)]),
        ("t = 'x'", [eq("t", "x")]),
        # Every kind together.
        ("p = 1 AND c1 > 10 AND r = 2", [eq("p", 1), restriction(">", "c1", 10), eq("r", 2)]),
    ]
    for where, restrictions in cases:
        assert bm25_filter(cql, filter_table, vector_store_mock, where, column=column) == \
            {"restrictions": restrictions, "allow_filtering": False}, where


@pytest.mark.parametrize("column", ["global", pytest.param("local", marks=pytest.mark.xfail(reason="SCYLLADB-5693"))])
def test_fts_no_restrictions_send_no_filter(cql, filter_table, vector_store_mock, column):
    """A BM25 query with no other restrictions sends no filter, unless it allows filtering."""
    table = filter_table
    assert bm25_filter(cql, table, vector_store_mock, "", column=column) is None
    assert bm25_filter(cql, table, vector_store_mock, "", " ALLOW FILTERING", column=column) == {"restrictions": [], "allow_filtering": True}


@pytest.mark.parametrize("column", ["global", pytest.param("local", marks=pytest.mark.xfail(reason="SCYLLADB-5693"))])
def test_fts_allow_filtering_is_sent(cql, filter_table, vector_store_mock, column):
    """ALLOW FILTERING is sent with the restrictions."""
    table = filter_table
    assert bm25_filter(cql, table, vector_store_mock, "p = 1 AND r > 2", " ALLOW FILTERING", column=column) == {
        "restrictions": [eq("p", 1), restriction(">", "r", 2)],
        "allow_filtering": True,
    }


@pytest.mark.parametrize("column", ["global", pytest.param("local", marks=pytest.mark.xfail(reason="SCYLLADB-5693"))])
def test_fts_restrictions_from_bind_markers(cql, filter_table, vector_store_mock, column):
    """Bind markers in the restrictions are sent with the values of each execution."""
    table = filter_table
    stmt = cql.prepare(f"SELECT p FROM {table} WHERE p = ? AND (c1, c2) > (?, ?) AND r IN ? AND t = ? "
                       f"AND BM25({column}, ?) > 0 ORDER BY BM25({column}, ?) LIMIT 1")
    vector_store_mock.set_next_bm25_response(200, key_response())
    for p, c1, c2, rs, t in [(1, 10, 20, [2, 3], "x"), (2, 30, 40, [4], "y")]:
        cql.execute(stmt, [p, c1, c2, rs, t, "hello", "hello"])

    assert [json.loads(r.body)["filter"]["restrictions"] for r in vector_store_mock.bm25_requests] == [
        [eq("p", 1), restriction("()>()", ["c1", "c2"], [10, 20]), restriction("IN", "r", [2, 3]), eq("t", "x")],
        [eq("p", 2), restriction("()>()", ["c1", "c2"], [30, 40]), restriction("IN", "r", [4]), eq("t", "y")],
    ]


@pytest.mark.parametrize("column", ["global", pytest.param("local", marks=pytest.mark.xfail(reason="SCYLLADB-5693"))])
def test_fts_unsupported_restriction_raises_error(cql, filter_table, vector_store_mock, column):
    """A restriction the filter cannot express is rejected before anything is sent to the index."""
    table = filter_table
    cases = [
        ("l CONTAINS 1", "Unsupported operator in restriction on column l"),
        ("m CONTAINS KEY 'a'", "Unsupported operator in restriction on column m"),
        ("t LIKE 'x%'", "Unsupported operator in restriction on column t"),
        ("m['a'] = 'b'", "Unsupported restriction"),
        ("token(p) > 0", "Unsupported restriction"),
    ]
    for where, error in cases:
        with pytest.raises(InvalidRequest, match=re.escape(error)):
            cql.execute(f"SELECT p FROM {table} WHERE {where} AND BM25({column}, 'hello') > 0 "
                        f"ORDER BY BM25({column}, 'hello') LIMIT 1 ALLOW FILTERING")
    assert len(vector_store_mock.bm25_requests) == 0


@pytest.mark.xfail(reason="SCYLLADB-5693")
def test_fts_local_index_partitioned_by_regular_column(cql, test_keyspace, vector_store_mock):
    """A local full-text index partitioned by a regular column is searched in the partition its value names."""
    schema = "p int, c int, r text, content text, PRIMARY KEY (p, c)"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}((r), content) USING 'fulltext_index'")
        cql.execute(f"INSERT INTO {table} (p, c, r, content) VALUES (1, 10, 'x', 'hello')")
        vector_store_mock.set_next_bm25_response(200, json.dumps({"primary_keys": {"p": [1], "c": [10]}, "scores": [0.5]}))

        rows = list(cql.execute(f"SELECT p, c FROM {table} WHERE r = 'x' AND BM25(content, 'hello') > 0 "
                                f"ORDER BY BM25(content, 'hello') LIMIT 1"))
        assert [(r.p, r.c) for r in rows] == [(1, 10)]

        body = json.loads(vector_store_mock.bm25_requests[0].body)
        assert body["filter"] == {"restrictions": [eq("r", "x")], "allow_filtering": False}


@pytest.mark.xfail(reason="SCYLLADB-5693")
def test_fts_restricted_column_not_selected(cql, filter_table, vector_store_mock):
    """The restrictions are sent although the restricted columns are not selected."""
    table = filter_table
    cql.execute(f"INSERT INTO {table} (p, c1, c2, r, local) VALUES (1, 10, 20, 2, 'hello')")
    vector_store_mock.set_next_bm25_response(200, key_response())

    rows = list(cql.execute(f"SELECT local FROM {table} WHERE p = 1 AND c1 = 10 AND r = 2 AND BM25(local, 'hello') > 0 "
                            f"ORDER BY BM25(local, 'hello') LIMIT 1"))
    assert [r.local for r in rows] == ["hello"]

    body = json.loads(vector_store_mock.bm25_requests[0].body)
    assert body["filter"]["restrictions"] == [eq("p", 1), eq("c1", 10), eq("r", 2)]


@pytest.mark.xfail(reason="SCYLLADB-5693")
def test_fts_local_index_incomplete_partition_is_left_to_the_index(cql, filter_table, vector_store_mock):
    """Scylla does not check that every partition column is restricted; Vector Store does."""
    table = filter_table
    assert bm25_filter(cql, table, vector_store_mock, "", column="local") is None
    assert bm25_filter(cql, table, vector_store_mock, "p = 1", column="local") == {"restrictions": [eq("p", 1)], "allow_filtering": False}


@pytest.mark.xfail(reason="SCYLLADB-5693")
def test_fts_restriction_rejected_by_index_is_reported(cql, filter_table, vector_store_mock):
    """A restriction the index cannot apply is rejected by it, and its error reaches the client."""
    table = filter_table
    vector_store_mock.set_next_bm25_response(HTTPStatus.BAD_REQUEST, "unsupported restriction on column c2")

    with pytest.raises(InvalidRequest, match="400.*unsupported restriction on column c2"):
        cql.execute(f"SELECT p FROM {table} WHERE p = 1 AND c1 = 10 AND c2 > 20 AND BM25(local, 'hello') > 0 "
                    f"ORDER BY BM25(local, 'hello') LIMIT 1")


def test_fts_ascii_column_executes(cql, test_keyspace, vector_store_mock):
    """BM25 on an ascii column must execute and return rows in BM25 rank order."""
    with new_test_table(cql, test_keyspace, "id int primary key, content ascii") as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(content) USING 'fulltext_index'")
        for i in range(NUM_ROWS):
            cql.execute(f"INSERT INTO {table} (id, content) VALUES ({i}, 'hello')")

        vector_store_mock.set_next_bm25_response(200, bm25_response(RESPONSE_PK_REVERSED))
        rows = list(cql.execute(f"SELECT id FROM {table} WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}"))
        assert [r.id for r in rows] == RESPONSE_PK_REVERSED


def test_bm25_in_select_returns_scores(cql, fts_table, vector_store_mock):
    """SELECT BM25 must return each row's own score, in vector-store order, and skip a stale id absent from the base table."""
    table, _ = fts_table

    # id=99 is a stale key not present in the table; it must be skipped without
    # shifting or corrupting the scores of the surrounding real ids.
    mock_data = [(4, 1.00), (3, 1.25), (99, 1.50), (2, 1.75), (1, 2.00), (0, 2.25)]
    expected = [(id, score) for id, score in mock_data if id != 99]
    vector_store_mock.set_next_bm25_response(200, bm25_response(
        [id for id, _ in mock_data], scores=[s for _, s in mock_data]))

    rows = list(cql.execute(
        f"SELECT id, BM25_SCORE(content, 'hello') AS score FROM {table} "
        f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {len(mock_data)}"))

    assert len(rows) == len(expected)
    for row, (rid, score) in zip(rows, expected):
        assert row.id == rid
        assert row.score == pytest.approx(score)


def test_bm25_in_select_skips_multiple_stale_keys(cql, fts_table, vector_store_mock):
    """SELECT BM25 must cope with several stale ids in a row, and with stale ids leading and trailing the result list."""
    table, _ = fts_table

    # The vector store index can be stale and return keys of rows that are no
    # longer in the base table. Here ids 9x are all absent, covering the three
    # shapes the skipping loop has to handle: stale ids before the first real
    # one, several consecutive stale ids in the middle, and a stale id last
    # (which drives the loop off the end of the result list).
    stale = {95, 96, 97, 98, 99}
    mock_data = [(97, 1.00), (98, 1.25), (4, 1.50), (3, 1.75),
                 (95, 2.00), (96, 2.25), (2, 2.50), (1, 2.75), (0, 3.00), (99, 3.25)]
    expected = [(id, score) for id, score in mock_data if id not in stale]
    vector_store_mock.set_next_bm25_response(200, bm25_response(
        [id for id, _ in mock_data], scores=[s for _, s in mock_data]))

    rows = list(cql.execute(
        f"SELECT id, BM25_SCORE(content, 'hello') AS score FROM {table} "
        f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {len(mock_data)}"))

    assert len(rows) == len(expected)
    for row, (rid, score) in zip(rows, expected):
        assert row.id == rid
        assert row.score == pytest.approx(score)


def test_bm25_in_select_returns_correct_scores_with_clustering_key(cql, test_keyspace, vector_store_mock):
    """SELECT BM25 on a table with a clustering key must attach the correct score to each (pk, ck), skipping stale entries that don't exist in the table."""
    schema = "pk int, ck int, content text, PRIMARY KEY (pk, ck)"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(content) USING 'fulltext_index'")

        # (99, 999) is a stale (pk,ck) not present in the table; it must be
        # skipped without shifting or corrupting the scores of surrounding rows.
        mock_data = [(3, 40, 1.00), (99, 999, 1.25), (1, 20, 1.37), (2, 30, 1.74), (1, 10, 2.11)]
        expected = [(pk, ck, score) for pk, ck, score in mock_data if (pk, ck) != (99, 999)]
        for pk, ck, _ in expected:
            cql.execute(f"INSERT INTO {table} (pk, ck, content) VALUES ({pk}, {ck}, 'hello')")

        vector_store_mock.set_next_bm25_response(200, json.dumps({
            "primary_keys": {"pk": [pk for pk, _, _ in mock_data], "ck": [ck for _, ck, _ in mock_data]},
            "scores": [score for _, _, score in mock_data],
        }))

        rows = list(cql.execute(
            f"SELECT pk, ck, BM25_SCORE(content, 'hello') AS score FROM {table} "
            f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {len(mock_data)}"))

        assert len(rows) == len(expected)
        for row, (pk, ck, score) in zip(rows, expected):
            assert row.pk == pk
            assert row.ck == ck
            assert row.score == pytest.approx(score)


def test_bm25_in_select_bind_marker_mismatch_raises(cql, fts_setup_with_mock, vector_store_mock):
    """SELECT BM25 with a bind marker that evaluates to a different term than ORDER BY must raise."""
    table, _ = fts_setup_with_mock

    stmt = cql.prepare(
        f"SELECT id, BM25_SCORE(content, ?) AS score FROM {table} "
        f"WHERE BM25(content, ?) > 0 ORDER BY BM25(content, ?) LIMIT {NUM_ROWS}")
    # All three markers with the same value: OK
    vector_store_mock.set_next_bm25_response(200, bm25_response(RESPONSE_PK_REVERSED))
    cql.execute(stmt, ["hello", "hello", "hello"])
    # SELECT marker differs from ORDER BY marker: raises
    with pytest.raises(InvalidRequest, match="the search term differs"):
        cql.execute(stmt, ["world", "hello", "hello"])


def test_bm25_in_select_one_named_bind_marker(cql, fts_setup_with_mock, vector_store_mock):
    """One named marker written in all three clauses is one variable: the client binds a single
    value, so the terms cannot disagree and nothing is left for execution to compare."""
    table, _ = fts_setup_with_mock

    stmt = cql.prepare(
        f"SELECT id, BM25(content, :term) AS score FROM {table} "
        f"WHERE BM25(content, :term) > 0 ORDER BY BM25(content, :term) LIMIT {NUM_ROWS}")
    vector_store_mock.set_next_bm25_response(200, bm25_response(RESPONSE_PK_REVERSED))
    rows = list(cql.execute(stmt, {"term": "hello"}))
    assert [r.id for r in rows] == RESPONSE_PK_REVERSED


def test_bm25_in_select_nested_unaliased_column_name(cql, fts_setup_with_mock):
    """SELECT CAST(BM25(...) AS double) without an alias must not leak internal @external_value in the column name."""
    table, _ = fts_setup_with_mock

    rows = list(cql.execute(
        f"SELECT CAST(BM25_SCORE(content, 'hello') AS double) FROM {table} "
        f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}"))
    assert len(rows) == NUM_ROWS
    col_names = rows[0]._fields
    assert any("bm25" in name.lower() for name in col_names), f"Expected BM25 column name, got {col_names}"
    assert not any("external_value" in name for name in col_names), f"Internal name leaked: {col_names}"


def test_bm25_hidden_pk_columns_not_leaked(cql, test_keyspace, vector_store_mock):
    """With SELECT BM25() PK/CK columns added internally to match scores to rows must never leak into the client-visible result."""
    schema = "pk int, ck int, content text, PRIMARY KEY (pk, ck)"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(content) USING 'fulltext_index'")

        # (pk, ck, score) in the order the mock VS will return them.
        items = [(3, 30, 300.0), (2, 20, 200.0), (1, 10, 100.0)]
        for pk, ck, _ in items:
            cql.execute(f"INSERT INTO {table} (pk, ck, content) VALUES ({pk}, {ck}, 'hello')")

        vector_store_mock.set_next_bm25_response(200, json.dumps({
            "primary_keys": {"pk": [pk for pk, _, _ in items], "ck": [ck for _, ck, _ in items]},
            "scores": [score for _, _, score in items],
        }))

        # PK/CK are added internally to match BM25 scores to rows, regardless of column
        # order or which other columns are selected. They must never leak into the
        # client-visible result, and each score must stay attached to the right row.
        bm25_col = "BM25_SCORE(content, 'hello') AS score"
        select_columns_variants = [
            [bm25_col],
            ["pk", bm25_col],
            [bm25_col, "pk"],
            ["content", bm25_col],
            [bm25_col, "content"],
        ]
        for columns in select_columns_variants:
            select_clause = ", ".join(columns)
            print(f"Testing hidden PK/CK columns with SELECT {select_clause}")
            rows = list(cql.execute(
                f"SELECT {select_clause} FROM {table} "
                f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT 3"))
            expected_fields = {col.split(" AS ")[-1] for col in columns}
            assert set(rows[0]._fields) == expected_fields, (
                f"SELECT {select_clause}: expected fields {expected_fields}, got {rows[0]._fields}")
            for row, (pk, _ck, score) in zip(rows, items):
                assert row.score == pytest.approx(score)
                if "pk" in expected_fields:
                    assert row.pk == pk
                if "content" in expected_fields:
                    assert row.content == "hello"


def test_bm25_in_select_with_aggregate_rejected(cql, fts_table, vector_store_mock):
    """Aggregation over a full-text search is refused.

    Worth pinning, because it is what keeps the two users of the temporary slot
    space apart: the score arrives in a slot allocated during prepare, and an
    aggregate's running state would live in a slot of its own. They are laid out
    to coexist, but no query can currently produce both at once. If this
    restriction is ever lifted, that layout is what needs re-checking first -
    in particular that a group boundary does not clear the score of the row
    being processed.
    """
    table, _ = fts_table

    for select in ["max(BM25(content, 'hello'))",
                   "count(*), BM25(content, 'hello')"]:
        with pytest.raises(InvalidRequest, match="cannot be run with aggregation"):
            cql.execute(
                f"SELECT {select} FROM {table} "
                f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT 5")


###############################################################################
# BM25() returns a (score, rank) tuple; BM25_SCORE() and BM25_RANK() return the
# two values on their own. All three describe the same search, so a query using
# several of them still makes one request.
###############################################################################

def test_bm25_reports_score_and_rank_as_a_pair(cql, fts_table, vector_store_mock):
    """BM25() returns the score the index gave the row and the row's position in the index's response."""
    table, _ = fts_table

    mock_data = [(4, 2.25), (3, 1.75), (2, 1.25), (1, 0.75), (0, 0.25)]
    vector_store_mock.set_next_bm25_response(200, bm25_response(
        [id for id, _ in mock_data], scores=[s for _, s in mock_data]))

    rows = list(cql.execute(
        f"SELECT id, BM25(content, 'hello') AS score_and_rank FROM {table} "
        f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {len(mock_data)}"))

    assert len(rows) == len(mock_data)
    # The rank is the position in the index's answer, counted from 1.
    for rank, (row, (rid, score)) in enumerate(zip(rows, mock_data), start=1):
        assert row.id == rid
        assert row.score_and_rank[0] == pytest.approx(score)
        assert row.score_and_rank[1] == rank


def test_bm25_score_and_rank_agree_with_the_tuple(cql, fts_table, vector_store_mock):
    """BM25_SCORE() and BM25_RANK() return the two elements of the tuple BM25() returns."""
    table, _ = fts_table

    mock_data = [(2, 3.5), (0, 2.5), (4, 1.5)]
    vector_store_mock.set_next_bm25_response(200, bm25_response(
        [id for id, _ in mock_data], scores=[s for _, s in mock_data]))

    rows = list(cql.execute(
        f"SELECT id, BM25(content, 'hello') AS score_and_rank, BM25_SCORE(content, 'hello') AS s, "
        f"BM25_RANK(content, 'hello') AS r FROM {table} "
        f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {len(mock_data)}"))

    assert [row.id for row in rows] == [id for id, _ in mock_data]
    for rank, (row, (_, score)) in enumerate(zip(rows, mock_data), start=1):
        assert row.s == pytest.approx(score)
        assert row.r == rank
        assert row.score_and_rank[0] == pytest.approx(row.s)
        assert row.score_and_rank[1] == row.r


def test_bm25_every_function_costs_one_request(cql, fts_table, vector_store_mock):
    """BM25(), BM25_SCORE() and BM25_RANK() describe the one search the rows are ranked by, so they are served by one request."""
    table, _ = fts_table

    vector_store_mock.set_next_bm25_response(200, bm25_response(RESPONSE_PK_REVERSED))
    before = len(vector_store_mock.bm25_requests)

    list(cql.execute(
        f"SELECT id, BM25(content, 'hello'), BM25_SCORE(content, 'hello'), BM25_RANK(content, 'hello') "
        f"FROM {table} WHERE BM25(content, 'hello') > 0 "
        f"ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}"))

    assert len(vector_store_mock.bm25_requests) - before == 1


def test_bm25_rank_skips_stale_keys(cql, fts_table, vector_store_mock):
    """A key the index still knows but the base table no longer has takes a rank with it.

    The rank is the position in the index's answer, not in the result set, so a row
    following a stale key keeps the rank the index gave it rather than closing the gap.
    """
    table, _ = fts_table

    # id=99 is not in the table. It occupies rank 3 all the same.
    mock_data = [(4, 2.25), (3, 1.75), (99, 1.50), (2, 1.25), (0, 0.25)]
    expected = [(4, 1), (3, 2), (2, 4), (0, 5)]
    vector_store_mock.set_next_bm25_response(200, bm25_response(
        [id for id, _ in mock_data], scores=[s for _, s in mock_data]))

    rows = list(cql.execute(
        f"SELECT id, BM25_RANK(content, 'hello') AS r FROM {table} "
        f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {len(mock_data)}"))

    assert [(row.id, row.r) for row in rows] == expected


def test_bm25_drops_a_row_whose_score_is_not_finite(cql, fts_table, vector_store_mock):
    """A row the index scored with something that is not a finite number is left out.

    JSON has no literal for infinity, but the score is read into a float, so a magnitude too
    large for one arrives as an infinity. Such a row has no score to report and is dropped. Like
    a stale key, it keeps its place in the ranks the other rows were given.
    """
    table, _ = fts_table

    # id=3 is in the table, but 1e39 does not fit in a float. It occupies rank 2 all the same.
    mock_data = [(4, 2.25), (3, 1e39), (2, 1.25), (0, 0.25)]
    expected = [(4, 1), (2, 3), (0, 4)]
    vector_store_mock.set_next_bm25_response(200, bm25_response(
        [id for id, _ in mock_data], scores=[s for _, s in mock_data]))

    rows = list(cql.execute(
        f"SELECT id, BM25_RANK(content, 'hello') AS r FROM {table} "
        f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {len(mock_data)}"))

    assert [(row.id, row.r) for row in rows] == expected


def test_bm25_key_named_twice_is_one_row(cql, fts_table, vector_store_mock):
    """A malformed answer naming a key twice gives one row, with the score and rank the index gave
    it first. The repeat still takes up its place, so the next key is ranked 3."""
    table, _ = fts_table
    vector_store_mock.set_next_bm25_response(200, bm25_response([1, 1, 2], scores=[3.0, 2.0, 1.0]))

    rows = list(cql.execute(
        f"SELECT id, BM25_SCORE(content, 'hello') AS s, BM25_RANK(content, 'hello') AS r FROM {table} "
        f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT 3"))

    assert [(row.id, row.s, row.r) for row in rows] == [(1, 3.0, 1), (2, 1.0, 3)]


def test_bm25_unaliased_column_names(cql, fts_setup_with_mock):
    """An unaliased selector is named after the call the user wrote.

    Preparing the statement replaces each call with a read of an internal temporary, and BM25()
    with a tuple of two of them. The column name must still be the call, bm25(content, 'hello'),
    not the temporaries that stand in for it.
    """
    table, _ = fts_setup_with_mock

    rows = list(cql.execute(
        f"SELECT BM25(content, 'hello'), BM25_SCORE(content, 'hello'), BM25_RANK(content, 'hello') "
        f"FROM {table} WHERE BM25(content, 'hello') > 0 "
        f"ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}"))

    names = rows[0]._fields
    assert not any("temporary" in name for name in names), f"Internal name leaked: {names}"
    assert len(names) == 3, names
    assert "bm25_score" in names[1] and "bm25_rank" in names[2], names
    # BM25() too, not the tuple of temporaries that replaced it.
    assert "bm25" in names[0] and "score" not in names[0] and "rank" not in names[0], names


def test_bm25_where_compares_the_score(cql, fts_setup_with_mock):
    """WHERE BM25(c, t) > 0 and WHERE BM25_SCORE(c, t) > 0 mean the same thing."""
    table, _ = fts_setup_with_mock

    for lhs in ["BM25(content, 'hello')", "BM25_SCORE(content, 'hello')"]:
        vector_store_mock_rows = list(cql.execute(
            f"SELECT id FROM {table} WHERE {lhs} > 0 "
            f"ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}"))
        assert len(vector_store_mock_rows) == NUM_ROWS


def test_bm25_rank_cannot_be_compared(cql, fts_table):
    """A rank cannot yet be used in a relation."""
    table, _ = fts_table

    with pytest.raises(InvalidRequest, match=r"BM25_RANK\(\) is not supported in the WHERE clause"):
        cql.execute(f"SELECT id FROM {table} WHERE BM25_RANK(content, 'hello') > 3 "
                    f"ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}")


def test_bm25_where_still_rejects_other_comparisons(cql, fts_table):
    """Accepting BM25() in the relation as its score must not have loosened what it accepts."""
    table, _ = fts_table

    for where in ["BM25(content, 'hello') >= 0", "BM25(content, 'hello') > 1",
                  "BM25_SCORE(content, 'hello') >= 0", "BM25_SCORE(content, 'hello') > 1"]:
        with pytest.raises(InvalidRequest):
            cql.execute(f"SELECT id FROM {table} WHERE {where} "
                        f"ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}")


###############################################################################
# BM25_HIGHLIGHT() in the SELECT clause.
#
# The fragment is generated by the index from text the coordinator sends it, so
# a query that selects it makes a second request - to `/highlight` - after the
# base-table rows have been read. The reply is positional: entry i belongs to
# the i-th document sent, which is the i-th row read.
###############################################################################

# A table whose rows have distinct text, so that the documents in the request
# and the fragments in the reply can be told apart by position.
DISTINCT_CONTENT = ["the quick brown fox", "jumped over", "the lazy dog", "nothing here"]


@pytest.fixture(scope="function")
def distinct_fts_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "id int primary key, content text") as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(content) USING 'fulltext_index'")
        for i, content in enumerate(DISTINCT_CONTENT):
            cql.execute(f"INSERT INTO {table} (id, content) VALUES ({i}, '{content}')")
        yield table


def select_highlight(table, ids, limit=None):
    """A query selecting the fragment for the given ids, in the order the mock will return them."""
    return (f"SELECT id, BM25_HIGHLIGHT(content, 'fox') AS excerpt FROM {table} "
            f"WHERE BM25(content, 'fox') > 0 ORDER BY BM25(content, 'fox') LIMIT {limit or len(ids)}")


def test_highlight_sends_one_request_with_the_rows_text(cql, distinct_fts_table, vector_store_mock):
    """One `/highlight` request per query, carrying the search term and the base-table text of every row read, in result order."""
    table = distinct_fts_table
    ids = [2, 0, 3]
    vector_store_mock.set_next_bm25_response(200, bm25_response(ids))
    vector_store_mock.set_next_highlight_response(200, highlight_response(["a", "b", "c"]))

    rows = list(cql.execute(select_highlight(table, ids)))
    assert [row.id for row in rows] == ids

    reqs = vector_store_mock.highlight_requests
    assert len(reqs) == 1, f"expected exactly one highlight request, got {len(reqs)}"
    assert reqs[0].path.endswith("/highlight")
    body = json.loads(reqs[0].body)
    assert body["query"] == "fox"
    # The documents must be the rows' own text, in the order the rows came back.
    assert body["documents"] == [DISTINCT_CONTENT[i] for i in ids]
    assert [row.excerpt for row in rows] == ["a", "b", "c"]


def test_no_highlight_in_select_makes_no_highlight_request(cql, fts_setup_with_mock, vector_store_mock):
    """A query that does not select a fragment must not ask the index for one."""
    table, _ = fts_setup_with_mock

    cql.execute(f"SELECT id, BM25(content, 'hello') FROM {table} "
                f"WHERE BM25(content, 'hello') > 0 ORDER BY BM25(content, 'hello') LIMIT {NUM_ROWS}")

    assert vector_store_mock.highlight_requests == []


def test_highlight_absent_fragment_is_null_and_keeps_the_row(cql, distinct_fts_table, vector_store_mock):
    """A document the index found no fragment in yields a null column - never an empty string - and the row stays in the result."""
    table = distinct_fts_table
    ids = [0, 3, 2]
    vector_store_mock.set_next_bm25_response(200, bm25_response(ids))
    vector_store_mock.set_next_highlight_response(200, highlight_response(["the quick brown <b>fox</b>", None, ""]))

    rows = list(cql.execute(select_highlight(table, ids)))

    assert [row.id for row in rows] == ids, "a row without a fragment must not be dropped"
    assert rows[0].excerpt == "the quick brown <b>fox</b>"
    assert rows[1].excerpt is None
    # An empty string is a fragment the index chose to return, and stays distinct from null.
    assert rows[2].excerpt == ""


def test_highlight_markers_are_returned_verbatim(cql, distinct_fts_table, vector_store_mock):
    """The fragment is HTML the index has already escaped, so the coordinator must pass it through without escaping or rewriting it.

    The mock's fragment is deliberately not valid escaped HTML: the bare & would arrive as &amp; from the real index. What is
    tested is that whatever the index sent reaches the client byte for byte.
    """
    table = distinct_fts_table
    ids = [0]
    marked = '<em class="hit">fox</em> & <b>dog</b>'
    vector_store_mock.set_next_bm25_response(200, bm25_response(ids))
    vector_store_mock.set_next_highlight_response(200, highlight_response([marked]))

    rows = list(cql.execute(select_highlight(table, ids)))
    assert rows[0].excerpt == marked


def test_highlight_reply_of_wrong_length_fails_the_query(cql, distinct_fts_table, vector_store_mock):
    """Fragments are matched to rows by position, so a reply of a different length must fail rather than misattribute them."""
    table = distinct_fts_table
    ids = [0, 3]
    vector_store_mock.set_next_bm25_response(200, bm25_response(ids))
    vector_store_mock.set_next_highlight_response(200, highlight_response(["only one"]))

    with pytest.raises(InvalidRequest, match="Vector Store"):
        cql.execute(select_highlight(table, ids))


def test_highlight_request_failure_fails_the_query(cql, distinct_fts_table, vector_store_mock):
    """A failed `/highlight` call is a query error - null is reserved for "no fragment exists for this row"."""
    table = distinct_fts_table
    ids = [0, 3]
    vector_store_mock.set_next_bm25_response(200, bm25_response(ids))
    vector_store_mock.set_next_highlight_response(int(HTTPStatus.INTERNAL_SERVER_ERROR), '"boom"')

    with pytest.raises(InvalidRequest, match="Vector Store"):
        cql.execute(select_highlight(table, ids))


def test_highlight_makes_no_request_when_the_search_found_nothing(cql, distinct_fts_table, vector_store_mock):
    """With no rows to highlight there is nothing to ask about."""
    table = distinct_fts_table
    vector_store_mock.set_next_bm25_response(200, bm25_response([]))

    rows = list(cql.execute(select_highlight(table, [], limit=3)))

    assert rows == []
    assert vector_store_mock.highlight_requests == []


def test_highlight_stays_aligned_when_a_stale_key_drops_a_row(cql, distinct_fts_table, vector_store_mock):
    """A key the index still knows but the base table no longer has drops a row; the surviving fragments must not shift."""
    table = distinct_fts_table
    # id=99 is absent from the base table, so no row is read for it.
    vector_store_mock.set_next_bm25_response(200, bm25_response([0, 99, 3]))
    vector_store_mock.set_next_highlight_response(200, highlight_response(["for id 0", "for id 3"]))

    rows = list(cql.execute(select_highlight(table, [0, 99, 3])))

    assert [row.id for row in rows] == [0, 3]
    assert [row.excerpt for row in rows] == ["for id 0", "for id 3"]
    # Only the rows that survived were sent.
    body = json.loads(vector_store_mock.highlight_requests[0].body)
    assert body["documents"] == [DISTINCT_CONTENT[0], DISTINCT_CONTENT[3]]


def test_highlight_does_not_send_a_dropped_row(cql, distinct_fts_table, vector_store_mock):
    """A row that is read but dropped - here for a score that is not finite - is neither sent nor answered for.

    Its fragment would be thrown away with the row, so sending its text only adds to the request.
    The rows around it must still get their own fragments.
    """
    table = distinct_fts_table
    # id=2 is in the table, but 1e39 does not fit in a float, so the row is read and then dropped.
    vector_store_mock.set_next_bm25_response(200, bm25_response([0, 2, 3], scores=[3.0, 1e39, 1.0]))
    vector_store_mock.set_next_highlight_response(200, highlight_response(["for id 0", "for id 3"]))

    rows = list(cql.execute(select_highlight(table, [0, 2, 3])))

    assert [row.id for row in rows] == [0, 3]
    assert [row.excerpt for row in rows] == ["for id 0", "for id 3"]
    body = json.loads(vector_store_mock.highlight_requests[0].body)
    assert body["documents"] == [DISTINCT_CONTENT[0], DISTINCT_CONTENT[3]]


def test_highlight_makes_no_request_when_every_row_is_dropped(cql, distinct_fts_table, vector_store_mock):
    """With every row dropped there is no text to send, and the request is skipped like an empty search."""
    table = distinct_fts_table
    vector_store_mock.set_next_bm25_response(200, bm25_response([0, 3], scores=[1e39, 1e39]))

    rows = list(cql.execute(select_highlight(table, [0, 3])))

    assert rows == []
    assert vector_store_mock.highlight_requests == []


def test_highlight_of_a_selected_column(cql, distinct_fts_table, vector_store_mock):
    """Selecting the highlighted column as well: the query gets it once, with its value, and the index gets its text."""
    table = distinct_fts_table
    ids = [3, 0]
    vector_store_mock.set_next_bm25_response(200, bm25_response(ids))
    vector_store_mock.set_next_highlight_response(200, highlight_response(["a", "b"]))

    rows = list(cql.execute(
        f"SELECT id, content, BM25_HIGHLIGHT(content, 'fox') AS excerpt FROM {table} "
        f"WHERE BM25(content, 'fox') > 0 ORDER BY BM25(content, 'fox') LIMIT 2"))

    assert rows[0]._fields == ("id", "content", "excerpt"), f"expected columns id, content and excerpt, got {rows[0]._fields}"
    assert [(row.id, row.content, row.excerpt) for row in rows] == [(3, DISTINCT_CONTENT[3], "a"), (0, DISTINCT_CONTENT[0], "b")]
    body = json.loads(vector_store_mock.highlight_requests[0].body)
    assert body["documents"] == [DISTINCT_CONTENT[i] for i in ids]


def test_highlight_of_a_null_text_is_null_without_asking(cql, distinct_fts_table, vector_store_mock):
    """A row with no text in the highlighted column has nothing to find a fragment in: it is kept, with a null fragment, and not sent."""
    table = distinct_fts_table
    # A row with no value in the indexed column. The index would not normally return it, but a
    # row whose text was deleted after being indexed looks the same.
    cql.execute(f"INSERT INTO {table} (id) VALUES (7)")
    ids = [0, 7, 3]
    vector_store_mock.set_next_bm25_response(200, bm25_response(ids))
    vector_store_mock.set_next_highlight_response(200, highlight_response(["for id 0", "for id 3"]))

    rows = list(cql.execute(select_highlight(table, ids)))

    assert [(row.id, row.excerpt) for row in rows] == [(0, "for id 0"), (7, None), (3, "for id 3")]
    body = json.loads(vector_store_mock.highlight_requests[0].body)
    assert body["documents"] == [DISTINCT_CONTENT[0], DISTINCT_CONTENT[3]]


def test_highlight_steps_over_other_selected_cells(cql, test_keyspace, vector_store_mock):
    """The text is read from among the other cells the query asked for, which have to be stepped over, atomic and collection alike."""
    schema = "id int primary key, a int, tags set<text>, content text"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(content) USING 'fulltext_index'")
        cql.execute(f"INSERT INTO {table} (id, a, tags, content) VALUES (1, 10, {{'x', 'y'}}, 'first fox')")
        cql.execute(f"INSERT INTO {table} (id, a, tags, content) VALUES (2, 20, {{'z'}}, 'second fox')")

        ids = [2, 1]
        vector_store_mock.set_next_bm25_response(200, bm25_response(ids))
        vector_store_mock.set_next_highlight_response(200, highlight_response(["second <b>fox</b>", "first <b>fox</b>"]))

        rows = list(cql.execute(
            f"SELECT id, a, tags, BM25_HIGHLIGHT(content, 'fox') AS excerpt FROM {table} "
            f"WHERE BM25(content, 'fox') > 0 ORDER BY BM25(content, 'fox') LIMIT 2"))

        assert [(row.id, row.a, row.tags, row.excerpt) for row in rows] == [
            (2, 20, {"z"}, "second <b>fox</b>"), (1, 10, {"x", "y"}, "first <b>fox</b>")]
        body = json.loads(vector_store_mock.highlight_requests[0].body)
        assert body["documents"] == ["second fox", "first fox"]


def test_highlight_with_clustering_key(cql, test_keyspace, vector_store_mock):
    """Fragments stay attached to the right (pk, ck) - a table with clustering columns is read key by key and merged."""
    schema = "pk int, ck int, content text, PRIMARY KEY (pk, ck)"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"CREATE CUSTOM INDEX ON {table}(content) USING 'fulltext_index'")
        rows_data = [(1, 10, "first text"), (1, 20, "second text"), (2, 30, "third text")]
        for pk, ck, content in rows_data:
            cql.execute(f"INSERT INTO {table} (pk, ck, content) VALUES ({pk}, {ck}, '{content}')")

        order = [(2, 30), (1, 10), (1, 20)]
        vector_store_mock.set_next_bm25_response(200, json.dumps({
            "primary_keys": {"pk": [pk for pk, _ in order], "ck": [ck for _, ck in order]},
            "scores": [3.0, 2.0, 1.0],
        }))
        vector_store_mock.set_next_highlight_response(200, highlight_response(["third!", "first!", "second!"]))

        rows = list(cql.execute(
            f"SELECT pk, ck, BM25_HIGHLIGHT(content, 'text') AS excerpt FROM {table} "
            f"WHERE BM25(content, 'text') > 0 ORDER BY BM25(content, 'text') LIMIT 3"))

        assert [(row.pk, row.ck) for row in rows] == order
        assert [row.excerpt for row in rows] == ["third!", "first!", "second!"]
        body = json.loads(vector_store_mock.highlight_requests[0].body)
        assert body["documents"] == ["third text", "first text", "second text"]


def test_highlight_does_not_leak_the_fetched_column(cql, distinct_fts_table, vector_store_mock):
    """The highlighted column has to be read to be sent, but a query that did not select it must not receive it."""
    table = distinct_fts_table
    ids = [0, 2]
    vector_store_mock.set_next_bm25_response(200, bm25_response(ids))
    vector_store_mock.set_next_highlight_response(200, highlight_response(["a", "b"]))

    rows = list(cql.execute(select_highlight(table, ids)))

    assert rows
    assert set(rows[0]._fields) == {"id", "excerpt"}, f"expected columns id and excerpt, got {rows[0]._fields}"


def test_highlight_unaliased_column_name(cql, distinct_fts_table, vector_store_mock):
    """An unaliased fragment selector is named by the call the user wrote, not by the internal temporary that replaced it."""
    table = distinct_fts_table
    ids = [0]
    vector_store_mock.set_next_bm25_response(200, bm25_response(ids))
    vector_store_mock.set_next_highlight_response(200, highlight_response(["a"]))

    rows = list(cql.execute(
        f"SELECT BM25_HIGHLIGHT(content, 'fox') FROM {table} "
        f"WHERE BM25(content, 'fox') > 0 ORDER BY BM25(content, 'fox') LIMIT 1"))

    col_names = rows[0]._fields
    assert any("bm25_highlight" in name.lower() for name in col_names), f"Expected the call as the column name, got {col_names}"
    assert not any("temporary" in name for name in col_names), f"Internal name leaked: {col_names}"


def test_highlight_bind_marker_mismatch_raises(cql, distinct_fts_table, vector_store_mock):
    """A bind marker that makes the fragment's term differ from the ordering's must raise, and the message must name BM25_HIGHLIGHT()."""
    table = distinct_fts_table
    stmt = cql.prepare(
        f"SELECT id, BM25_HIGHLIGHT(content, ?) AS excerpt FROM {table} "
        f"WHERE BM25(content, ?) > 0 ORDER BY BM25(content, ?) LIMIT 2")

    vector_store_mock.set_next_bm25_response(200, bm25_response([0]))
    vector_store_mock.set_next_highlight_response(200, highlight_response(["a"]))
    cql.execute(stmt, ["fox", "fox", "fox"])

    with pytest.raises(InvalidRequest, match="BM25_HIGHLIGHT\\(\\) in SELECT must match a BM25 search in ORDER BY, with the same column and search term; the search term differs"):
        cql.execute(stmt, ["dog", "fox", "fox"])
