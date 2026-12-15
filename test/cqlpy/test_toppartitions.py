# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for EXECUTE COMMAND toppartitions, comparing its results against the
# older REST API toppartitions endpoint (same underlying sampler).

import concurrent.futures
import threading
import time

import pytest
import requests
from cassandra import ConsistencyLevel
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.protocol import InvalidRequest, SyntaxException, Unauthorized
from cassandra.query import SimpleStatement

from . import nodetool
from . import util
from test.pylib.skip_types import skip_env


# The sampler only counts traffic inside the window, which the statement itself holds
# open, so send it async and keep hitting the tables until it returns.
def sample(cql, tables, query, params=None, traffic=None):
    f = cql.execute_async(query, params)
    done = threading.Event()
    f.add_callbacks(lambda _: done.set(), lambda _: done.set())
    (traffic or hot_traffic)(cql, tables, done.is_set)
    return list(f.result())


# pk 0 gets 5x the hits of all other keys combined, so it tops both samplers.
def hot_traffic(cql, tables, done):
    stmts = [(cql.prepare(f"INSERT INTO {t} (pk, v) VALUES (?, ?)"),
              cql.prepare(f"SELECT v FROM {t} WHERE pk = ?")) for t in tables]
    i = 0
    while not done():
        for insert, select in stmts:
            cql.execute(insert, [0, i])
            cql.execute(select, [0])
            if i % 5 == 0:
                cql.execute(insert, [(i % 9) + 1, i])
                cql.execute(select, [(i % 9) + 1])
        i += 1


def execute_args(**kwargs):
    return " AND ".join(f"{k} = {v!r}" if isinstance(v, str) else f"{k} = {str(v).lower()}" for k, v in kwargs.items())


def cql_toppartitions(cql, keyspace, table, duration=500, traffic=None, **kwargs):
    rows = sample(cql, [f"{keyspace}.{table}"],
                  f"EXECUTE COMMAND toppartitions WITH {execute_args(local=True, keyspace_name=keyspace, table_name=table, duration=duration, **kwargs)}",
                  traffic=traffic)
    reads = sorted((r for r in rows if r.kind == 'read'), key=lambda r: r.rank)
    writes = sorted((r for r in rows if r.kind == 'write'), key=lambda r: r.rank)
    return reads, writes


def rest_toppartitions(cql, keyspace, table, duration_ms, capacity, list_size):
    if not nodetool.has_rest_api(cql):
        skip_env("REST API not available")
    url = f"{nodetool.rest_api_url(cql)}/column_family/toppartitions/{keyspace}:{table}"
    params = {"duration": duration_ms, "capacity": capacity, "list_size": list_size}
    # The endpoint blocks for the whole sampling window, so the read timeout must outlast it.
    res = requests.get(url, params=params, timeout=(5, duration_ms / 1000 + 5))
    res.raise_for_status()
    return res.json()


def assert_ranked(rows):
    assert rows, "expected at least one sample"
    assert [r.rank for r in rows] == list(range(1, len(rows) + 1))
    assert all(a.count >= b.count for a, b in zip(rows, rows[1:]))


# Both EXECUTE COMMAND toppartitions and the REST endpoint must agree on the hottest
# partition; counts differ as the sampling windows differ.
def test_toppartitions_matches_rest(scylla_only, cql, test_keyspace):
    if not nodetool.has_rest_api(cql):
        skip_env("REST API not available")
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        with concurrent.futures.ThreadPoolExecutor(1) as ex:
            # The REST call blocks for its window; only it needs a thread.
            rest = ex.submit(rest_toppartitions, cql, keyspace, cf, duration_ms=500, capacity=64, list_size=5)
            cql_reads, cql_writes = cql_toppartitions(cql, keyspace, cf, capacity=64, list_size=5)
            hot_traffic(cql, [table], rest.done)
            rest_result = rest.result()
        assert_ranked(cql_reads)
        assert_ranked(cql_writes)
        assert len(cql_reads) <= 5 and len(cql_writes) <= 5
        assert rest_result['write'] and rest_result['read']
        assert cql_writes[0].partition_key == rest_result['write'][0]['partition']
        assert cql_reads[0].partition_key == rest_result['read'][0]['partition']


# A capacity above the sampler's default of 256 must keep every key, not evict.
def test_toppartitions_capacity_above_default(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        # cqlpy runs --smp 2, so each shard sees about 500 keys, above the old 256.
        def traffic(cql, tables, done):
            insert = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
            # Concurrent passes, repeated until the window ends: the first may start before the listeners
            # are installed, so the window must fit one more full pass (a fraction of a second in dev mode).
            while not done():
                execute_concurrent_with_args(cql, insert, [(pk, 0) for pk in range(1000)])
        _, writes = cql_toppartitions(cql, keyspace, cf, duration=2000, traffic=traffic, capacity=1024, list_size=1024)
        assert len(writes) == 1000


# Each sampler holds at most this many bytes of partition keys per shard
# (toppartitions_query::max_sampler_key_bytes), whatever the capacity.
MAX_SAMPLER_KEY_BYTES = 2 << 20


# With large keys, the key byte budget, not the capacity, bounds what a sampler tracks, in
# both EXECUTE COMMAND toppartitions and the REST API, and a hot key still ranks first.
def test_toppartitions_large_keys_bounded_by_bytes(scylla_only, cql, test_keyspace):
    if not nodetool.has_rest_api(cql):
        skip_env("REST API not available")
    key_size = 8192
    hot = b"\xff" * key_size
    max_keys = MAX_SAMPLER_KEY_BYTES // key_size
    with util.new_test_table(cql, test_keyspace, "pk blob PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        insert = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
        # 1000 distinct keys, 8 MB, per pass: about twice the budget of each of the two shards.
        keys = [(pk.to_bytes(4, "big") * (key_size // 4), 0) for pk in range(1000)]
        def traffic(cql, tables, done):
            while not done():
                execute_concurrent_with_args(cql, insert, [(hot, 0)] * 300 + keys)
        with concurrent.futures.ThreadPoolExecutor(1) as ex:
            rest = ex.submit(rest_toppartitions, cql, keyspace, cf, duration_ms=1000, capacity=1024, list_size=1024)
            _, writes = cql_toppartitions(cql, keyspace, cf, duration=1000, traffic=traffic, capacity=1024, list_size=1024)
            traffic(cql, [table], rest.done)
            rest_result = rest.result()
        assert_ranked(writes)
        assert len(writes) <= max_keys
        assert writes[0].partition_key == hot.hex()
        assert rest_result['write_cardinality'] <= max_keys
        assert len(rest_result['write']) <= max_keys
        assert rest_result['write'][0]['partition'] == hot.hex()


# With more keys than capacity on each shard, merging the shards' lists fills the result,
# and the hot key must still rank first.
def test_toppartitions_small_capacity_keeps_hot_key(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        def traffic(cql, tables, done):
            insert = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
            # pk 0 takes ~40% of the writes, above the 1/capacity share a sampler is sure to keep.
            while not done():
                execute_concurrent_with_args(cql, insert, [(0, 0)] * 30 + [(pk, 0) for pk in range(1, 50)])
        # Long enough for a full batch of keys to land in the window even on a loaded machine.
        _, writes = cql_toppartitions(cql, keyspace, cf, duration=2000, traffic=traffic, capacity=4, list_size=4)
        assert_ranked(writes)
        assert len(writes) == 4
        assert writes[0].partition_key == "0"


# With only the table given, nodetool's defaults (capacity 256, list_size 10) apply.
def test_toppartitions_default_capacity_and_list_size(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        # 20 distinct hot keys, so the default list_size (10) is what caps the result.
        def traffic(cql, tables, done):
            insert = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
            while not done():
                for pk in range(20):
                    cql.execute(insert, [pk, 0])
        _, writes = cql_toppartitions(cql, keyspace, cf, traffic=traffic)
        assert_ranked(writes)
        assert len(writes) == 10


@pytest.mark.parametrize("args,match", [
    ("capacity = 20 AND list_size = 512", "must not exceed capacity"),
    ("capacity = 20 AND list_size = 0", "list_size must be positive"),
    ("capacity = -1 AND list_size = -2", "capacity must be in"),
    ("capacity = 10001", "capacity must be in"),
    ("kind = 'bogus'", "kind must be"),
    ("duration = 0", "duration must be in"),
    ("duration = 60001", "duration must be in"),
    ("local = false", "Cluster-wide toppartitions is not supported"),
    ("local = 1", "local"),  # type-checked at prepare
    ("capacity = 'x'", "capacity"),  # type-checked at prepare
    ("duration = blobasint(0x)", "duration"),  # empty, not null
    ("bogus = 1", "Unknown argument"),
    ("capacity = 64 AND capacity = 64", "more than once"),
])
def test_toppartitions_rejects_invalid_args(scylla_only, cql, test_keyspace, args, match):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY") as table:
        keyspace, cf = table.split('.')
        # The local cases give local themselves, or they would only test the duplicate check.
        local = "" if args.startswith("local") else "local = true AND "
        with pytest.raises(InvalidRequest, match=match):
            cql.execute(f"EXECUTE COMMAND toppartitions WITH {local}keyspace_name = '{keyspace}' AND table_name = '{cf}' AND {args}")


def test_toppartitions_unknown_command(scylla_only, cql):
    with pytest.raises(InvalidRequest, match="Unknown command"):
        cql.execute("EXECUTE COMMAND no_such_command")


def test_toppartitions_table_requires_keyspace(scylla_only, cql):
    with pytest.raises(InvalidRequest, match="requires keyspace_name"):
        cql.execute("EXECUTE COMMAND toppartitions WITH local = true AND table_name = 't'")


# Execution is cluster-wide by default, which is not supported yet, so local = true is mandatory.
def test_toppartitions_local_is_mandatory(scylla_only, cql):
    with pytest.raises(InvalidRequest, match="'local' is mandatory"):
        cql.execute("EXECUTE COMMAND toppartitions WITH duration = 1")
    stmt = cql.prepare("EXECUTE COMMAND toppartitions WITH local = ? AND duration = 1")
    with pytest.raises(InvalidRequest, match="must not be null"):
        cql.execute(stmt, [None])
    with pytest.raises(InvalidRequest, match="not supported yet"):
        cql.execute(stmt, [False])
    with pytest.raises(InvalidRequest, match="must not be empty"):
        cql.execute("EXECUTE COMMAND toppartitions WITH local = blobasboolean(0x) AND duration = 1")


def test_toppartitions_host_not_supported(scylla_only, cql):
    with pytest.raises(InvalidRequest, match="'host_id' is not supported"):
        cql.execute("EXECUTE COMMAND toppartitions WITH local = true AND host_id = 00000000-0000-0000-0000-000000000000")


# Every parameter is named; positional or call-style arguments are a syntax error.
@pytest.mark.parametrize("query", [
    "EXECUTE COMMAND toppartitions WITH 'ks'",
    "EXECUTE COMMAND toppartitions('ks', 't')",
    "EXECUTE toppartitions WITH keyspace_name = 'ks'",
    "EXECUTE COMMAND toppartitions WITH = 1",
    "EXECUTE COMMAND toppartitions WITH local = true AND = 1",
])
def test_toppartitions_malformed_is_a_syntax_error(scylla_only, cql, query):
    with pytest.raises(SyntaxException):
        cql.execute(query)


# Both ends of the accepted capacity range work.
@pytest.mark.parametrize("capacity,list_size", [(2, 1), (10000, 10)])
def test_toppartitions_capacity_boundaries(scylla_only, cql, test_keyspace, capacity, list_size):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        reads, writes = cql_toppartitions(cql, keyspace, cf, capacity=capacity, list_size=list_size)
        assert_ranked(reads)
        assert_ranked(writes)
        assert len(reads) <= list_size and len(writes) <= list_size


# capacity below the default list_size (10) is legal; list_size then defaults to capacity.
def test_toppartitions_small_capacity_alone(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        reads, writes = cql_toppartitions(cql, keyspace, cf, duration=500, capacity=8)
        assert_ranked(writes)
        assert len(reads) <= 8 and len(writes) <= 8


# kind selects a single sampler (nodetool's -a).
def test_toppartitions_kind_selects_one_sampler(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        reads, writes = cql_toppartitions(cql, keyspace, cf, capacity=64, list_size=5, kind='write')
        assert reads == []
        assert_ranked(writes)

        reads, writes = cql_toppartitions(cql, keyspace, cf, capacity=64, list_size=5, kind='read')
        assert writes == []
        assert_ranked(reads)


# No filter samples every table in one window, and capacity/list_size still apply.
def test_toppartitions_all_tables(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        rows = sample(cql, [table], "EXECUTE COMMAND toppartitions WITH local = true AND duration = 500 AND capacity = 64 AND list_size = 5")
        assert any(r.keyspace_name == keyspace and r.table_name == cf for r in rows)
        assert len([r for r in rows if r.kind == 'read']) <= 5


# A nonexistent table is an error, raised before any sampling window opens.
def test_toppartitions_nonexistent_table(scylla_only, cql, test_keyspace):
    with pytest.raises(InvalidRequest, match="Unknown table"):
        cql.execute(f"EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = '{test_keyspace}' AND "
                    f"table_name = 'no_such_table' AND duration = 20000")
    with pytest.raises(InvalidRequest, match="Unknown keyspace"):
        cql.execute("EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = 'no_such_keyspace' AND duration = 20000")


# A keyspace-only filter samples all its tables in a single window.
def test_toppartitions_keyspace_filter(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as t1, \
         util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as t2:
        cf1, cf2 = t1.split('.')[1], t2.split('.')[1]
        rows = sample(cql, [t1, t2],
                      f"EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = '{test_keyspace}' AND duration = 500")
        assert {r.table_name for r in rows} == {cf1, cf2}
        assert {r.keyspace_name for r in rows} == {test_keyspace}


# The statement blocks for exactly its sampling window, not the request timeout.
def test_toppartitions_duration_is_the_window(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        start = time.monotonic()
        cql_toppartitions(cql, keyspace, cf, duration=500)
        assert time.monotonic() - start >= 0.5


# Runs aborted by closing their connection free their slots on the node asynchronously:
# wait until all 4 slots are free again, so later tests are not turned away.
def wait_for_free_slots(cql):
    deadline = time.monotonic() + 30
    while True:
        futures = [cql.execute_async("EXECUTE COMMAND toppartitions WITH local = true AND duration = 1") for _ in range(4)]
        try:
            for f in futures:
                f.result()
            return
        except InvalidRequest as e:
            if 'Too many concurrent toppartitions runs' not in str(e) or time.monotonic() > deadline:
                raise


# The node runs at most 4 at once; more are rejected rather than queued.
# InvalidRequest, not an Overloaded that the driver would retry on another host.
def test_toppartitions_concurrent_runs_are_bounded(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY") as table:
        keyspace, cf = table.split('.')
        # The runs that get a slot must still be sampling while the others are turned away, so the
        # window is far longer than the test; closing their session aborts them instead.
        query = f"EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = '{keyspace}' AND table_name = '{cf}' AND duration = 60000"
        rejected = threading.Condition()
        errors = []
        def on_error(e):
            with rejected:
                errors.append(e)
                rejected.notify()
        with util.new_cql(cql) as session:
            # Prepared once, so the burst reaches the server well within one run's window.
            stmt = session.prepare(query)
            for f in [session.execute_async(stmt, timeout=120) for _ in range(256)]:
                f.add_errback(on_error)
            with rejected:
                # At most 4 runs get a slot (fewer if another test sharing the node holds some).
                assert rejected.wait_for(lambda: len(errors) >= 256 - 4, timeout=60), f"only {len(errors)} of 256 runs rejected"
                assert all(isinstance(e, InvalidRequest) and 'Too many concurrent toppartitions runs on this node (max 4)' in str(e) for e in errors)
        wait_for_free_slots(cql)


# REST runs share the node-wide limit with EXECUTE COMMAND, and are rejected with 503 rather than queued.
def test_toppartitions_rest_shares_run_limit(scylla_only, cql, test_keyspace):
    if not nodetool.has_rest_api(cql):
        skip_env("REST API not available")
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY") as table:
        keyspace, cf = table.split('.')
        # The CQL runs must still hold their slots when REST asks, so the window is far longer than the
        # test; closing their session aborts them instead.
        query = f"EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = '{keyspace}' AND table_name = '{cf}' AND duration = 60000"
        url = f"{nodetool.rest_api_url(cql)}/column_family/toppartitions/{keyspace}:{cf}"
        status = None
        deadline = time.monotonic() + 60
        with util.new_cql(cql) as session:
            stmt = session.prepare(query)
            runs = []  # (future, done event)
            # Keep four runs going until REST is turned away; a run turned away because a REST probe, or
            # another test sharing the node, held a slot at that moment is replaced.
            while status != 503 and time.monotonic() < deadline:
                runs = [(f, done) for f, done in runs if not done.is_set()]
                while len(runs) < 4:
                    f, done = session.execute_async(stmt, timeout=120), threading.Event()
                    f.add_callbacks(lambda _, d=done: d.set(), lambda _, d=done: d.set())
                    runs.append((f, done))
                status = requests.get(url, params={"duration": 1}, timeout=10).status_code
        wait_for_free_slots(cql)
        assert status == 503


# Parameters are ordinary terms, so they can be bind markers (positional or named),
# and a null binding falls back to the default.
@pytest.mark.parametrize("query,params", [
    ("EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = ? AND table_name = ? AND duration = ? AND capacity = ? AND list_size = ?",
     lambda ks, cf: [ks, cf, 500, 64, 5]),
    ("EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = :ks AND table_name = :cf AND duration = :d AND capacity = :c AND list_size = :n",
     lambda ks, cf: {"ks": ks, "cf": cf, "d": 500, "c": None, "n": 5}),
])
def test_toppartitions_prepared(scylla_only, cql, test_keyspace, query, params):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        stmt = cql.prepare(query)
        rows = sample(cql, [table], stmt, params(keyspace, cf))
        reads = sorted((r for r in rows if r.kind == 'read'), key=lambda r: r.rank)
        assert_ranked(reads)
        assert len(reads) <= 5


# A mistyped bind value is rejected as InvalidRequest, not a server error.
def test_toppartitions_prepared_rejects_invalid_value(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY") as table:
        keyspace, cf = table.split('.')
        stmt = cql.prepare("EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = ? AND table_name = ? AND capacity = ?")
        with pytest.raises(InvalidRequest):
            cql.execute(stmt, [keyspace, cf, 0])


# Arguments may call functions; a Lua UDF is evaluated in a Seastar thread.
def test_toppartitions_function_call_argument(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY") as table, \
            util.new_function(cql, test_keyspace, "(x int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return 1'") as one:
        keyspace, cf = table.split('.')
        cql.execute(f"EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = '{keyspace}' AND "
                    f"table_name = blobastext(textasblob('{cf}')) AND duration = {test_keyspace}.{one}(0)")


# An aggregate cannot be evaluated as an argument: it is an invalid request, not a server error.
def test_toppartitions_aggregate_argument_rejected(scylla_only, cql):
    with pytest.raises(InvalidRequest, match="Aggregation functions are not supported in the EXECUTE COMMAND"):
        cql.execute("EXECUTE COMMAND toppartitions WITH local = true AND duration = max(5)")


# Even with SELECT on the named table, a role that is not a superuser is rejected.
def test_toppartitions_requires_superuser(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY") as table:
        keyspace, cf = table.split('.')
        with util.new_user(cql) as user:
            with util.new_session(cql, user) as user_cql:
                cql.execute(f"GRANT SELECT ON {table} TO {user}")
                query = f"EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = '{keyspace}' AND table_name = '{cf}' AND duration = 1"
                with pytest.raises(Unauthorized, match="can only be run by a superuser"):
                    user_cql.execute(query)
                with pytest.raises(Unauthorized, match="can only be run by a superuser"):
                    user_cql.execute(user_cql.prepare(query))


# A prepared statement already authorized for a role stops working once the role is no
# longer a superuser, although the authorized-prepared-statement cache skips check_access().
def test_toppartitions_prepared_loses_superuser(scylla_only, cql):
    with util.new_user(cql, with_superuser_privileges=True) as user:
        with util.new_session(cql, user) as user_cql:
            stmt = user_cql.prepare("EXECUTE COMMAND toppartitions WITH local = true AND duration = ?")
            user_cql.execute(stmt, [1])
            cql.execute(f"ALTER ROLE {user} WITH SUPERUSER = false")
            with pytest.raises(Unauthorized, match="can only be run by a superuser"):
                user_cql.execute(stmt, [1])


# Rows start with the host ID of the sampled node, since the driver picks the node a statement goes to.
def test_toppartitions_host_id(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        query = f"EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = '{keyspace}' AND table_name = '{cf}' AND duration = "
        assert cql.execute(query + "1").column_names[0] == 'host_id'
        rows = sample(cql, [table], query + "500")
        assert rows
        # cqlpy runs against a single node.
        host_id = cql.execute("SELECT host_id FROM system.local").one().host_id
        assert all(r.host_id == host_id for r in rows)


# INVOKE COMMAND, the spelling of Cassandra's CEP-38 implementation, is an alias.
def test_toppartitions_invoke_command(scylla_only, cql, test_keyspace):
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        keyspace, cf = table.split('.')
        rows = sample(cql, [table], f"invoke command toppartitions WITH local = true AND keyspace_name = '{keyspace}' "
                                    f"AND table_name = '{cf}' AND duration = 500")
        assert any(r.kind == 'read' and r.partition_key == '0' for r in rows)


# Dropping the keyspace of a UDF that an argument calls invalidates the prepared statement,
# so the dropped function is not run.
def test_toppartitions_prepared_udf_keyspace_dropped(scylla_only, cql):
    ks = util.unique_name()
    cql.execute(f"CREATE KEYSPACE {ks} WITH REPLICATION = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}")
    try:
        cql.execute(f"CREATE FUNCTION {ks}.one(x int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return 1'")
        stmt = cql.prepare(f"EXECUTE COMMAND toppartitions WITH local = true AND duration = {ks}.one(0)")
        cql.execute(stmt)
    finally:
        cql.execute(f"DROP KEYSPACE {ks}")
    with pytest.raises(InvalidRequest):
        cql.execute(stmt)


def test_describe_commands(scylla_only, cql):
    rows = {(r.name, r.parameter): (r.type, r.mandatory) for r in cql.execute("DESCRIBE COMMANDS")}
    assert rows[('toppartitions', 'local')] == ('boolean', True)
    assert rows[('toppartitions', 'keyspace_name')] == ('text', False)
    assert rows[('toppartitions', 'duration')] == ('int', False)
    # cqlsh prints create_statement for a DESCRIBE it does not know.
    usage = {r.create_statement for r in cql.execute("DESCRIBE COMMANDS")}
    assert "EXECUTE COMMAND toppartitions WITH local = <boolean> -- mandatory" in usage
    assert "EXECUTE COMMAND toppartitions WITH duration = <int>" in usage


# COMMANDS is a keyword only as the whole DESCRIBE target, and even then an existing object
# named commands is described as before.
def test_describe_commands_named_objects(scylla_only, cql, test_keyspace):
    def lists_commands(session, stmt):
        return ("toppartitions", "local") in {(r.name, r.parameter) for r in session.execute(stmt)}
    stmts = ("DESC commands", "DESC COMMANDS;", "DESC commands WITH INTERNALS")
    if cql.execute("SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = 'commands'").one():
        skip_env("a keyspace named commands already exists")
    cql.execute(f"CREATE TABLE {test_keyspace}.commands (pk int PRIMARY KEY)")
    try:
        cql.execute("CREATE KEYSPACE commands WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
        try:
            cql.execute("CREATE TABLE commands.t (pk int PRIMARY KEY)")
            assert "CREATE TABLE commands.t " in cql.execute("DESC commands.t").one().create_statement
            assert f"CREATE TABLE {test_keyspace}.commands " in cql.execute(f"DESC {test_keyspace}.commands").one().create_statement
            for stmt in stmts:
                row = cql.execute(stmt).one()
                assert "CREATE KEYSPACE commands " in row.create_statement and row.keyspace_name == "commands"
            # Prepared execution reuses the prepared metadata, so the columns must match it.
            assert "CREATE KEYSPACE commands " in cql.execute(cql.prepare("DESC commands")).one().create_statement
        finally:
            cql.execute("DROP KEYSPACE commands")
        for stmt in stmts:
            assert lists_commands(cql, stmt)
        with util.new_cql(cql) as session:
            session.execute(f"USE {test_keyspace}")
            for stmt in stmts:
                assert f"CREATE TABLE {test_keyspace}.commands " in session.execute(stmt).one().create_statement
    finally:
        cql.execute(f"DROP TABLE {test_keyspace}.commands")


# The audit log names the table only when both names are literals; with a bind marker
# neither is named, so table-scoped auditing still logs the statement.
def test_toppartitions_audit_names_table(scylla_only, cql, test_keyspace):
    config = lambda name: cql.execute(f"SELECT value FROM system.config WHERE name = '{name}'").one().value
    if "table" not in config("audit") or "ADMIN" not in config("audit_categories"):
        skip_env("ADMIN auditing to the audit table is not enabled")
    with util.new_test_table(cql, test_keyspace, "pk int PRIMARY KEY") as table:
        keyspace, cf = table.split('.')
        literal = f"EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = '{keyspace}' AND table_name = '{cf}' AND duration = 1"
        bound = f"EXECUTE COMMAND toppartitions WITH local = true AND keyspace_name = '{keyspace}' AND table_name = ? AND duration = 1"
        cql.execute(literal)
        cql.execute(cql.prepare(bound), [cf])
        # The audit keyspace's replication may exceed this single node.
        query = SimpleStatement("SELECT operation, keyspace_name, table_name FROM audit.audit_log WHERE category = 'ADMIN' ALLOW FILTERING",
                                consistency_level=ConsistencyLevel.ONE)
        expected = {(literal, keyspace, cf), (bound, "", "")}
        # A statement's audit entry is written, at CL ONE, before the statement completes.
        try:
            logged = {(r.operation, r.keyspace_name or "", r.table_name or "") for r in cql.execute(query)}
        except InvalidRequest:
            skip_env("audit table not configured")
        assert expected <= logged
