#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Global and local secondary indexes, ported from scylla-dtest
# secondary_indexes_test.py, one test per dtest. Like the dtests' prepare(),
# the clusters spread their nodes over three racks (one rack for a single
# node), the keyspace "ks" (or the dtest's own name) uses vnodes with the
# dtest's RF, and the session's statements default to QUORUM (ONE on a
# single node). The base tables and the index views use one compaction
# strategy, drawn at random once per process like the dtests'
# random_compaction_strategy().

import logging
import random
import re
import string
import time

import pytest
from cassandra import ConsistencyLevel, InvalidRequest, OperationTimedOut, WriteFailure
from cassandra.cluster import EXEC_PROFILE_DEFAULT
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy, WhiteListRoundRobinPolicy
from cassandra.query import BatchStatement, SimpleStatement

from test import DEBUG_MODES
from test.cluster.util import new_test_keyspace
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)

# The tables and index views use one compaction strategy, drawn at random once
# per process like the dtests' random_compaction_strategy().
COMPACTION = random.choice(["LeveledCompactionStrategy", "SizeTieredCompactionStrategy",
                            "TimeWindowCompactionStrategy", "IncrementalCompactionStrategy"])
RF3 = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
USE_FILTERING = ("Cannot execute this query as it might involve data filtering and thus may have unpredictable performance. "
                 "If you want to execute this query despite the performance unpredictability, use ALLOW FILTERING")
VNODES = {"tablets_mode_for_new_keyspaces": "disabled"}
# The dtests' cluster_options(enable_create_table_with_compact_storage=True).
COMPACT_STORAGE = {"enable_create_table_with_compact_storage": True}
LONG_TEXT_LENGTH = 8193
OVERSIZE_LENGTH = 66536
OVERSIZE_MESSAGE = "Key size too large|is longer than maximum"


async def prepare(manager: ScyllaClusterManager, session_rack=1, nodes=4, config=None):
    """The dtests' prepare(): the nodes spread over three racks, rack1 first
    (four nodes: two of them in rack1), and a session to a node of the given
    rack whose statements default to QUORUM."""
    racks = [f"rack{r + 1}" for r in range(3) for _ in range(nodes // 3 + (1 if r < nodes % 3 else 0))]
    # auto_snapshot: Scylla's default, as on the dtest nodes; test.py turns it off.
    servers = await manager.servers_add(nodes, config={**VNODES, "auto_snapshot": True, **(config or {})},
                                        property_file=[{"dc": "dc1", "rack": r} for r in racks])
    node = servers[racks.index(f"rack{session_rack}")]
    cql = manager.con_gen([node.ip_addr], load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy())).connect()
    cql.get_execution_profile(EXEC_PROFILE_DEFAULT).consistency_level = ConsistencyLevel.QUORUM
    return servers, cql


def create_ks(cql, name, rf):
    """The dtests' create_ks(): an RF keyspace the session then uses."""
    cql.execute(f"CREATE KEYSPACE {name} WITH replication={{'class':'NetworkTopologyStrategy', 'replication_factor':{rf}}}")
    cql.cluster.control_connection.wait_for_schema_agreement(wait_time=120)
    cql.execute(f"USE {name}")


async def prepare_ks(manager: ScyllaClusterManager, nodes, rf, keyspace_name="ks", user_table=False, session_rack=1, config=None):
    """The dtests' prepare(nodes=..., rf=...): the cluster, a session (CL
    QUORUM, ONE on a single node), the keyspace, and optionally the users
    table."""
    servers, cql = await prepare(manager, session_rack=session_rack, nodes=nodes, config=config)
    if nodes == 1:
        cql.get_execution_profile(EXEC_PROFILE_DEFAULT).consistency_level = ConsistencyLevel.ONE
    create_ks(cql, keyspace_name, rf)
    if user_table:
        create_users(cql, keyspace_name)
    return servers, cql


def create_cf(cql, table, key_type, columns=None, compaction=f"{{'class': '{COMPACTION}'}}", primary_key=None, compact_storage=False):
    """The dtests' create_cf(): with no columns, a (key, c, v) table;
    compaction None is create_cf()'s default (STCS). It waits for schema
    agreement and checks that the table was created by reading from it."""
    if columns is None:
        schema = f"key {key_type}, c varchar, v varchar, PRIMARY KEY(key, c)"
    elif primary_key:
        schema = f"key {key_type}" + "".join(f", {k} {v}" for k, v in columns.items()) + f", PRIMARY KEY({primary_key})"
    else:
        schema = f"key {key_type} PRIMARY KEY" + "".join(f", {k} {v}" for k, v in columns.items())
    if compaction is None:
        compaction = "{'class': 'SizeTieredCompactionStrategy', 'enabled': 'true'}"
    query = f"CREATE COLUMNFAMILY {table} ({schema}) WITH comment='test cf' AND compaction={compaction} AND compression = {{}}"
    if compact_storage:
        query += " AND COMPACT STORAGE"
    cql.execute(query)
    cql.cluster.control_connection.wait_for_schema_agreement(wait_time=120)
    cql.execute(f"SELECT * FROM {table} LIMIT 1")


def create_users(cql, ks):
    create_cf(cql, f"{ks}.users", "varchar", {"password": "varchar", "gender": "varchar", "session_token": "varchar",
                                              "state": "varchar", "birth_year": "bigint"})


def wait_for_view(cql, servers, ks, view, timeout=600):
    """Waits until every node reports the view built in view_build_status."""
    query = SimpleStatement(f"SELECT host_id, status FROM system_distributed.view_build_status "
                            f"WHERE keyspace_name = '{ks}' AND view_name = '{view}'",
                            consistency_level=ConsistencyLevel.ONE if len(servers) == 1 else ConsistencyLevel.QUORUM)
    deadline = time.time() + timeout
    while True:
        done = {r.host_id for r in cql.execute(query) if r.status == "SUCCESS"}
        if len(done) == len(servers):
            return
        assert time.time() < deadline, f"view {ks}.{view} is not built"
        time.sleep(0.5)


def create_and_build_index(cql, servers, ks, table, column, name, pk_name=None, compaction=COMPACTION):
    target = f"(({pk_name}), {column})" if pk_name else f"({column})"
    cql.execute(f"CREATE INDEX {name} ON {ks}.{table} {target}")
    if compaction:
        cql.execute(f"ALTER MATERIALIZED VIEW {ks}.{name}_index WITH compaction = {{'class': '{compaction}'}}")
    # As in the dtests: updates of a local index (pk_name) are synchronous
    # already, a global index view is altered to synchronous_updates.
    if not pk_name:
        cql.execute(f"ALTER MATERIALIZED VIEW {ks}.{name}_index WITH synchronous_updates = true")
    wait_for_view(cql, servers, ks, f"{name}_index")
    rows = cql.execute(f"SELECT * FROM system_schema.indexes WHERE keyspace_name = '{ks}' and table_name = '{table}' AND index_name = '{name}'")
    assert len(list(rows)) == 1


def rows(cql, query, cl=None):
    if cl is not None:
        query = SimpleStatement(query, consistency_level=cl)
    return [list(r) for r in cql.execute(query)]


def assert_all(cql, query, expected, cl=ConsistencyLevel.ONE, ignore_order=False, num_attempts=1, sleep_time=10):
    """The dtests' assert_all(): CL ONE unless given, retried sleep_time
    seconds apart."""
    for attempt in range(num_attempts):
        res = rows(cql, query, cl)
        if ignore_order:
            res, exp = sorted(res, key=repr), sorted(expected, key=repr)
        else:
            exp = expected
        if res == exp or attempt == num_attempts - 1:
            assert res == exp, f"{query}: expected {exp}, got {res}"
            return
        time.sleep(sleep_time)


def assert_none(cql, query, cl=None):
    """The dtests' assert_none(): the session's CL unless given."""
    res = rows(cql, query, cl)
    assert res == [], f"{query}: expected no rows, got {res}"


def assert_row_count(cql, table, expected, cl=ConsistencyLevel.ONE, num_attempts=1, sleep_time=10):
    assert_all(cql, f"SELECT count(*) FROM {table}", [[expected]], cl=cl, num_attempts=num_attempts, sleep_time=sleep_time)


def assert_invalid(cql, query, matching, expected=InvalidRequest):
    with pytest.raises(expected, match=matching):
        cql.execute(query)


def wait_for_schema_agreement(cql):
    """The dtests' tools.data.wait_for_schema_agreement(): the node's
    schema version is that of all its peers."""
    while True:
        local = list(cql.execute("SELECT schema_version FROM system.local WHERE key='local'"))[0]
        if all(peer == local for peer in cql.execute("SELECT schema_version FROM system.peers")):
            return
        time.sleep(1)


def generate_random_text(length=10):
    return "".join(random.choice(string.ascii_uppercase + string.digits) for _ in range(length))


def exclusive_session(manager: ScyllaClusterManager, server):
    cql = manager.con_gen([server.ip_addr], load_balancing_policy=WhiteListRoundRobinPolicy([server.ip_addr])).connect()
    return cql


Q = ConsistencyLevel.QUORUM
ALL = ConsistencyLevel.ALL
GATE = pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest gates on it in release mode only")


# Ported from scylla-dtest secondary_indexes_test.py::TestStaticSecondaryIndexes::test_query_data_with_index.
# An index on a static column, built on existing rows: queries by it alone,
# with the partition key, and with the clustering key (ALLOW FILTERING),
# deletions, TTL expiry, truncation, and counting rows of a partition, last
# by the partition key, clustering key and static column index together.
# The dtest is @unmark.next_gating in a dtest_full class.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize"], reason="scylla-dtest runs it nightly in release and debug modes only")
async def test_query_data_with_index(manager: ScyllaClusterManager):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3)
    create_cf(cql, "ks.statics", "text", {"ck": "text", "cs1": "text static"}, primary_key="key, ck")
    cql.execute("INSERT INTO statics (KEY, ck, cs1) VALUES ('abc1', 'val1', 'stat1');")
    cql.execute("INSERT INTO statics (KEY, ck, cs1) VALUES ('abc2', 'val2', 'stat2');")
    create_and_build_index(cql, servers, "ks", "statics", "cs1", "cs1_key")
    cql.execute("INSERT INTO statics (KEY, ck, cs1) VALUES ('abc3', 'val3', 'stat3');")
    cql.execute("INSERT INTO statics (KEY, ck, cs1) VALUES ('abc4', 'val4', 'stat3');")
    cql.execute("INSERT INTO statics (KEY, ck, cs1) VALUES ('abc5', 'val5', 'stat2');")

    assert_all(cql, "select count(*) from statics", [[5]], cl=Q)
    assert_all(cql, "select count(*) from statics where cs1='stat3'", [[2]], cl=Q, num_attempts=10)
    assert_all(cql, "select count(*) from statics where cs1='stat2'", [[2]], cl=Q)
    assert_all(cql, "select count(*) from statics where cs1='stat1'", [[1]], cl=Q)
    assert_all(cql, "select count(*) from statics where key='abc1' and cs1='stat1'", [[1]], cl=Q)
    assert_invalid(cql, "select count(*) from statics where ck='val1' and cs1='stat1'", "use ALLOW FILTERING")
    assert_all(cql, "select count(*) from statics where ck='val1' and cs1='stat1' ALLOW FILTERING", [[1]], cl=Q)
    assert_all(cql, "select count(*) from statics where cs1='stat2' and cs1='stat1' and key='abc2'", [[0]], cl=Q)

    cql.execute("DELETE FROM statics WHERE KEY='abc3';")
    assert_all(cql, "select count(*) from statics where cs1='stat3'", [[1]], cl=Q, num_attempts=10)

    cql.execute("UPDATE statics USING TTL 15 SET cs1='I will expire' WHERE key='abc5';")
    cql.execute("INSERT INTO statics (KEY, ck, cs1) VALUES ('abc6', 'val6', 'stat4') USING TTL 15;")
    assert_all(cql, "select count(*) from statics where cs1='I will expire'", [[1]], cl=Q, num_attempts=10, sleep_time=1)
    assert_all(cql, "select count(*) from statics where cs1='stat4'", [[1]], cl=Q)
    # As in the dtest: index rows share the base cell's expiry, so poll
    # rather than sleep a fixed TTL.
    assert_all(cql, "select count(*) from statics where cs1='stat4'", [[0]], cl=Q, num_attempts=20, sleep_time=1)
    assert_all(cql, "select count(*) from statics where cs1='I will expire'", [[0]], cl=Q)
    assert_all(cql, "select count(*) from statics where cs1='stat4'", [[0]], cl=Q)

    for s in servers:
        await manager.api.flush_all_keyspaces(s.ip_addr)
    cql.execute("TRUNCATE table statics")
    assert_all(cql, "select count(*) from statics", [[0]], cl=Q)
    assert_all(cql, "select count(*) from statics where cs1='stat3'", [[0]], cl=Q, num_attempts=10)
    assert_all(cql, "select count(*) from statics where cs1='stat2'", [[0]], cl=Q)

    cql.execute("INSERT INTO statics (KEY, ck, cs1) VALUES ('abc1', 'val1', 'stat1');")
    cql.execute("INSERT INTO statics (KEY, ck, cs1) VALUES ('abc2', 'val1', 'stat1');")
    cql.execute("INSERT INTO statics (KEY, ck) VALUES ('abc1', 'val2');")
    assert_all(cql, "select count(*) from statics where cs1='stat1'", [[3]], cl=Q, num_attempts=10)

    assert_all(cql, "select count(*) from statics where key='abc1' and ck='val1' and cs1='stat1'", [[1]], cl=Q, num_attempts=10)


# Ported from scylla-dtest secondary_indexes_test.py::TestSecondaryIndexes::test_agg_query_by_two_ck.
# The same, filtered by two clustering key columns, both indexed, one page
# row at a time.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_agg_query_by_two_ck(manager: ScyllaClusterManager):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3, user_table=True)
    cql.default_fetch_size = 1
    cql.execute("CREATE TABLE ks.t3(pk1 int, pk2 int, ck1 int, ck2 int, PRIMARY KEY((pk1, pk2), ck1, ck2))")
    cql.execute("INSERT INTO ks.t3(pk1, pk2, ck1, ck2) VALUES (1, 1, 1, 1)")
    cql.execute("INSERT INTO ks.t3(pk1, pk2, ck1, ck2) VALUES (1, 1, 1, 2)")
    cql.execute("INSERT INTO ks.t3(pk1, pk2, ck1, ck2) VALUES (1, 2, 1, 3)")
    assert_all(cql, "SELECT COUNT(*) FROM ks.t3 WHERE ck1 = 1 and ck2 in (1, 3) ALLOW FILTERING", [[2]], cl=Q)
    assert_all(cql, "SELECT AVG(pk2) FROM ks.t3 WHERE ck1 = 1 and ck2 in (1, 3) ALLOW FILTERING", [[1]], cl=Q)
    assert_all(cql, "SELECT MAX(ck2) FROM ks.t3 WHERE ck1 = 1 and ck2 in (1, 3) ALLOW FILTERING", [[3]], cl=Q)
    create_and_build_index(cql, servers, "ks", "t3", "ck1", "ck1_index")
    create_and_build_index(cql, servers, "ks", "t3", "ck2", "ks_t3")
    assert_all(cql, "SELECT COUNT(*) FROM ks.t3 WHERE ck1 = 1 and ck2 in (1, 3) ALLOW FILTERING", [[2]], cl=Q)
    assert_all(cql, "SELECT COUNT(*) FROM ks.t3 WHERE ck1 = 1 and ck2 >= 1 ALLOW FILTERING", [[3]], cl=Q)
    cql.execute("INSERT INTO ks.t3(pk1, pk2, ck1, ck2) VALUES (2, 1, 2, 1)")
    cql.execute("INSERT INTO ks.t3(pk1, pk2, ck1, ck2) VALUES (2, 2, 1, 4)")
    assert_all(cql, "SELECT COUNT(*) FROM ks.t3 WHERE ck1 = 2 and ck2 in (1, 3) ALLOW FILTERING", [[1]], cl=Q)
    assert_all(cql, "SELECT SUM(pk2) FROM ks.t3 WHERE ck1 = 1 and ck2 > 1 ALLOW FILTERING", [[5]], cl=Q)
    assert_all(cql, "SELECT AVG(pk1) FROM ks.t3 WHERE ck1 = 2 and ck2 >= 1 ALLOW FILTERING", [[2]], cl=Q)


USERS = [("user1", "ch@ngem3a", "f", "TX", 1968), ("user2", "ch@ngem3b", "m", "CA", 1971),
         ("user3", "ch@ngem3c", "f", "FL", 1978), ("user4", "ch@ngem3d", "m", "TX", 1974)]


def insert_users(cql, ks, users):
    for u in users:
        cql.execute(f"INSERT INTO {ks}.users (KEY, password, gender, state, birth_year) VALUES ('{u[0]}', '{u[1]}', '{u[2]}', '{u[3]}', {u[4]});")


def config_keyspace(cql, servers, ks, table, index_column, index_name, ks_create=True):
    """TestSecondaryIndexes.config_keyspace(): (optionally an RF=1 keyspace,)
    a (key text, col1 text) table and a global index on it."""
    if ks_create:
        create_ks(cql, ks, 1)
    create_cf(cql, f"{ks}.{table}", "text", {"col1": "text"})
    create_and_build_index(cql, servers, ks, table, index_column, index_name)


# Ported from scylla-dtest secondary_indexes_test.py::TestSecondaryIndexes::test_insert_data_after_recreating_ks.
# Ten times, the keyspace with an indexed table is dropped and created again
# (RF=1) and rows written right after it are all found through the index.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_insert_data_after_recreating_ks(manager: ScyllaClusterManager):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3)
    config_keyspace(cql, servers, "ks", "cf", "col1", "col1_key", ks_create=False)
    for i in range(10):
        logger.debug(f"round {i}")
        cql.execute("DROP KEYSPACE ks")
        config_keyspace(cql, servers, "ks", "cf", "col1", "col1_key")
        for r in range(10):
            cql.execute(f"INSERT INTO ks.cf (key, col1) VALUES ('{r}','asdf');")
        wait_for_schema_agreement(cql)
        assert_all(cql, "select count(*) from ks.cf WHERE col1='asdf'", [[10]], cl=Q, num_attempts=60, sleep_time=1)


# Ported from scylla-dtest secondary_indexes_test.py::TestSecondaryIndexes::test_insert_data_after_recreating_cf.
# Ten times, the indexed table is dropped and created again and rows written
# right after it are all found through the index.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_insert_data_after_recreating_cf(manager: ScyllaClusterManager):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3)
    config_keyspace(cql, servers, "ks", "cf", "col1", "col1_key", ks_create=False)
    for r in range(10):
        cql.execute(f"INSERT INTO ks.cf (key, col1) VALUES ('{r}','asdf');")
    for i in range(10):
        logger.debug(f"round {i}")
        deadline = time.time() + 120
        while True:
            try:
                cql.execute("DROP COLUMNFAMILY ks.cf")
                break
            except OperationTimedOut:
                assert time.time() < deadline
            except InvalidRequest:
                break
        wait_for_schema_agreement(cql)
        config_keyspace(cql, servers, "ks", "cf", "col1", "col1_key", ks_create=False)
        for r in range(10):
            cql.execute(f"INSERT INTO ks.cf (key, col1) VALUES ('{r}','asdf');")
        wait_for_schema_agreement(cql)
        assert_all(cql, "select count(*) from ks.cf WHERE col1='asdf'", [[10]], cl=Q, num_attempts=60, sleep_time=1)


def execute_and_assert(manager, servers, operation, cql_string, table, column, cql, value_length, expect_message, local):
    """The dtests' execute_and_assert(): the statement succeeds and the value
    is read back whole (through the local index when local), or it fails
    with expect_message (in a node's log, for a WriteFailure)."""
    try:
        operation()
        if local:
            stmt = f"select {column} from {table} where a=0 and {column}='{'X' * value_length}'"
        else:
            stmt = f"select {column} from {table}"
        result = list(cql.execute(stmt))
        res_length = len(next(iter(result[0]))) if result else 0
        if value_length == OVERSIZE_LENGTH:
            assert False, f"Expecting query {cql_string} to be invalid"
        assert value_length == res_length, f"Expecting value length is {value_length}, received {res_length}. Result: {result}"
    except AssertionError:
        raise
    except WriteFailure:
        if not expect_message:
            raise
        return "write_failure"
    except Exception as e:  # noqa: BLE001
        if not expect_message or not re.search(expect_message, str(e)):
            raise
    return None


async def insert_row_with_long_value(manager, servers, cql, create_table_cql, create_index_cql, insert_cql, column, value_length,
                                     expect_message, local):
    """The dtests' insert_row_with_long_value(): a new table and its index;
    the insert of the value alone, then in a batch."""
    table = "table_" + str(round(time.time() * 1000, None))
    cql.execute(create_table_cql % (table, {"class": COMPACTION}))
    cql.execute(create_index_cql % table)
    value = "X" * value_length
    insert = insert_cql % table
    prepared = cql.prepare(insert)
    batch = BatchStatement()
    batch.add(prepared, [value])
    for op in [lambda: cql.execute(prepared, [value]), lambda: cql.execute(batch)]:
        if execute_and_assert(manager, servers, op, insert, table, column, cql, value_length, expect_message, local) == "write_failure":
            found = False
            for s in servers:
                log = await manager.server_open_log(s.server_id)
                if await log.grep(expect_message):
                    found = True
                    break
            assert found, f'Expected that failure reason is "{expect_message}", but the message wasn\'t found in the log'


# Ported from scylla-dtest secondary_indexes_test.py::TestSecondaryIndexes::test_long_indexed_values.
# 8193-byte values of globally indexed regular, clustering, partition key,
# compact storage and static columns are written, alone and in a batch, and
# read back.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_long_indexed_values(manager: ScyllaClusterManager):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3, config=COMPACT_STORAGE)
    for create_table, create_index_cql, insert, column in [
            ("CREATE TABLE %s(a int, b int, c varchar, PRIMARY KEY (a)) WITH compaction = %s", "CREATE INDEX ON %s(c)",
             "INSERT INTO %s (a, b, c) VALUES (0, 0, ?)", "c"),
            ("CREATE TABLE %s(a int, b text, c int, PRIMARY KEY (a, b)) WITH compaction = %s", "CREATE INDEX ON %s(b)",
             "INSERT INTO %s (a, b, c) VALUES (0, ?, 0)", "b"),
            ("CREATE TABLE %s(a text, b int, c int, PRIMARY KEY ((a, b))) WITH compaction = %s", "CREATE INDEX ON %s(a)",
             "INSERT INTO %s (a, b, c) VALUES (?, 0, 0)", "a"),
            ("CREATE TABLE %s(a int, b text, PRIMARY KEY (a)) WITH COMPACT STORAGE and compaction = %s", "CREATE INDEX ON %s(b)",
             "INSERT INTO %s (a, b) VALUES (0, ?)", "b"),
            ("CREATE TABLE %s(a int, b int, c text static, PRIMARY KEY (a, b)) WITH compaction = %s", "CREATE INDEX ON %s(c)",
             "INSERT INTO %s (a, b, c) VALUES (0, 0, ?)", "c")]:
        await insert_row_with_long_value(manager, servers, cql, create_table, create_index_cql, insert, column,
                                         LONG_TEXT_LENGTH, None, local=False)


def validate_truncated_entries(manager, servers, ks, names):
    """The truncation of the table and of the index views is recorded in
    system.truncated, not in system.local, on every node."""
    for s in servers:
        node_cql = exclusive_session(manager, s)
        try:
            for name, kind in names:
                _id = list(node_cql.execute(f"SELECT id FROM system_schema.{kind}s WHERE keyspace_name='{ks}' and {kind}_name='{name}'"))[0][0]
                truncated = [list(r) for r in node_cql.execute(f"SELECT truncated_at FROM system.truncated WHERE table_uuid={_id}")]
                assert truncated[0], "Expected truncated entry in the system.truncated table, but it's not found"
                assert [list(r) for r in node_cql.execute("SELECT truncated_at FROM system.local")] == [[None]], \
                    "Not expected truncated entry in the system.local table, but it's found"
        finally:
            node_cql.cluster.shutdown()


# Ported from scylla-dtest secondary_indexes_test.py::TestSecondaryIndexes::test_truncate_base.
# Truncating a base table with two global indexes, its data in sstables and
# in the cache, empties the indexes too; the truncations are recorded in
# system.truncated on every node, also after new writes.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_truncate_base(manager: ScyllaClusterManager):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3)
    create_cf(cql, "tbl", "uuid", {"c0": "text", "c1": "text", "c2": "text"})
    index_names = {"ix_tbl_c0": "c0", "ix_tbl_c1": "c1"}
    for name, column in index_names.items():
        create_and_build_index(cql, servers, "ks", "tbl", column, name)

    def create_data():
        for c0, c1 in [("a", "b"), ("a", "b"), ("q", "b"), ("a", "e"), ("a", "e")]:
            cql.execute(f"INSERT INTO tbl (key, c0, c1) values (uuid(), '{c0}', '{c1}')")

    create_data()
    for s in servers:
        await manager.api.flush_all_keyspaces(s.ip_addr)
    assert_all(cql, "SELECT count(*) FROM tbl WHERE c0 = 'a'", [[4]], cl=Q)
    assert_row_count(cql, "tbl", 5)
    cql.execute("TRUNCATE table tbl")
    assert_row_count(cql, "tbl", 0)
    assert_all(cql, "SELECT count(*) FROM tbl WHERE c0 = 'a'", [[0]], cl=Q)
    assert_all(cql, "SELECT count(*) FROM tbl WHERE c1 = 'b'", [[0]], cl=Q)
    names = [("tbl", "table")] + [(f"{name}_index", "view") for name in index_names]
    validate_truncated_entries(manager, servers, "ks", names)
    create_data()
    validate_truncated_entries(manager, servers, "ks", names)


# Ported from scylla-dtest secondary_indexes_test.py::TestSecondaryIndexes::test_delete_indexed_rows.
# Deleted rows are gone from the base table, from the queries by a global
# index and from the index view.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_delete_indexed_rows(manager: ScyllaClusterManager):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3, session_rack=2)
    create_cf(cql, "cf", "int", {"b": "int"})
    create_and_build_index(cql, servers, "ks", "cf", "b", "b_index")
    num_rows = 100
    for i in range(num_rows):
        cql.execute(f"INSERT INTO ks.cf (key, b) VALUES ({i}, {i + 100})")
    deleted = range(30, 40)
    for i in deleted:
        cql.execute(f"DELETE FROM cf WHERE key = {i}")
    assert_row_count(cql, "cf", num_rows - len(deleted), cl=ALL, num_attempts=60, sleep_time=1)
    for i in range(num_rows):
        if i in deleted:
            assert_none(cql, f"select key, b from cf where key={i}", cl=ALL)
            assert_none(cql, f"select key, b from cf where b={i + 100}", cl=ALL)
        else:
            assert_all(cql, f"select key, b from cf where key={i}", [[i, i + 100]], cl=ALL)
            assert_all(cql, f"select key, b from cf where b={i + 100}", [[i, i + 100]], cl=ALL)
    assert_row_count(cql, "b_index_index", num_rows - len(deleted), cl=ALL)


def local_config_keyspace(cql, servers, ks, table, index_column, index_name, pk_name, ks_create=True, global_index_name=None):
    """TestLocalIndexes.config_keyspace(): (optionally an RF=1 keyspace,) a
    (key, c, v) table with create_cf()'s default compaction, a local index,
    and optionally a global index on the same column."""
    if ks_create:
        create_ks(cql, ks, 1)
    cql.execute(f"USE {ks}")
    create_cf(cql, f"{ks}.{table}", "text", compaction=None)
    create_and_build_index(cql, servers, ks, table, index_column, index_name, pk_name=pk_name, compaction=None)
    if global_index_name:
        create_and_build_index(cql, servers, ks, table, index_column, global_index_name, compaction=None)


# Ported from scylla-dtest secondary_indexes_test.py::TestLocalIndexes::test_query_data_created_before_local_index.
# Local indexes built on existing rows find them, by partition key, and the
# rows inserted later.
@pytest.mark.tier3
@GATE
async def test_query_data_created_before_local_index(manager: ScyllaClusterManager):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3, user_table=True)
    insert_users(cql, "ks", USERS[:2])
    for column in ["gender", "state", "birth_year"]:
        create_and_build_index(cql, servers, "ks", "users", column, f"{column}_key", pk_name="key")
    insert_users(cql, "ks", USERS[2:])
    assert_all(cql, "select count(*) from users", [[4]], cl=Q)
    assert_all(cql, "select count(*) from users where key='user4' and state='TX'", [[1]], cl=Q)
    assert_all(cql, "select count(*) from users where key='user2' and state='CA'", [[1]], cl=Q)


# Ported from scylla-dtest secondary_indexes_test.py::TestLocalIndexes::test_insert_data_after_recreating_ks_with_local_index.
# Ten times, the keyspace with a locally indexed table is dropped and created
# again (RF=1) and rows written right after it are all found through the
# local index.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_insert_data_after_recreating_ks_with_local_index(manager: ScyllaClusterManager):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3)
    local_config_keyspace(cql, servers, "ks", "cf", "v", "v_ind", "key", ks_create=False)
    for i in range(10):
        logger.debug(f"round {i}")
        cql.execute("DROP KEYSPACE ks")
        local_config_keyspace(cql, servers, "ks", "cf", "v", "v_ind", "key")
        for r in range(10):
            cql.execute(f"INSERT INTO ks.cf (key, c, v) VALUES ('{r}', '{generate_random_text()}','asdf')")
        wait_for_schema_agreement(cql)
        for r in range(10):
            assert_all(cql, f"select count(*) from ks.cf WHERE key='{r}' and v='asdf'", [[1]], cl=Q, num_attempts=60, sleep_time=1)


# Ported from scylla-dtest secondary_indexes_test.py::TestLocalIndexes::test_local_indexed_values.
# Values of locally indexed regular, clustering and compact storage columns:
# longer than 64 KiB, they are refused, alone and in a batch; 8193 bytes
# long, they are written and found through the local index.
@pytest.mark.tier3
@GATE
@pytest.mark.parametrize("value_length,expect_message", [(OVERSIZE_LENGTH, OVERSIZE_MESSAGE), (LONG_TEXT_LENGTH, None)],
                         ids=["oversize", "long"])
async def test_local_indexed_values(manager: ScyllaClusterManager, value_length, expect_message):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3, config=COMPACT_STORAGE)
    for create_table, create_index_cql, insert, column in [
            ("CREATE TABLE %s(a int, b int, c varchar, PRIMARY KEY (a)) WITH compaction = %s", "CREATE INDEX ON %s ((a), c)",
             "INSERT INTO %s (a, b, c) VALUES (0, 0, ?)", "c"),
            ("CREATE TABLE %s(a int, b text, c int, PRIMARY KEY (a, b)) WITH compaction = %s", "CREATE INDEX ON %s ((a), b)",
             "INSERT INTO %s (a, b, c) VALUES (0, ?, 0)", "b"),
            ("CREATE TABLE %s(a int, b text, PRIMARY KEY (a)) WITH COMPACT STORAGE and compaction = %s", "CREATE INDEX ON %s ((a), b)",
             "INSERT INTO %s (a, b) VALUES (0, ?)", "b")]:
        await insert_row_with_long_value(manager, servers, cql, create_table, create_index_cql, insert, column,
                                         value_length, expect_message, local=True)


# Ported from scylla-dtest secondary_indexes_test.py::TestLocalIndexes::test_delete_local_indexed_rows.
# Deleted rows are gone from the base table, from the queries by partition
# key and a local index, and from the index view.
@pytest.mark.tier3
@GATE
async def test_delete_local_indexed_rows(manager: ScyllaClusterManager):
    servers, cql = await prepare_ks(manager, nodes=4, rf=3, session_rack=2)
    create_cf(cql, "cf", "int", {"b": "int"})
    create_and_build_index(cql, servers, "ks", "cf", "b", "b_index", pk_name="key")
    num_rows = 100
    for i in range(num_rows):
        cql.execute(f"INSERT INTO ks.cf (key, b) VALUES ({i}, {i + 100})")
    deleted = range(30, 40)
    for i in deleted:
        cql.execute(f"DELETE FROM cf WHERE key = {i}")
    assert_row_count(cql, "cf", num_rows - len(deleted), cl=ALL, num_attempts=60, sleep_time=1)
    for i in range(num_rows):
        query = f"select key, b from cf where key={i} and b={i + 100}"
        if i in deleted:
            assert_none(cql, query, cl=ALL)
        else:
            assert_all(cql, query, [[i, i + 100]], cl=ALL)
    assert_row_count(cql, "b_index_index", num_rows - len(deleted), cl=ALL)


MULTI_INDEX_RECS = [["AAA1", "AAAA", 0], ["AAA2", "AAAA", 100], ["AAA3", "XXXX", 0], ["AAA4", "XXXX", 100],
                    ["AAA5", "AAAA", 0], ["AAA6", "AAAA", 100], ["AAA7", "XXXX", 0], ["AAA8", "XXXX", 100]]


async def prepare_for_multi_index_test(manager):
    """The dtests' _prepare_for_multi_index_test(): a table with two
    indexes, whose views keep the default compaction, and eight rows."""
    servers, cql = await prepare_ks(manager, nodes=4, rf=3)
    cql.execute("CREATE TABLE test_table (row varchar PRIMARY KEY, name varchar, value int);")
    create_and_build_index(cql, servers, "ks", "test_table", "name", "name_idx", compaction=None)
    create_and_build_index(cql, servers, "ks", "test_table", "value", "value_idx", compaction=None)
    insert = cql.prepare("INSERT INTO test_table (row, name, value) VALUES (?, ?, ?)")
    for rec in MULTI_INDEX_RECS:
        cql.execute(insert, rec)
    return cql


def matching(name=None, value=None):
    return [r for r in MULTI_INDEX_RECS if name in (None, r[1]) and value in (None, r[2])]


# Ported from scylla-dtest secondary_indexes_test.py::TestMultipleSecondaryIndexes::test_multy_secondary_query_with_pk.
# Queries with the partition key and one or two indexed columns.
@GATE
async def test_multy_secondary_query_with_pk(manager: ScyllaClusterManager):
    cql = await prepare_for_multi_index_test(manager)
    assert_invalid(cql, "SELECT * FROM test_table WHERE row='AAA1' and name='AAAA' and value=0", USE_FILTERING)
    for where in ["row='AAA1' and name='AAAA' and value=0 ALLOW FILTERING", "row='AAA1' and name='AAAA'",
                  "row='AAA1' and value=0", "row='AAA1'"]:
        assert_all(cql, f"SELECT * FROM test_table WHERE {where}", [["AAA1", "AAAA", 0]], ignore_order=True, cl=Q)


async def node_action_after_index_build(manager: ScyllaClusterManager, node_action, nodes, local):
    """The dtests' _node_action_after_index_build(): 1000 rows (key, b = key + 1000)
    written at QUORUM, a (global or local) index on b built, then the last node
    of rack1 stopped, removed, decommissioned, or a new node added to rack1;
    every row is still found by the index at QUORUM, and the index view has
    all the rows."""
    num_rows = 1000
    servers, cql = await prepare(manager, session_rack=2, nodes=nodes)
    # The last node of rack1 (prepare() puts rack1's nodes first).
    node2 = servers[nodes // 3 + (1 if nodes % 3 else 0) - 1]
    async with new_test_keyspace(manager, RF3) as ks:
        create_cf(cql, f"{ks}.cf", "int", {"b": "int"})
        statement = cql.prepare(f"INSERT INTO {ks}.cf (key, b) VALUES (?, ?)")
        statement.consistency_level = Q
        execute_concurrent_with_args(cql, statement, [[k, k + num_rows] for k in range(num_rows)])
        create_and_build_index(cql, servers, ks, "cf", "b", "b_index", pk_name="key" if local else None)

        if node_action == "stop":
            await manager.server_stop_gracefully(node2.server_id)
        elif node_action == "remove":
            await manager.server_stop(node2.server_id, convict=False)
            first = next(s for s in servers if s.server_id != node2.server_id)
            await manager.remove_node(first.server_id, node2.server_id)
        elif node_action == "decommission":
            await manager.decommission_node(node2.server_id)
        else:
            await manager.server_add(config={"tablets_mode_for_new_keyspaces": "disabled"}, property_file={"dc": "dc1", "rack": "rack1"})

        stmt = ("SELECT key FROM {ks}.cf WHERE key = {key} AND b = {value}" if local
                else "SELECT key FROM {ks}.cf WHERE b = {value}")
        for attempt in range(60):
            try:
                for i in range(num_rows):
                    assert_all(cql, stmt.format(ks=ks, key=i, value=i + num_rows), [[i]], cl=Q)
                break
            except Exception:
                if attempt == 59:
                    raise
                time.sleep(1)
        assert len(rows(cql, f"SELECT * FROM {ks}.b_index_index", cl=Q)) == num_rows


# Ported from scylla-dtest secondary_indexes_test.py::TestSecondaryIndexes::test_stop_node_after_index_build.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_stop_node_after_index_build(manager: ScyllaClusterManager):
    await node_action_after_index_build(manager, "stop", nodes=4, local=False)


# Ported from scylla-dtest secondary_indexes_test.py::TestSecondaryIndexes::test_remove_node_after_index_build.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_remove_node_after_index_build(manager: ScyllaClusterManager):
    await node_action_after_index_build(manager, "remove", nodes=4, local=False)


# Ported from scylla-dtest secondary_indexes_test.py::TestSecondaryIndexes::test_decommission_node_after_index_build.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_decommission_node_after_index_build(manager: ScyllaClusterManager):
    await node_action_after_index_build(manager, "decommission", nodes=4, local=False)


# Ported from scylla-dtest secondary_indexes_test.py::TestSecondaryIndexes::test_add_node_after_index_build.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_add_node_after_index_build(manager: ScyllaClusterManager):
    await node_action_after_index_build(manager, "add", nodes=3, local=False)


# Ported from scylla-dtest secondary_indexes_test.py::TestLocalIndexes::test_stop_node_after_local_index_build.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_stop_node_after_local_index_build(manager: ScyllaClusterManager):
    await node_action_after_index_build(manager, "stop", nodes=4, local=True)


# Ported from scylla-dtest secondary_indexes_test.py::TestLocalIndexes::test_remove_node_after_local_index_build.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_remove_node_after_local_index_build(manager: ScyllaClusterManager):
    await node_action_after_index_build(manager, "remove", nodes=4, local=True)


# Ported from scylla-dtest secondary_indexes_test.py::TestLocalIndexes::test_decommission_node_after_local_index_build.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_decommission_node_after_local_index_build(manager: ScyllaClusterManager):
    await node_action_after_index_build(manager, "decommission", nodes=4, local=True)


# Ported from scylla-dtest secondary_indexes_test.py::TestLocalIndexes::test_add_node_after_local_index_build.
@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest runs it nightly in release mode only")
async def test_add_node_after_local_index_build(manager: ScyllaClusterManager):
    await node_action_after_index_build(manager, "add", nodes=3, local=True)

