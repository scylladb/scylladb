# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

import pytest
import re
from contextlib import ExitStack
from cassandra import ConsistencyLevel, WriteFailure
from cassandra.protocol import InvalidRequest
from cassandra.query import SimpleStatement

from test.cqlpy.cluster_specs import CqlpyNode, use_cluster
from test.cqlpy.util import config_value_context, new_test_table, ScyllaMetrics

pytestmark = [use_cluster(CqlpyNode), pytest.mark.usefixtures("cql_test_connection"), pytest.mark.cql_api]

# All tests in this file are Scylla-only. In ScyllaDB, guardrails apply to all
# roles (users), whereas in Cassandra, they are not applied to the
# system user or superuser. Due to this difference, these tests will
# not pass with Cassandra, so let's mark them all scylla_only with an
# autouse fixture:
@pytest.fixture(scope="function", autouse=True)
def all_tests_are_scylla_only(scylla_only):
    pass

@pytest.fixture(scope="module")
def test_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, v int") as table:
        yield table

@pytest.fixture(scope="module")
def counter_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int PRIMARY KEY, c counter") as table:
        yield table

WRITES_METRIC = "scylla_cql_writes_per_consistency_level"
WARNED_METRIC = "scylla_cql_write_consistency_levels_warned_violations"
DISALLOWED_METRIC = "scylla_cql_write_consistency_levels_disallowed_violations"

def get_metric(cql, name, cl=None):
    labels = {"consistency_level": ConsistencyLevel.value_to_name[cl]} if cl is not None else None
    return ScyllaMetrics.query(cql).get(name, labels=labels) or 0

def check_warned(cql, query, cl=ConsistencyLevel.ONE, config_value=None):
    with config_value_context(cql, "write_consistency_levels_warned", config_value or ConsistencyLevel.value_to_name[cl]):
        before_writes = get_metric(cql, WRITES_METRIC, cl)
        before_warned = get_metric(cql, WARNED_METRIC)

        ret = cql.execute(SimpleStatement(query, consistency_level=cl))

        after_writes = get_metric(cql, WRITES_METRIC, cl)
        after_warned = get_metric(cql, WARNED_METRIC)
        assert after_writes > before_writes
        assert after_warned > before_warned
        assert len(ret.response_future.warnings) > 0
        cl_name = ConsistencyLevel.value_to_name[cl]
        warning = "\n".join(ret.response_future.warnings)
        assert re.search(f"{cl_name}.*write_consistency_levels_warned.*not recommended", warning)

def check_disallowed(cql, query, cl=ConsistencyLevel.ONE, config_value=None):
    cl_name = ConsistencyLevel.value_to_name[cl]
    with config_value_context(cql, "write_consistency_levels_disallowed", config_value or cl_name):
        before_writes = get_metric(cql, WRITES_METRIC, cl)
        before_disallowed = get_metric(cql, DISALLOWED_METRIC)

        # Verify the error mentions the guardrail name and that the CL is forbidden.
        with pytest.raises(InvalidRequest, match=f"{cl_name}.*forbidden.*write_consistency_levels_disallowed"):
            cql.execute(SimpleStatement(query, consistency_level=cl))

        after_writes = get_metric(cql, WRITES_METRIC, cl)
        after_disallowed = get_metric(cql, DISALLOWED_METRIC)
        assert after_writes > before_writes
        assert after_disallowed > before_disallowed

def check_no_warning(cql, query, cl=ConsistencyLevel.ONE,
                     warned="", disallowed="", is_write=True):
    with ExitStack() as config:
        config.enter_context(config_value_context(cql, "write_consistency_levels_warned", warned))
        config.enter_context(config_value_context(cql, "write_consistency_levels_disallowed", disallowed))
        before_writes = get_metric(cql, WRITES_METRIC, cl)
        before_warned = get_metric(cql, WARNED_METRIC)
        before_disallowed = get_metric(cql, DISALLOWED_METRIC)

        ret = cql.execute(SimpleStatement(query, consistency_level=cl))

        after_writes = get_metric(cql, WRITES_METRIC, cl)
        after_warned = get_metric(cql, WARNED_METRIC)
        after_disallowed = get_metric(cql, DISALLOWED_METRIC)
        if is_write:
            assert after_writes > before_writes, f"Expected {WRITES_METRIC} for {ConsistencyLevel.value_to_name[cl]} to increase, but got {before_writes} -> {after_writes}"
        assert after_warned == before_warned
        assert after_disallowed == before_disallowed
        assert ret.response_future.warnings is None

def check_guardrailed(cql, query):
    check_warned(cql, query)
    check_disallowed(cql, query)

def test_write_cl_insert(cql, test_table):
    check_guardrailed(cql, f"INSERT INTO {test_table} (pk, v) VALUES (1, 1)")

def test_write_cl_update(cql, test_table):
    check_guardrailed(cql, f"UPDATE {test_table} SET v = 2 WHERE pk = 1")

def test_write_cl_delete(cql, test_table):
    check_guardrailed(cql, f"DELETE FROM {test_table} WHERE pk = 1")

def test_write_cl_conditional_insert(cql, test_table):
    check_guardrailed(cql, f"INSERT INTO {test_table} (pk, v) VALUES (5, 5) IF NOT EXISTS")

def test_write_cl_counter(cql, counter_table):
    check_guardrailed(cql, f"UPDATE {counter_table} SET c = c + 1 WHERE pk = 1")

def test_write_cl_select_not_affected(cql, test_table):
    check_no_warning(cql, f"SELECT * FROM {test_table} WHERE pk = 1", cl=ConsistencyLevel.QUORUM, warned="QUORUM", is_write=False)

def test_write_cl_logged_batch(cql, test_table):
    check_guardrailed(cql, f"""
        BEGIN BATCH
            INSERT INTO {test_table} (pk, v) VALUES (2, 2);
            UPDATE {test_table} SET v = 3 WHERE pk = 3;
        APPLY BATCH
    """)

def test_write_cl_unlogged_batch(cql, test_table):
    check_guardrailed(cql, f"""
        BEGIN UNLOGGED BATCH
            INSERT INTO {test_table} (pk, v) VALUES (4, 4);
            UPDATE {test_table} SET v = 5 WHERE pk = 5;
        APPLY BATCH
    """)

def test_write_cl_conditional_batch(cql, test_table):
    check_guardrailed(cql, f"""
        BEGIN BATCH
            INSERT INTO {test_table} (pk, v) VALUES (4, 4) IF NOT EXISTS;
        APPLY BATCH
    """)

def test_write_cl_no_warning(cql, test_table):
    check_no_warning(cql, f"INSERT INTO {test_table} (pk, v) VALUES (4, 4)", cl=ConsistencyLevel.ALL, warned="QUORUM", disallowed="ANY")

def test_write_cl_empty_config(cql, test_table):
    check_no_warning(cql, f"INSERT INTO {test_table} (pk, v) VALUES (4, 4)", warned="", disallowed="")

def test_write_cl_invalid_level_rejected(cql):
    with ExitStack() as config:
        with pytest.raises(WriteFailure):
            config.enter_context(config_value_context(cql, "write_consistency_levels_disallowed", "INVALID_CL, ANY"))

def test_write_cl_multiple_warned_levels(cql, test_table):
    """Verify that setting multiple consistency levels in the warned
    list works correctly: each listed CL triggers a warning metric
    while unlisted CLs are unaffected."""
    query = f"INSERT INTO {test_table} (pk, v) VALUES (1, 1)"
    config = "ANY,QUORUM"
    check_warned(cql, query, cl=ConsistencyLevel.ANY, config_value=config)
    check_warned(cql, query, cl=ConsistencyLevel.QUORUM, config_value=config)
    check_no_warning(cql, query, cl=ConsistencyLevel.ALL, warned=config)

def test_write_cl_multiple_disallowed_levels(cql, test_table):
    """Verify that setting multiple consistency levels in the disallowed
    list works correctly: each listed CL is rejected while unlisted CLs
    are unaffected."""
    query = f"INSERT INTO {test_table} (pk, v) VALUES (1, 1)"
    config = "ALL,ANY"
    check_disallowed(cql, query, cl=ConsistencyLevel.ALL, config_value=config)
    check_disallowed(cql, query, cl=ConsistencyLevel.ANY, config_value=config)
    check_no_warning(cql, query, cl=ConsistencyLevel.QUORUM, disallowed=config)

def test_write_cl_internal_writes_not_affected(cql, test_keyspace, test_table):
    """Verify that disallowing ONE does not reject internal writes, such as
    Raft persisting its log, which are written at ONE. Reproduces SCYLLADB-5525."""
    with config_value_context(cql, "write_consistency_levels_disallowed", "ONE"):
        with pytest.raises(InvalidRequest, match="ONE.*forbidden.*write_consistency_levels_disallowed"):
            cql.execute(SimpleStatement(f"INSERT INTO {test_table} (pk, v) VALUES (1, 1)", consistency_level=ConsistencyLevel.ONE))
        with new_test_table(cql, test_keyspace, "p int PRIMARY KEY"):
            pass
    with new_test_table(cql, test_keyspace, "p int PRIMARY KEY"):
        pass

def test_write_cl_internal_tracing_not_affected(cql, test_table):
    """Verify that disallowing ANY does not reject the internal writes that
    record a trace, which are written at ANY. Reproduces SCYLLADB-5525."""
    with config_value_context(cql, "write_consistency_levels_disallowed", "ANY"):
        with pytest.raises(InvalidRequest, match="ANY.*forbidden.*write_consistency_levels_disallowed"):
            cql.execute(SimpleStatement(f"INSERT INTO {test_table} (pk, v) VALUES (1, 1)", consistency_level=ConsistencyLevel.ANY))
        cql.execute(f"INSERT INTO {test_table} (pk, v) VALUES (1, 1)", trace=True).get_query_trace(max_wait_sec=60)
