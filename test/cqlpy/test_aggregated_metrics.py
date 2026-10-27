# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for the aggregated_metrics cluster config option (SCYLLADB-4254): whether a table reports
# per-table metrics aggregated across shards, overriding enable_node_aggregated_table_metrics.

import time

import pytest
from cassandra.protocol import InvalidRequest

from .util import new_test_keyspace, new_test_table, new_secondary_index, new_materialized_view, index_table_name, ScyllaMetrics

def config_value(cql, name):
    return cql.execute(f"SELECT value FROM system.config WHERE name = '{name}'").one().value

# Per-shard reporting registers the same metrics whatever aggregated_metrics says, and the
# tests expect the default to report them.
@pytest.fixture(scope="module", autouse=True)
def all_tests_need_aggregated_reporting(cql, scylla_only):
    if config_value(cql, 'enable_keyspace_column_family_metrics') == 'true':
        pytest.skip("aggregated_metrics has no effect while enable_keyspace_column_family_metrics is set")
    if config_value(cql, 'enable_node_aggregated_table_metrics') == 'false':
        pytest.skip("the tests expect enable_node_aggregated_table_metrics to be on")

# The tests that assert a table's initial state also assume no cluster scope sets
# aggregated_metrics, which only test_cluster_scope does, and undoes.

# Only the aggregated branch of table::set_metrics() registers this metric.
AGGREGATED_METRIC = 'scylla_column_family_live_sstable'
# A gauge of every strongly consistent table, reported whether or not the table has data.
SC_AGGREGATED_METRIC = 'scylla_strong_consistency_raft_leaders'

def has_aggregated_metric(cql, table, metric=AGGREGATED_METRIC):
    ks, cf = table.split(".")
    return ScyllaMetrics.query(cql).get(metric, labels={'cf': cf, 'ks': ks}) is not None

# A change reaches the tables once the node's cluster config cache refreshes. Polled, as
# nothing signals that from outside.
def wait_for_aggregated_metric(cql, table, expected, metric=AGGREGATED_METRIC):
    deadline = time.time() + 30
    while has_aggregated_metric(cql, table, metric) != expected:
        assert time.time() < deadline, f"{table}: {metric} still {'absent' if expected else 'present'}"
        time.sleep(0.1)

def test_default_follows_yaml(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key") as table:
        assert has_aggregated_metric(cql, table)

def test_create_table_with_option(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key", " WITH aggregated_metrics = false") as table:
        assert "aggregated_metrics = false" in cql.execute(f"DESC TABLE {table}").one().create_statement
        wait_for_aggregated_metric(cql, table, False)

def test_alter_table_takes_effect(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key") as table:
        cql.execute(f"ALTER TABLE {table} WITH aggregated_metrics = false")
        wait_for_aggregated_metric(cql, table, False)
        cql.execute(f"ALTER TABLE {table} WITH aggregated_metrics = null")
        wait_for_aggregated_metric(cql, table, True)

# A table inherits the keyspace value unless it sets its own.
def test_keyspace_scope(cql):
    with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        with new_test_table(cql, ks, "p int primary key") as inherits, \
             new_test_table(cql, ks, "p int primary key", " WITH aggregated_metrics = true") as overrides:
            cql.execute(f"ALTER KEYSPACE {ks} WITH aggregated_metrics = false")
            wait_for_aggregated_metric(cql, inherits, False)
            assert has_aggregated_metric(cql, overrides)
            cql.execute(f"ALTER KEYSPACE {ks} WITH aggregated_metrics = null")
            wait_for_aggregated_metric(cql, inherits, True)

# Secondary index and materialized views follow their base table, at creation and on a later change.
def test_index_follows_base(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, v int", " WITH aggregated_metrics = false") as table:
        wait_for_aggregated_metric(cql, table, False)
        with new_secondary_index(cql, table, "v") as idx:
            idx_table = index_table_name(idx)
            assert not has_aggregated_metric(cql, idx_table)
            cql.execute(f"ALTER TABLE {table} WITH aggregated_metrics = true")
            wait_for_aggregated_metric(cql, idx_table, True)

def test_materialized_view_follows_base(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, v int", " WITH aggregated_metrics = false") as table:
        wait_for_aggregated_metric(cql, table, False)
        with new_materialized_view(cql, table, "*", "v, p", "v is not null and p is not null") as mv:
            assert not has_aggregated_metric(cql, mv)
            cql.execute(f"ALTER TABLE {table} WITH aggregated_metrics = true")
            wait_for_aggregated_metric(cql, mv, True)

def test_materialized_view_rejects_option(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, v int") as table:
        with new_materialized_view(cql, table, "*", "v, p", "v is not null and p is not null") as mv:
            with pytest.raises(InvalidRequest, match="aggregated_metrics"):
                cql.execute(f"ALTER MATERIALIZED VIEW {mv} WITH aggregated_metrics = false")

# A CDC log table is a table of its own: it doesn't follow its base, but can be altered directly.
def test_cdc_log_has_own_setting(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key, v int", " WITH aggregated_metrics = false AND cdc = {'enabled': true}") as table:
        log_table = f"{table}_scylla_cdc_log"
        wait_for_aggregated_metric(cql, table, False)
        assert has_aggregated_metric(cql, log_table)
        cql.execute(f"ALTER TABLE {log_table} WITH aggregated_metrics = false")
        wait_for_aggregated_metric(cql, log_table, False)

# Strongly consistent tables register Raft metrics of their own, which follow the option too.
def test_strongly_consistent_table(cql, sc_keyspace):
    with new_test_table(cql, sc_keyspace, "p int primary key, v int") as table:
        # Registered once the table's raft group starts on this node.
        wait_for_aggregated_metric(cql, table, True, SC_AGGREGATED_METRIC)
        cql.execute(f"ALTER TABLE {table} WITH aggregated_metrics = false")
        wait_for_aggregated_metric(cql, table, False, SC_AGGREGATED_METRIC)
        cql.execute(f"ALTER TABLE {table} WITH aggregated_metrics = null")
        wait_for_aggregated_metric(cql, table, True, SC_AGGREGATED_METRIC)

# The cluster scope reaches every table that sets no override of its own.
def test_cluster_scope(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "p int primary key") as inherits, \
         new_test_table(cql, test_keyspace, "p int primary key", " WITH aggregated_metrics = true") as overrides:
        try:
            cql.execute("ALTER CLUSTER WITH aggregated_metrics = false")
            wait_for_aggregated_metric(cql, inherits, False)
            assert has_aggregated_metric(cql, overrides)
        finally:
            cql.execute("ALTER CLUSTER WITH aggregated_metrics = null")
        wait_for_aggregated_metric(cql, inherits, True)

# A table's Paxos state table, which exists with tablets, follows the table's own setting.
def test_paxos_table_follows_base(cql):
    with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}") as ks:
        with new_test_table(cql, ks, "p int primary key, v int") as table:
            paxos_table = f"{table}$paxos"
            # The first LWT creates the Paxos state table.
            cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, 1) IF NOT EXISTS")
            wait_for_aggregated_metric(cql, paxos_table, True)
            cql.execute(f"ALTER TABLE {table} WITH aggregated_metrics = false")
            wait_for_aggregated_metric(cql, paxos_table, False)
            cql.execute(f"ALTER TABLE {table} WITH aggregated_metrics = null")
            wait_for_aggregated_metric(cql, paxos_table, True)
