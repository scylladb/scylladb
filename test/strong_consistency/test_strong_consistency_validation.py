#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for strongly consistent keyspaces that need a server started with
# a specific configuration or an error injection.

import pytest

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.cluster_specs import EmptyCluster, SharedOneNode, use_cluster
from test.cluster.util import new_test_keyspace
from cassandra.protocol import ConfigurationException, InvalidRequest

pytestmark = use_cluster(EmptyCluster)

SC_KS_OPTS = ("WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
              "AND tablets = {'initial': 1} AND consistency = 'global'")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_counter_table_creation_during_upgrade(manager: ScyllaClusterManager):
    """
    The strongly consistent check runs before the counters-with-tablets
    feature check. With the feature suppressed the cluster looks
    mid-upgrade and both conditions hold. The permanent strongly
    consistent error must be the one thrown, not the transient upgrade
    hint.
    """
    config = {'error_injections_at_startup': [
        {'name': 'suppress_features', 'value': 'COUNTERS_WITH_TABLETS'}]}
    server = await manager.server_add(config=config)
    cql, _ = await manager.get_ready_cql([server])

    async with new_test_keyspace(manager, SC_KS_OPTS) as ks:
        with pytest.raises(InvalidRequest, match="counters are not supported in strongly consistent keyspaces"):
            await cql.run_async(f"CREATE TABLE {ks}.counters (pk int PRIMARY KEY, c counter)")


@use_cluster(SharedOneNode)
async def test_logstor_table_in_sc_keyspace(manager: ScyllaClusterManager):
    """
    logstor tables are not supported in strongly consistent keyspaces yet
    (SCYLLADB-5759).
    """
    [server] = await manager.running_servers()
    cql, _ = await manager.get_ready_cql([server])

    logstor_msg = "The 'logstor' storage engine is not supported in strongly consistent keyspaces"
    async with new_test_keyspace(manager, SC_KS_OPTS) as ks:
        with pytest.raises(ConfigurationException, match=logstor_msg):
            await cql.run_async(f"CREATE TABLE {ks}.logstor (pk int PRIMARY KEY, v int) WITH storage_engine = 'logstor'")


@pytest.mark.skip_mode(mode='release', reason='test_clocks_offset_seconds exists only with error injections')
async def test_raft_group_row_is_written_after_restart_with_clock_set_back(manager: ScyllaClusterManager):
    """
    A group's row in system.raft_groups is written at timestamps of the
    node's own clock. When the node restarts with its clock set back, the
    row holds cells from the future, and the writes of the new run must
    still take effect. If the descriptor written at the end of commitlog
    replay loses to the old one, the group's log starts above the row's
    index and raft aborts the node at start. The vote the sole replica
    then casts for itself has to raise the term in the row.
    """
    config = {'test_clocks_offset_seconds': 3600}
    server = await manager.server_add(config=config)
    cql, _ = await manager.get_ready_cql([server])

    async def stored_term():
        rows = await cql.run_async("SELECT vote_term FROM system.raft_groups")
        assert len(rows) == 1
        return rows[0].vote_term

    async with new_test_keyspace(manager, SC_KS_OPTS) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int)")
        await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (1, 1)")
        term_before = await stored_term()

        await manager.server_stop_gracefully(server.server_id)
        await manager.server_update_config(server.server_id, 'test_clocks_offset_seconds', 0)
        await manager.server_start(server.server_id)
        cql, _ = await manager.get_ready_cql([server])

        # The write is served by the group's leader, so the vote is stored by now.
        await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES (2, 2)")
        assert await stored_term() > term_before

