#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Tests for the safety check in nodetool rebuild when selecting a source DC.

PR #16827 added logic in repair/repair.cc that detects when it is unsafe
to rebuild from a given source datacenter (due to insufficient replicas)
and either rejects the request, falls back to an alternative DC, or allows
the user to override with --force.

The rebuilt node is always counted as "lost" in its own DC.  A source_dc
is considered unsafe when:
    lost > 1  ||  (lost == 1 && rf <= 1)

The safety check applies to ALL keyspaces (including system keyspaces
like "audit" which may have different RF than user keyspaces).  In a
2-DC cluster, some system keyspaces may have RF=0 in one DC, which
makes rebuilding from that DC always unsafe for those keyspaces.

Note: Tablets-enabled keyspaces are skipped by rebuild (rebuild is not
supported for them), so the safety check only applies to non-tablet
keyspaces.

Covers SCYLLADB-564.
"""
import logging
import time

from cassandra.query import SimpleStatement, ConsistencyLevel  # type: ignore

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.scylla_cluster import ReplaceConfig
from test.cluster.util import new_test_keyspace, new_test_table, wait_for_expected_rows, \
    wait_for_no_pending_topology_transition, wait_for_replacement_propagation, \
    wait_for_token_ring_and_group0_consistency


logger = logging.getLogger(__name__)

# The error substring emitted by repair/repair.cc when the safety
# check fires.  We match on a prefix so we don't depend on the exact DC
# name or RF value in the message.
UNSAFE_ERROR = "it is unsafe to use source_dc="

# Rebuild skips tablet-enabled keyspaces, so the safety check only applies to
# non-tablet keyspaces.
_KS_OPTS = "WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': {rf_dc1}, 'dc2': {rf_dc2}}}" \
           " AND tablets = {{'enabled': false}}"
_TABLE_SCHEMA = "pk int PRIMARY KEY, v int"
N_ROWS = 100

# Per-convergence-check deadline. Each individual wait (topology transition,
# token-ring/group0 consistency, per-node row count) gets its own fresh deadline,
# since the operations run sequentially. _wait_topology_quiesced chains two of
# these (and they are then scaled by the build mode factor via scale_timeout()).
_STEP_TIMEOUT_S = 60


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _deadline(scale_timeout) -> float:
    """A fresh, mode-scaled deadline for a single topology/data convergence step."""
    return time.time() + scale_timeout(_STEP_TIMEOUT_S)


async def _insert_data(manager: ScyllaClusterManager, table: str, n_rows: int = N_ROWS):
    """Insert test data into the table.

    Uses CL=ALL so every replica in both DCs holds the rows before any
    stop/replace/rebuild. This removes the write-vs-topology race: a CL=ONE
    write could leave the only acked copy on the node we are about to stop,
    so a later rebuild would stream from a source that is missing rows.
    """
    cql = manager.get_cql()
    stmt = SimpleStatement(
        f"INSERT INTO {table} (pk, v) VALUES (%s, %s)",
        consistency_level=ConsistencyLevel.ALL,
    )
    for i in range(n_rows):
        await cql.run_async(stmt, parameters=[i, i * 10])


async def _wait_topology_quiesced(manager: ScyllaClusterManager, scale_timeout) -> None:
    """Wait until the cluster-global topology state has converged.

    This is cluster-wide (not per-node), so it only needs to run once after a
    topology operation, not once per server.
    """
    await wait_for_no_pending_topology_transition(manager, _deadline(scale_timeout))
    await wait_for_token_ring_and_group0_consistency(manager, _deadline(scale_timeout))


async def _setup_two_dc_cluster(manager: ScyllaClusterManager):
    """Create a 2-DC cluster with 3 nodes in each DC.

    Returns (dc1_servers, dc2_servers).
    """
    cfg = {"endpoint_snitch": "GossipingPropertyFileSnitch"}
    dc1_servers = await manager.servers_add(3, config=cfg, auto_rack_dc="dc1")
    dc2_servers = await manager.servers_add(3, config=cfg, auto_rack_dc="dc2")
    return dc1_servers, dc2_servers


# ---------------------------------------------------------------------------
# Test: RF=1 safety — unsafe dc, safe dc, auto-fallback, force override
# ---------------------------------------------------------------------------

async def test_rebuild_safety_rf1(manager: ScyllaClusterManager, scale_timeout):
    """With RF=1, rebuilding from the node's own DC is unsafe (lost=1, rf=1).

    Exercises four rebuild scenarios within one cluster:
      1. rebuild from dc1 (safe — dc1 has 0 lost nodes) -> succeeds
      2. rebuild from dc2 (unsafe — dc2 has lost=1, rf<=1) -> fails
      3. rebuild with no source_dc (auto-fallback)          -> succeeds
      4. rebuild from dc2 with --force                      -> succeeds
    """
    _dc1_servers, dc2_servers = await _setup_two_dc_cluster(manager)
    target = dc2_servers[0]

    async with new_test_keyspace(manager, _KS_OPTS.format(rf_dc1=1, rf_dc2=1)) as ks:
        async with new_test_table(manager, ks, _TABLE_SCHEMA) as table:
            await _insert_data(manager, table)
            await _wait_topology_quiesced(manager, scale_timeout)

            logger.info("Step 1: rebuild from dc1 (safe source) should succeed")
            await manager.rebuild_node(target.server_id, source_dc="dc1")
            await _wait_topology_quiesced(manager, scale_timeout)

            logger.info("Step 2: rebuild from dc2 (unsafe source, RF=1) should fail")
            await manager.rebuild_node(target.server_id, source_dc="dc2",
                                       expected_error=UNSAFE_ERROR)

            logger.info("Step 3: rebuild with no source_dc (auto-fallback) should succeed")
            await manager.rebuild_node(target.server_id)
            await _wait_topology_quiesced(manager, scale_timeout)

            logger.info("Step 4: rebuild from dc2 with force should succeed")
            await manager.rebuild_node(target.server_id, source_dc="dc2", force=True)
            await _wait_topology_quiesced(manager, scale_timeout)


# ---------------------------------------------------------------------------
# Test: RF>1 — the node's own DC is accepted only if every keyspace allows it
# ---------------------------------------------------------------------------

async def test_rebuild_safety_higher_rf(manager: ScyllaClusterManager, scale_timeout):
    """With RF > 1, rebuilding from the node's own DC is safe (lost=1, rf>1),
    but the check covers all keyspaces.

    The audit keyspace is created when only dc1 exists, so it has RF=0 in dc2.
      1. rebuild from dc1 (safe — dc1 has 0 lost nodes)  -> succeeds
      2. rebuild from dc2                                -> fails because of audit
      3. rebuild with no source_dc (auto-fallback)       -> succeeds
      4. rebuild from dc2 once audit has replicas there  -> succeeds
    """
    _dc1_servers, dc2_servers = await _setup_two_dc_cluster(manager)
    target = dc2_servers[0]

    async with new_test_keyspace(manager, _KS_OPTS.format(rf_dc1=3, rf_dc2=3)) as ks:
        async with new_test_table(manager, ks, _TABLE_SCHEMA) as table:
            await _insert_data(manager, table)
            await _wait_topology_quiesced(manager, scale_timeout)

            logger.info("Step 1: rebuild from dc1 (safe source) should succeed")
            await manager.rebuild_node(target.server_id, source_dc="dc1")
            await _wait_topology_quiesced(manager, scale_timeout)

            logger.info("Step 2: rebuild from dc2 should fail, as audit has RF=0 there")
            await manager.rebuild_node(target.server_id, source_dc="dc2",
                                       expected_error="to rebuild/replace keyspace=audit since it lost 1 nodes, rf=0")

            logger.info("Step 3: rebuild with no source_dc (auto-fallback) should succeed")
            await manager.rebuild_node(target.server_id)
            await _wait_topology_quiesced(manager, scale_timeout)

            logger.info("Step 4: rebuild from dc2 should succeed once audit has replicas there")
            await manager.get_cql().run_async(
                "ALTER KEYSPACE audit WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3, 'dc2': 3}")
            await manager.rebuild_node(target.server_id, source_dc="dc2")
            await _wait_topology_quiesced(manager, scale_timeout)


# ---------------------------------------------------------------------------
# Test: Data-wipe + replace scenario (full ticket repro)
# ---------------------------------------------------------------------------

async def test_rebuild_safety_after_replace(manager: ScyllaClusterManager, scale_timeout):
    """Full scenario from the SCYLLADB-564 ticket:
    insert data -> stop dc2 node -> replace via host_id -> test rebuild safety.

    With RF=1 in both DCs, the replaced node has no data.  Rebuilding from
    dc1 (which has all the data) should succeed, while rebuilding from dc2
    should be rejected by the safety check.
    """
    _dc1_servers, dc2_servers = await _setup_two_dc_cluster(manager)
    target = dc2_servers[0]

    async with new_test_keyspace(manager, _KS_OPTS.format(rf_dc1=1, rf_dc2=1)) as ks:
        async with new_test_table(manager, ks, _TABLE_SCHEMA) as table:
            await _insert_data(manager, table)
            await _wait_topology_quiesced(manager, scale_timeout)
            old_host_id = await manager.get_host_id(target.server_id)
            old_ip = target.ip_addr

            logger.info("Stopping target node %s for replacement", target)
            await manager.server_stop_gracefully(target.server_id)

            logger.info("Replacing target node via host_id")
            replace_cfg = ReplaceConfig(
                replaced_id=target.server_id,
                reuse_ip_addr=False,
                use_host_id=True,
            )
            replaced = await manager.server_add(
                replace_cfg,
                property_file={"dc": "dc2", "rack": "rack1"},
            )
            await wait_for_replacement_propagation(manager, replaced, old_host_id, old_ip, _deadline(scale_timeout))
            await _wait_topology_quiesced(manager, scale_timeout)
            await wait_for_expected_rows(manager, table, replaced.ip_addr, N_ROWS, _deadline(scale_timeout))

            logger.info("Step 1: rebuild replaced node from dc1 (safe) should succeed")
            await manager.rebuild_node(replaced.server_id, source_dc="dc1")
            await _wait_topology_quiesced(manager, scale_timeout)

            logger.info("Step 2: rebuild replaced node from dc2 (unsafe, RF=1) should fail")
            await manager.rebuild_node(replaced.server_id, source_dc="dc2",
                                       expected_error=UNSAFE_ERROR)

            logger.info("Step 3: rebuild replaced node with no source_dc (auto-fallback) "
                        "should succeed")
            await manager.rebuild_node(replaced.server_id)
            await _wait_topology_quiesced(manager, scale_timeout)
