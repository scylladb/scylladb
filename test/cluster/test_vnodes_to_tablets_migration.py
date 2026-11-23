#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import os
import glob
import shutil
import json
import time
import uuid
import psutil
import pytest
import asyncio
import hashlib
import logging
import subprocess
from uuid import UUID
from collections import Counter
from contextlib import asynccontextmanager
from cassandra import InvalidRequest, OperationTimedOut, RequestExecutionException
from cassandra.query import SimpleStatement, ConsistencyLevel
from cassandra.cluster import NoHostAvailable, Session
from cassandra.connection import ConnectionException
from cassandra.pool import Host

from test.pylib.tablets import get_tablet_count, get_all_tablet_replicas, get_tablet_replicas, get_base_table
from test.pylib.rest_client import HTTPError, inject_error, read_barrier
from test.pylib.internal_types import ServerInfo, ServerUpState
from test.pylib.object_storage import Storage
from test.pylib.util import get_enabled_features, unique_name, wait_for, wait_for_feature, wait_for_cql_and_get_hosts, wait_for_view
from test.pylib.scylla_cluster import ReplaceConfig
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.util import create_new_test_keyspace, new_test_keyspace, reconnect_driver, ensure_group0_leader_on, trigger_stepdown, get_coordinator_host, wait_new_coordinator_elected
from test.cluster.tasks.task_manager_client import TaskManagerClient
from test.cluster.object_store.test_backup import topo, create_cluster, take_snapshot, do_backup, \
    do_restore_server, run_cluster_backup

logger = logging.getLogger(__name__)

# Largest token that can be associated with a partition key (int64 max).
# The tablet map always ends at this token to cover the full ring.
MAX_TOKEN = 2**63 - 1


def get_sstable_token_ranges(scylla_path: str, scylla_yaml: str, sstable_data_files: list[str]) -> list[tuple[int, int]]:
    """Run 'scylla sstable dump-scylla-metadata' and return a list of (first_token, last_token) per SSTable.

    Extracts the first and last token from the sharding metadata in the Scylla.db component.

    Args:
        scylla_path: Path to the scylla executable.
        scylla_yaml: Path to the scylla.yaml config file.
        sstable_data_files: List of SSTable Data.db file paths.

    Returns:
        A list of (first_token, last_token) tuples, one per SSTable.
    """
    try:
        result = subprocess.check_output(
            [scylla_path, "sstable", "dump-scylla-metadata",
             "--scylla-yaml-file", scylla_yaml,
             "--sstables"] + sstable_data_files,
            stderr=subprocess.PIPE)
    except subprocess.CalledProcessError as e:
        logger.error(f"scylla sstable dump-scylla-metadata failed with exit code {e.returncode}")
        logger.error(f"stdout: {e.output.decode('utf-8', 'ignore')}")
        logger.error(f"stderr: {e.stderr.decode('utf-8', 'ignore')}")
        raise
    metadata = json.loads(result.decode('utf-8', 'ignore'))
    ranges = []
    for sstable_name, info in metadata["sstables"].items():
        sharding = info["sharding"]
        assert not sharding[0]["left"]["exclusive"], f"SSTable {sstable_name}: Expected the left bound of the first sharding range to be inclusive"
        assert not sharding[-1]["right"]["exclusive"], f"SSTable {sstable_name}: Expected the right bound of the last sharding range to be inclusive"
        first_token = int(sharding[0]["left"]["token"])
        last_token = int(sharding[-1]["right"]["token"])
        ranges.append((first_token, last_token))
    return ranges


def sstable_within_single_range(first_token: int, last_token: int, boundaries: list[int]) -> bool:
    """Check whether an SSTable's token range falls entirely within a single range.

    Args:
        first_token: The first token in the SSTable.
        last_token: The last token in the SSTable.
        boundaries: Sorted list of token boundaries (e.g., vnode or tablet boundaries).

    Returns:
        True if both first_token and last_token fall within the same range.
    """
    for token in boundaries:
        if first_token < token <= last_token:
            return False
    return True


async def get_all_vnode_tokens(cql) -> list[int]:
    """Return a sorted list of all vnode token boundaries across all nodes.

    Queries the tokens column in system.topology, which contains the tokens
    for every node in the cluster.
    """
    rows = await cql.run_async("SELECT tokens FROM system.topology WHERE key = 'topology'")
    tokens = []
    for row in rows:
        if row.tokens:
            tokens.extend(int(t) for t in row.tokens)
    return sorted(tokens)


async def verify_data_integrity(cql, ks, table, num_keys, cl=ConsistencyLevel.QUORUM, server=None):
    stmt = SimpleStatement(f"SELECT * FROM {ks}.{table}")
    stmt.consistency_level = cl
    if server:
        host = cql.cluster.metadata.get_host(server.ip_addr)
        rows = await cql.run_async(stmt, host=host)
    else:
        rows = await cql.run_async(stmt)
    data = {r.pk: r.c for r in rows}
    expected = {k: k for k in range(num_keys)}
    if data != expected:
        missing = expected.keys() - data.keys()
        extra = data.keys() - expected.keys()
        wrong = {k: (data[k], expected[k]) for k in data.keys() & expected.keys() if data[k] != expected[k]}
        assert False, f"Data mismatch: missing keys {missing}, extra keys {extra}, wrong values {wrong}"


def compute_pow2_boundaries(target_pow2: int) -> list[int]:
    """Compute pow2 tablet boundaries.

    Mirrors the C++ dht::get_uniform_tokens() function:
        for i in [1, count]: n = i * UINT64_MAX / count; bias(n)
    where bias(n) converts from unsigned to signed by subtracting 2^63.
    """
    UINT64_MAX = (1 << 64) - 1
    INT64_MIN = -(1 << 63)
    return [(i * UINT64_MAX) // target_pow2 + INT64_MIN for i in range(1, target_pow2 + 1)]


async def get_pow2_tablet_counts(manager: ScyllaClusterManager, server: ServerInfo, ks: str, table_name: str) -> tuple[int, int]:
    """Read (target_pow2_tablet_count, tablet_count) from system.tablets for a given table."""
    host = manager.get_cql().cluster.metadata.get_host(server.ip_addr)
    await read_barrier(manager.api, server.ip_addr)
    table_id = await manager.get_table_or_view_id(ks, table_name)
    rows = await manager.get_cql().run_async(
        f"SELECT DISTINCT target_pow2_tablet_count, tablet_count FROM system.tablets WHERE table_id = {table_id}",
        host=host)
    assert len(rows) > 0, f"No rows found in system.tablets for table {ks}.{table_name}"
    return rows[0].target_pow2_tablet_count, rows[0].tablet_count


async def get_target_pow2_tablet_count(manager: ScyllaClusterManager, server: ServerInfo, ks: str, table_name: str) -> int:
    """Read target_pow2_tablet_count from system.tablets for a given table."""
    target, _ = await get_pow2_tablet_counts(manager, server, ks, table_name)
    return target


async def verify_tablet_map_boundaries(manager: ScyllaClusterManager, server: ServerInfo,
                                       ks: str, table_name: str,
                                       vnode_boundaries: list[int]) -> list:
    """Verify the initial tablet map contains exactly the union of vnode boundaries, max token, and pow2 boundaries.

    Returns the tablet_replicas list for further checks by the caller.
    """
    tablet_replicas = await get_all_tablet_replicas(manager, server, ks, table_name)
    tablet_tokens = set(tr.last_token for tr in tablet_replicas)

    vnode_set = set(vnode_boundaries)
    missing_vnodes = vnode_set - tablet_tokens
    assert not missing_vnodes, f"Vnode boundaries missing from tablet map: {sorted(missing_vnodes)}"

    assert MAX_TOKEN in tablet_tokens, "MAX_TOKEN missing from tablet map"

    target_pow2 = await get_target_pow2_tablet_count(manager, server, ks, table_name)
    assert target_pow2 and target_pow2 & (target_pow2 - 1) == 0, \
        f"target_pow2_tablet_count {target_pow2} is not a power of two"

    pow2_set = set(compute_pow2_boundaries(target_pow2))
    missing_pow2 = pow2_set - tablet_tokens
    assert not missing_pow2, f"Pow2 boundaries missing from tablet map: {sorted(missing_pow2)}"

    expected_all = vnode_set | pow2_set | {MAX_TOKEN}
    extra = tablet_tokens - expected_all
    assert not extra, f"Unexpected boundaries in tablet map: {sorted(extra)}"

    return tablet_replicas


async def verify_pow2_layout(manager: ScyllaClusterManager, server: ServerInfo,
                             ks: str, table_name: str):
    """Verify that the tablet map has an exact uniform pow2 layout."""
    tablet_replicas = await get_all_tablet_replicas(manager, server, ks, table_name)
    tablet_count = len(tablet_replicas)
    assert tablet_count > 0 and tablet_count & (tablet_count - 1) == 0, \
        f"Tablet count {tablet_count} is not a power of two"

    tablet_tokens = sorted(tr.last_token for tr in tablet_replicas)
    expected_tokens = compute_pow2_boundaries(tablet_count)

    assert tablet_tokens == expected_tokens


async def describe_view(cql, ks: str, view_name: str) -> str:
    return (await cql.run_async(f"DESCRIBE MATERIALIZED VIEW {ks}.{view_name}"))[0].create_statement


async def wait_for_pow2_convergence(manager: ScyllaClusterManager, server: ServerInfo,
                                    ks: str, table_name: str, timeout: float = 120):
    """Wait until pow2 convergence completes and verify the result.

    Polls target_pow2_tablet_count in system.tablets until it is cleared,
    indicating that the tablet map has converged to a power-of-two layout.
    Once cleared, verifies that the resulting tablet map has a pow2 layout.

    Convergence is a series of merges, each taking up to a minute in debug
    mode on a slow machine, so `timeout` bounds the time without progress:
    the deadline is pushed back every time the tablet count changes.
    """
    deadline = time.time() + timeout
    last_count = None
    while time.time() < deadline:
        target, count = await get_pow2_tablet_counts(manager, server, ks, table_name)
        if target is None or target == 0:
            await verify_pow2_layout(manager, server, ks, table_name)
            return
        if count != last_count:
            logger.info(f"Pow2 convergence for {ks}.{table_name}: {count} tablet(s), target {target}")
            last_count = count
            deadline = time.time() + timeout
        await asyncio.sleep(1)
    assert False, f"Pow2 convergence for {ks}.{table_name} made no progress within {timeout}s (stuck at {last_count} tablet(s))"


async def verify_migration_status(manager: ScyllaClusterManager, server: ServerInfo,
                                  ks: str, expected_status: str,
                                  expected_node_statuses: dict[str, tuple[str, str]]):
    # The status API takes a group0 read barrier, so a single check is enough:
    # anything a node published before it finished starting up is already visible.
    status = await manager.api.get_vnode_tablet_migration_status(server.ip_addr, ks)
    actual_node_statuses = {n['host_id']: (n['current_mode'], n['intended_mode']) for n in status['nodes']}
    assert status['status'] == expected_status, f"Expected migration status '{expected_status}', got '{status['status']}'"
    assert actual_node_statuses == expected_node_statuses, f"Expected node statuses {expected_node_statuses}, got {actual_node_statuses}"

    # Every node must report its IP address alongside the host ID, so that
    # `migrate-to-tablets upgrade/downgrade` can be driven off this output.
    for n in status['nodes']:
        assert n.get('endpoint'), f"Node {n['host_id']} reported no endpoint: {n}"
    known_ips = {s.ip_addr for s in await manager.all_servers()}
    reported_ips = {n['endpoint'] for n in status['nodes']}
    assert reported_ips <= known_ips, f"Reported unknown endpoints {reported_ips - known_ips}, known: {known_ips}"
    # Pin the host_id -> endpoint pairing on the node we queried, which is
    # known to be running and whose address we already have.
    if status['nodes']:
        queried_host_id = await manager.get_host_id(server.server_id)
        queried = [n for n in status['nodes'] if n['host_id'] == queried_host_id]
        assert len(queried) == 1, f"Expected one entry for host {queried_host_id}, got {queried}"
        assert queried[0]['endpoint'] == server.ip_addr, \
            f"Expected endpoint {server.ip_addr} for host {queried_host_id}, got {queried[0]['endpoint']}"

    # Verify migration status via the tasks API
    tm = TaskManagerClient(manager.api)
    tasks = await tm.list_tasks(server.ip_addr, "vnodes_to_tablets_migration")
    ks_tasks = [t for t in tasks if t.keyspace == ks and t.type == "vnodes_to_tablets_migration"]

    if expected_status == "migrating_to_tablets":
        assert len(ks_tasks) == 1, f"Expected 1 virtual task for keyspace '{ks}', got {len(ks_tasks)}"
        task = ks_tasks[0]
        assert task.state == "running", f"Expected task state 'running', got '{task.state}'"
        assert task.type == "vnodes_to_tablets_migration", f"Expected task type 'vnodes_to_tablets_migration', got '{task.type}'"

        task_status = await tm.get_task_status(server.ip_addr, task.task_id)
        expected_total = len(expected_node_statuses)
        expected_completed = sum(1 for cm, _ in expected_node_statuses.values() if cm == 'tablets')
        assert task_status.progress_total == expected_total, f"Expected progress_total {expected_total}, got {task_status.progress_total}"
        assert task_status.progress_completed == expected_completed, f"Expected progress_completed {expected_completed}, got {task_status.progress_completed}"
    else:
        assert len(ks_tasks) == 0, f"Expected no virtual tasks for keyspace '{ks}' when status is '{expected_status}', got {len(ks_tasks)}"


async def upgrade_node_storage_to_tablets(manager: ScyllaClusterManager, servers: list[ServerInfo], server: ServerInfo):
    """Upgrade the storage of one node to tablets: mark it and restart it.

    Returns a fresh cql session, since the driver is reconnected after the restart.
    """
    logger.info(f"Upgrading node {server.server_id} to tablets")
    await manager.api.upgrade_node_to_tablets(server.ip_addr)
    await manager.server_restart(server.server_id)
    await reconnect_driver(manager)
    cql, _ = await manager.get_ready_cql(servers)
    return cql


async def finalize_keyspace_migration(manager: ScyllaClusterManager, server: ServerInfo,
                                      ks: str, tables: list[str], wait_for_convergence: bool = True):
    """Finalize the migration of a keyspace and, unless told otherwise, wait for
    the pow2 convergence of every table."""
    logger.info(f"Finalizing vnodes-to-tablets migration of keyspace '{ks}'")
    await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

    if wait_for_convergence:
        for table in tables:
            logger.info(f"Waiting for pow2 convergence of {ks}.{table}")
            await wait_for_pow2_convergence(manager, server, ks, table)


async def migrate_keyspace_to_tablets(manager: ScyllaClusterManager, servers: list[ServerInfo],
                                      ks: str, tables: list[str], wait_for_convergence: bool = True):
    """Drive a keyspace through the whole vnodes-to-tablets migration.

    Prepares the tablet maps, upgrades the storage of every node with a rolling
    restart, finalizes the migration and, unless told otherwise, waits for the
    pow2 convergence of every table. Returns a fresh cql session, since the
    driver is reconnected after each restart.
    """
    logger.info(f"Starting vnodes-to-tablets migration of keyspace '{ks}'")
    await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)

    for s in servers:
        cql = await upgrade_node_storage_to_tablets(manager, servers, s)

    await finalize_keyspace_migration(manager, servers[0], ks, tables, wait_for_convergence)
    # The tests read the tablet maps of every node next, e.g. in snapshot manifests.
    await asyncio.gather(*(read_barrier(manager.api, s.ip_addr) for s in servers))
    return cql


# Custom payload key carrying tablet routing info to the client.
TABLETS_ROUTING_V1 = 'tablets-routing-v1'


async def tablet_routing_published(cql, server: ServerInfo, ks: str, table: str,
                                   key: int) -> dict[str, bool]:
    """Send a prepared read and write for `key` through `server`; report per statement whether
    the coordinator attached tablet routing info.

    Read off the response payload: the driver's tablet cache is dropped whenever it rebuilds its
    schema, so a negative there is ambiguous. Per statement, so that one site cannot cover for the other.

    Needs a TABLETS_ROUTING_V1 connection: on a V2 one the coordinator attaches routing info only
    when the client's tablet version is stale, so the servers must not offer V2.
    """
    host = cql.cluster.metadata.get_host(server.ip_addr)
    assert host is not None, f"{server.ip_addr} is not in the driver's metadata"
    control_connection = cql.cluster.control_connection
    # Older drivers keep the negotiated feature on the control connection.
    if hasattr(control_connection, '_tablets_routing_v1'):
        tablets_routing_v1 = control_connection._tablets_routing_v1
        tablets_routing_v2 = False
    else:
        features = control_connection._connection.features
        # Both record what the server offered; newer drivers negotiate V2 whenever it is
        # offered, and a V2 connection never gets the V1 payload checked below.
        tablets_routing_v1 = features.tablets_routing_v1
        tablets_routing_v2 = getattr(features, 'tablets_routing_v2', False)
    assert tablets_routing_v1, "Driver did not negotiate the TABLETS_ROUTING_V1 protocol extension"
    assert not tablets_routing_v2, \
        "Driver negotiated TABLETS_ROUTING_V2: start the servers without strongly-consistent-tables"

    # The partition key must be a bind variable; see _may_use_token_aware_routing.
    statements = {
        'SELECT': (cql.prepare(f"SELECT c FROM {ks}.{table} WHERE pk = ?"), [key]),
        'INSERT': (cql.prepare(f"INSERT INTO {ks}.{table} (pk, c) VALUES (?, ?)"), [key, key]),
    }

    published = {}
    for label, (statement, parameters) in statements.items():
        response_future = cql.execute_async(statement, parameters, host=host, timeout=200.0)
        await asyncio.get_running_loop().run_in_executor(None, response_future.result)
        published[label] = TABLETS_ROUTING_V1 in (response_future.custom_payload or {})
    return published


async def test_migration(manager: ScyllaClusterManager, scale_timeout):
    """Verify vnodes-to-tablets migration for a single table on a single-node cluster.

    Steps:
    1. Start a single node with multiple shards and random vnodes.
    2. Create a vnode table and inject data.
    3. Start the migration by creating a tablet map for the table.
       - Verify that the tablet map was created and tablet tokens match vnode tokens.
    4. Mark the node for upgrade on next restart.
    5. Restart the node (triggers resharding on vnode boundaries).
       - Verify that the new SSTables are properly segregated within vnode boundaries.
       - Verify data integrity.
    6. Finalize the migration.
       - Verify that the keyspace schema has tablets enabled.
    """
    num_shards = 3
    tokens_per_node = 16
    num_keys = 5000

    logger.info(f"Starting a node with {num_shards} shards and {tokens_per_node} random tokens")
    cfg = {'num_tokens': tokens_per_node}
    servers = await manager.servers_add(1, cmdline=['--smp', str(num_shards), '--logger-log-level', 'compaction=debug'], config=cfg)
    server = servers[0]
    host_id = await manager.get_host_id(server.server_id)

    cql, _ = await manager.get_ready_cql(servers)

    vnode_boundaries = await get_all_vnode_tokens(cql)
    logger.info(f"Vnode boundaries ({len(vnode_boundaries)} tokens): {vnode_boundaries}")

    logger.info("Creating keyspace and table with vnodes")
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': false}}") as ks:
        # Create the table with minor compaction disabled to ensure that Scylla
        # won't delete SSTables while we're checking them.
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH compaction = {{'class': 'IncrementalCompactionStrategy', 'enabled': false}}")

        logger.info("Populating table in batches, flushing after each batch to produce multiple SSTables")
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        num_flushes = 5
        keys_per_sstable = num_keys // num_flushes
        for batch_start in range(0, num_keys, keys_per_sstable):
            batch_end = min(batch_start + keys_per_sstable, num_keys)
            await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(batch_start, batch_end)))
            await manager.api.keyspace_flush(server.ip_addr, ks, "test")

        logger.info("Collecting pre-migration SSTable info")
        node_workdir = await manager.server_get_workdir(server.server_id)
        scylla_path = await manager.server_get_exe(server.server_id)
        scylla_yaml = os.path.join(node_workdir, "conf", "scylla.yaml")
        table_data_dir = glob.glob(os.path.join(node_workdir, "data", ks, "test-*"))[0]
        pre_migration_sstables = glob.glob(os.path.join(table_data_dir, "*-Data.db"))
        assert len(pre_migration_sstables) == num_shards * num_flushes
        pre_migration_ranges = get_sstable_token_ranges(scylla_path, scylla_yaml, pre_migration_sstables)
        cross_vnode_count = sum(1 for first, last in pre_migration_ranges
                                if not sstable_within_single_range(first, last, vnode_boundaries))
        logger.info(f"Pre-migration: {cross_vnode_count}/{len(pre_migration_ranges)} SSTables span multiple vnodes")

        logger.info("Verifying migration status before starting migration")
        await verify_migration_status(manager, server, ks, expected_status='vnodes', expected_node_statuses={})

        logger.info("Starting vnodes-to-tablets migration (creating a tablet map)")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Verifying migration status after creating tablet map")
        await verify_migration_status(manager, server, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('vnodes', 'vnodes')})

        logger.info("Verifying that the tablet map was created")
        tablet_replicas = await verify_tablet_map_boundaries(manager, server, ks, 'test', vnode_boundaries)
        tablet_boundaries = sorted([tr.last_token for tr in tablet_replicas])

        logger.info("Verifying data integrity after building tablet map and before resharding")
        await verify_data_integrity(cql, ks, "test", num_keys)

        logger.info("Marking node for tablets migration")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)

        logger.info("Verifying migration status after marking node for upgrade")
        await verify_migration_status(manager, server, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('vnodes', 'tablets')})

        logger.info("Verifying data integrity after marking the node for upgrade and before resharding (ensures that the node is still using the vnode-based ERM)")
        await verify_data_integrity(cql, ks, "test", num_keys)

        logger.info("Restarting the node to trigger resharding")
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        # After restart, resharding should have produced new SSTables
        post_restart_sstables = glob.glob(os.path.join(table_data_dir, "*-Data.db"))
        logger.info(f"Post-restart SSTable count: {len(post_restart_sstables)}")

        post_restart_ranges = get_sstable_token_ranges(scylla_path, scylla_yaml, post_restart_sstables)
        logger.info(f"Post-restart SSTable token ranges:")
        for i, (first, last) in enumerate(post_restart_ranges):
            within = sstable_within_single_range(first, last, tablet_boundaries)
            logger.info(f"  SSTable {i}: tokens [{first}, {last}], within single tablet: {within}")

        logger.info("Verifying that every post-restart SSTable falls within a single tablet range")
        for i, (first, last) in enumerate(post_restart_ranges):
            assert sstable_within_single_range(first, last, tablet_boundaries), \
                f"Post-restart SSTable {i} with token range [{first}, {last}] " \
                f"spans multiple tablet ranges (boundaries: {tablet_boundaries})"

        logger.info("Verifying data integrity after restart")
        await verify_data_integrity(cql, ks, "test", num_keys)

        logger.info("Verifying migration status after node restart (node should now use tablets)")
        await verify_migration_status(manager, server, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('tablets', 'tablets')})

        logger.info("Finalizing tablets migration")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Verifying that the keyspace schema has tablets enabled")
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
        assert len(res) == 1 and res[0].initial_tablets is not None, "keyspace is still using vnodes after migration finalization"

        logger.info("Verifying migration status after finalization")
        await verify_migration_status(manager, server, ks, expected_status='tablets', expected_node_statuses={})

        logger.info("Waiting for pow2 convergence to complete")
        await wait_for_pow2_convergence(manager, server, ks, 'test', timeout=scale_timeout(120))


async def test_migration_rollback(manager: ScyllaClusterManager):
    """Verify rollback of vnodes-to-tablets migration on a single-node cluster.

    Same as test_migration(), but after the first restart (which reshards on
    vnode boundaries), the node is marked for downgrade back to vnodes and
    restarted again. After finalization the keyspace must still use vnodes, and
    the group0 state (tablet map, intended_storage_mode) must have been
    cleared.

    Steps:
    1. Start a single node with multiple shards and random vnodes.
    2. Create a vnode table and inject data.
    3. Start the migration by creating a tablet map for the table.
    4. Mark the node for upgrade and restart (triggers resharding).
    5. Mark the node for downgrade back to vnodes and restart again.
    6. Finalize the migration.
       - Verify that the keyspace schema still uses vnodes.
       - Verify that the tablet map has been cleared.
       - Verify that intended_storage_mode is cleared.
       - Verify data integrity.
    """
    num_shards = 3
    tokens_per_node = 16
    num_keys = 5000

    logger.info(f"Starting a node with {num_shards} shards and {tokens_per_node} random tokens")
    cfg = {'num_tokens': tokens_per_node}
    servers = await manager.servers_add(1, cmdline=['--smp', str(num_shards), '--logger-log-level', 'compaction=debug'], config=cfg)
    server = servers[0]
    host_id = await manager.get_host_id(server.server_id)

    cql, _ = await manager.get_ready_cql(servers)

    vnode_boundaries = await get_all_vnode_tokens(cql)
    logger.info(f"Vnode boundaries ({len(vnode_boundaries)} tokens): {vnode_boundaries}")

    logger.info("Creating keyspace and table with vnodes")
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': false}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH compaction = {{'class': 'IncrementalCompactionStrategy', 'enabled': false}}")

        logger.info("Populating table in batches, flushing after each batch to produce multiple SSTables")
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        num_flushes = 5
        keys_per_sstable = num_keys // num_flushes
        for batch_start in range(0, num_keys, keys_per_sstable):
            batch_end = min(batch_start + keys_per_sstable, num_keys)
            await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(batch_start, batch_end)))
            await manager.api.keyspace_flush(server.ip_addr, ks, "test")

        logger.info("Starting vnodes-to-tablets migration (creating a tablet map)")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Verifying that the tablet map was created")
        await verify_tablet_map_boundaries(manager, server, ks, 'test', vnode_boundaries)

        logger.info("Marking node for tablets migration")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)

        logger.info("Restarting the node to trigger resharding")
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Verifying data integrity after first restart")
        await verify_data_integrity(cql, ks, "test", num_keys)

        logger.info("Verifying migration status after first restart (node should now use tablets)")
        await verify_migration_status(manager, server, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('tablets', 'tablets')})

        logger.info("Marking node for downgrade back to vnodes")
        await manager.api.downgrade_node_to_vnodes(server.ip_addr)

        logger.info("Verifying migration status after marking node for downgrade")
        await verify_migration_status(manager, server, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('tablets', 'vnodes')})

        logger.info("Restarting the node to trigger resharding back to vnodes")
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Verifying data integrity after second restart (downgrade)")
        await verify_data_integrity(cql, ks, "test", num_keys)

        logger.info("Verifying migration status after second restart (node should be back on vnodes)")
        await verify_migration_status(manager, server, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('vnodes', 'vnodes')})

        logger.info("Finalizing migration (rollback path)")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Verifying that the keyspace schema still uses vnodes")
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
        assert len(res) == 0, \
            f"Expected keyspace to still use vnodes after rollback"

        logger.info("Verifying that the tablet map has been cleared")
        tablet_count = await get_tablet_count(manager, server, ks, 'test')
        assert tablet_count == 0, \
            f"Expected 0 tablets after rollback, got {tablet_count}"

        logger.info("Verifying that intended_storage_mode is cleared after finalization")
        rows = await cql.run_async("SELECT host_id, intended_storage_mode FROM system.topology WHERE key = 'topology'")
        for row in rows:
            assert row.intended_storage_mode is None, \
                f"Expected intended_storage_mode=None for node {row.host_id} after rollback finalization, got '{row.intended_storage_mode}'"

        logger.info("Verifying migration status after rollback finalization")
        await verify_migration_status(manager, server, ks, expected_status='vnodes', expected_node_statuses={})

        logger.info("Final data integrity check")
        await verify_data_integrity(cql, ks, "test", num_keys)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_rollback_via_config_override(manager: ScyllaClusterManager):
    """Verify that force_vnodes_for_migrating_tables rolls a node back to vnodes, and marks it for downgrade.

    Regression test for https://scylladb.atlassian.net/browse/SCYLLADB-2351.

    `nodetool migrate-to-tablets downgrade` is node-local: it writes the intended
    storage mode of the node it is sent to. A node that cannot start because its
    storage upgrade fails therefore cannot be downgraded at all, which is what makes
    the config override necessary. This test covers the override itself.

    A node that completes its upgrade publishes current_storage_mode=tablets and then
    refuses the override, so the upgrade boot is frozen once the loader has resharded
    the table, and killed before it publishes its mode - as if it had died partway
    through its upgrade. Its SSTables are then tablet-aligned while system.topology
    still records it as running on vnodes.

    Steps:
    1. Start a single node, create a vnode table and inject data.
    2. Start the migration and mark the node for upgrade. Restart it, and kill it once
       the loader has resharded its SSTables within vnode boundaries.
    3. Start the node with force_vnodes_for_migrating_tables.
       - Verify the node boots and reshards back off the vnode boundaries.
       - Verify system.topology records the node as intended for vnodes and running
         on vnodes, without a manual downgrade.
       - Verify data integrity.
    4. Finalize, which rolls the migration back.
    5. Remove the option and restart, and verify the override is no longer applied.
    """
    num_shards = 3
    tokens_per_node = 16
    num_keys = 5000

    logger.info(f"Starting a node with {num_shards} shards and {tokens_per_node} random tokens")
    cfg = {'num_tokens': tokens_per_node}
    servers = await manager.servers_add(1, cmdline=['--smp', str(num_shards)], config=cfg)
    server = servers[0]
    host_id = await manager.get_host_id(server.server_id)

    cql, _ = await manager.get_ready_cql(servers)

    vnode_boundaries = await get_all_vnode_tokens(cql)
    logger.info(f"Vnode boundaries ({len(vnode_boundaries)} tokens): {vnode_boundaries}")

    logger.info("Creating keyspace and table with vnodes")
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
        # Minor compaction is disabled so that SSTables are not rewritten behind our back
        # while we inspect their token ranges.
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int) WITH compaction = {{'class': 'IncrementalCompactionStrategy', 'enabled': false}}")

        logger.info("Populating table in batches, flushing after each batch to produce multiple SSTables")
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        num_flushes = 5
        keys_per_sstable = num_keys // num_flushes
        for batch_start in range(0, num_keys, keys_per_sstable):
            batch_end = min(batch_start + keys_per_sstable, num_keys)
            await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(batch_start, batch_end)))
            await manager.api.keyspace_flush(server.ip_addr, ks, "test")

        node_workdir = await manager.server_get_workdir(server.server_id)
        scylla_path = await manager.server_get_exe(server.server_id)
        scylla_yaml = os.path.join(node_workdir, "conf", "scylla.yaml")
        table_data_dir = glob.glob(os.path.join(node_workdir, "data", ks, "test-*"))[0]

        logger.info("Starting vnodes-to-tablets migration (creating a tablet map)")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)
        tablet_replicas = await verify_tablet_map_boundaries(manager, server, ks, 'test', vnode_boundaries)
        tablet_boundaries = sorted([tr.last_token for tr in tablet_replicas])

        logger.info("Marking the node for upgrade and freezing its upgrade boot after the loader")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)
        await manager.server_stop_gracefully(server.server_id)
        await manager.server_update_config(server.server_id, "error_injections_at_startup", ["stop_after_starting_commitlog"])
        await manager.server_start(server.server_id, expected_server_up_state=ServerUpState.PROCESS_STARTED,
                                   connect_driver=False)
        await manager.wait_for_scylla_process_status(server.server_id, [psutil.STATUS_STOPPED],
                                                     deadline=time.time() + 120)

        logger.info("Verifying that the forward resharding happened")
        upgraded_ranges = get_sstable_token_ranges(scylla_path, scylla_yaml,
                                                   glob.glob(os.path.join(table_data_dir, "*-Data.db")))
        for i, (first, last) in enumerate(upgraded_ranges):
            assert sstable_within_single_range(first, last, tablet_boundaries), \
                f"SSTable {i} with token range [{first}, {last}] spans multiple tablet ranges " \
                f"after the upgrade (boundaries: {tablet_boundaries})"

        logger.info("Killing the node before it publishes its storage mode")
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_remove_config_option(server.server_id, "error_injections_at_startup")

        logger.info("Starting with force_vnodes_for_migrating_tables")
        log = await manager.server_open_log(server.server_id)
        await manager.server_update_config(server.server_id, "force_vnodes_for_migrating_tables", True)
        mark = await log.mark()
        await manager.server_start(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Verifying that the override was honored and the rollback direction was taken")
        assert await log.grep(r"force_vnodes_for_migrating_tables is set", from_mark=mark), \
            "The node did not report that the storage mode override was applied"
        assert await log.grep(rf"Keyspace {ks}: CF test is in vnodes-to-tablets migration mode \(direction: rollback\)",
                              from_mark=mark), \
            "The node did not take the rollback resharding direction"
        assert not await log.grep(rf"Keyspace {ks}: CF test is in vnodes-to-tablets migration mode \(direction: forward\)",
                                  from_mark=mark), \
            "The node took the forward resharding direction despite the override"

        logger.info("Verifying that the node marked itself for downgrade, and published the mode it runs in")
        assert await log.grep(r"force_vnodes_for_migrating_tables is set, marking this node for downgrade to vnodes",
                              from_mark=mark), \
            "The node did not report marking itself for downgrade"
        rows = await cql.run_async("SELECT host_id, intended_storage_mode, current_storage_mode FROM system.topology WHERE key = 'topology'")
        modes = {str(row.host_id): (row.intended_storage_mode, row.current_storage_mode) for row in rows}
        assert modes == {host_id: ('vnodes', 'vnodes')}, \
            f"Expected system.topology to record {host_id} as intended for and running on vnodes, got {modes}"

        logger.info("Verifying that the SSTables were resharded back off the vnode boundaries")
        rolled_back_ranges = get_sstable_token_ranges(scylla_path, scylla_yaml,
                                                      glob.glob(os.path.join(table_data_dir, "*-Data.db")))
        cross_tablet_count = sum(1 for first, last in rolled_back_ranges
                                 if not sstable_within_single_range(first, last, tablet_boundaries))
        assert cross_tablet_count > 0, \
            f"Expected the rollback to produce SSTables spanning multiple tablet ranges, " \
            f"but all {len(rolled_back_ranges)} are still segregated within single tablet ranges"

        logger.info("Verifying data integrity after the override-driven rollback")
        await verify_data_integrity(cql, ks, "test", num_keys)

        logger.info("Finalizing the rollback")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Verifying that the keyspace still uses vnodes and the migration state is cleared")
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
        assert len(res) == 0, "Expected the keyspace to still use vnodes after the rollback was finalized"
        tablet_count = await get_tablet_count(manager, server, ks, 'test')
        assert tablet_count == 0, f"Expected 0 tablets after the rollback was finalized, got {tablet_count}"
        rows = await cql.run_async("SELECT host_id, intended_storage_mode FROM system.topology WHERE key = 'topology'")
        for row in rows:
            assert row.intended_storage_mode is None, \
                f"Expected intended_storage_mode=None for node {row.host_id} after rollback finalization, " \
                f"got '{row.intended_storage_mode}'"

        logger.info("Verifying that the node starts cleanly once the override is removed, as the procedure instructs")
        await manager.server_stop_gracefully(server.server_id)
        await manager.server_remove_config_option(server.server_id, "force_vnodes_for_migrating_tables")
        mark = await log.mark()
        await manager.server_start(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        assert not await log.grep(r"force_vnodes_for_migrating_tables is set", from_mark=mark), \
            "The node still applied a storage mode override after the option was removed"

        logger.info("Final data integrity check")
        await verify_data_integrity(cql, ks, "test", num_keys)


async def test_config_override_refused_after_upgrade(manager: ScyllaClusterManager):
    """Verify that a node that completed its upgrade refuses force_vnodes_for_migrating_tables.

    Such a node has published current_storage_mode=tablets and has nothing left to
    reshard, so the override cannot be what it needs to start. Applying it anyway would
    revert the node locally while the rest of the cluster still sees it as upgraded.

    Steps:
    1. Start a single node, create a vnode table and inject data.
    2. Start the migration, upgrade the node and verify it published tablets.
    3. Start it with force_vnodes_for_migrating_tables - the node must refuse to start.
    4. Remove the option and start it again - the node must come up on tablets with its
       data intact, and the migration must finalize.
    """
    num_keys = 200

    logger.info("Starting a single node with random tokens")
    server, cql = await setup_single_node(manager)
    host_id = await manager.get_host_id(server.server_id)

    logger.info("Creating keyspace and table with vnodes")
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")

        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))
        await manager.api.keyspace_flush(server.ip_addr, ks, "test")

        logger.info("Starting the migration and upgrading the node to tablets")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)
        await manager.api.upgrade_node_to_tablets(server.ip_addr)
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql([server])

        rows = await cql.run_async("SELECT host_id, current_storage_mode FROM system.topology WHERE key = 'topology'")
        modes = {str(row.host_id): row.current_storage_mode for row in rows}
        assert modes == {host_id: 'tablets'}, \
            f"Expected {host_id} to have published that it runs on tablets, got {modes}"

        logger.info("Starting with force_vnodes_for_migrating_tables; the node must refuse")
        await manager.server_stop_gracefully(server.server_id)
        await manager.server_update_config(server.server_id, "force_vnodes_for_migrating_tables", True)
        await manager.server_start(server.server_id,
                                   expected_error="force_vnodes_for_migrating_tables is set, but system.topology records that this node already runs on tablets")

        logger.info("Starting without the option; the node must come up on tablets")
        await manager.server_remove_config_option(server.server_id, "force_vnodes_for_migrating_tables")
        await manager.server_start(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql([server])
        await verify_data_integrity(cql, ks, "test", num_keys)

        logger.info("Finalizing the migration")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)
        await verify_data_integrity(cql, ks, "test", num_keys)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_boot_recovery_after_failed_resharding(manager: ScyllaClusterManager):
    """Verify that a node that cannot start because its storage upgrade fails can be recovered.

    Regression test for https://scylladb.atlassian.net/browse/SCYLLADB-2351.

    Since scylladb/scylladb#30041, resharding that cannot run - in production, because
    out-of-space prevention disabled the compaction manager - fails the startup instead
    of silently loading incomplete data. The node then cannot be downgraded through
    group0, because the downgrade request is node-local and the node never gets far
    enough to serve it. force_vnodes_for_migrating_tables is the way out of that loop.

    The error injection fires only on the forward resharding path, so the recovery
    start below keeps it enabled: the only thing that changes between the failed start
    and the successful one is the override.

    Steps:
    1. Start a single node, create a vnode table and inject data.
    2. Start the migration and mark the node for upgrade.
    3. Restart with forward resharding rigged to fail - the node must fail to start.
    4. Start again with force_vnodes_for_migrating_tables and the injection still
       enabled - the node must come up, with its data intact.
    """
    num_keys = 200

    logger.info("Starting a single node with random tokens")
    server, cql = await setup_single_node(manager)
    host_id = await manager.get_host_id(server.server_id)

    logger.info("Creating keyspace and table with vnodes")
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")

        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))
        await manager.api.keyspace_flush(server.ip_addr, ks, "test")

        logger.info("Starting vnodes-to-tablets migration and marking the node for upgrade")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)
        await manager.api.upgrade_node_to_tablets(server.ip_addr)

        logger.info("Restarting with forward resharding rigged to fail; the node must not come up")
        log = await manager.server_open_log(server.server_id)
        await manager.server_stop_gracefully(server.server_id)
        await manager.server_update_config(server.server_id, "error_injections_at_startup", ["fail_vnodes_resharding"])
        await manager.server_start(server.server_id,
                                   expected_error="injected failure: vnodes resharding failed")

        logger.info("Recovering with force_vnodes_for_migrating_tables, injection still enabled")
        mark = await log.mark()
        await manager.server_update_config(server.server_id, "force_vnodes_for_migrating_tables", True)
        await manager.server_start(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql([server])

        logger.info("Verifying that the node took the rollback direction and marked itself for downgrade")
        assert await log.grep(rf"Keyspace {ks}: CF test is in vnodes-to-tablets migration mode \(direction: rollback\)",
                              from_mark=mark), \
            "The node did not take the rollback resharding direction"
        rows = await cql.run_async("SELECT host_id, intended_storage_mode FROM system.topology WHERE key = 'topology'")
        modes = {str(row.host_id): row.intended_storage_mode for row in rows}
        assert modes == {host_id: 'vnodes'}, \
            f"Expected system.topology to record {host_id} as intended for vnodes, got {modes}"

        logger.info("Verifying data integrity after recovery")
        await verify_data_integrity(cql, ks, "test", num_keys)

        logger.info("Finalizing the rollback")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Final data integrity check")
        await verify_data_integrity(cql, ks, "test", num_keys)


async def test_migration_multinode(manager: ScyllaClusterManager, scale_timeout):
    """Verify vnodes-to-tablets migration for a single table on a multi-node cluster with rolling restarts.

    Steps:
    1. Start a 2-node cluster with RF=2, multiple shards, and random vnodes.
    2. Create a vnode table and inject data at CL=QUORUM.
    3. Create tablet map — verify one tablet replica per node, tablet tokens match vnode tokens.
    4. Rolling restart — for each node: mark for upgrade, verify intended_storage_mode
       in system.topology, restart, then verify reads/writes at CL=QUORUM from every node.
    5. Finalize — verify keyspace schema has tablets enabled, intended_storage_mode is cleared
       for all nodes.
    """
    num_nodes = 2
    num_shards = 3
    tokens_per_node = 16
    num_keys = 1000

    logger.info(f"Starting {num_nodes} nodes with {num_shards} shards each, {tokens_per_node} random tokens per node")

    servers = []
    cfg = {'num_tokens': tokens_per_node}
    for i in range(1, num_nodes + 1):
        cmdline = [
            '--smp', str(num_shards),
            '--logger-log-level', 'compaction=debug',
        ]
        servers.append(await manager.server_add(cmdline=cmdline, property_file={"dc": "dc1", "rack": f"rack{i}"}, config=cfg))

    cql, _ = await manager.get_ready_cql(servers)

    server_to_host_map = {s.server_id: await manager.get_host_id(s.server_id) for s in servers}
    host_ids = set(server_to_host_map.values())

    all_vnode_tokens = await get_all_vnode_tokens(cql)
    total_vnodes = len(all_vnode_tokens)
    logger.info(f"Total vnodes: {total_vnodes}")

    logger.info(f"Creating keyspace and table with vnodes (RF={num_nodes})")
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {num_nodes}}} AND tablets = {{'enabled': false}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")

        logger.info(f"Populating table with {num_keys} rows at CL=QUORUM")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.QUORUM
        await asyncio.gather(*(cql.run_async(insert_stmt, [k, k]) for k in range(num_keys)))

        logger.info("Starting vnodes-to-tablets migration (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)

        logger.info("Verifying migration status after creating tablet map")
        await verify_migration_status(manager, servers[0], ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('vnodes', 'vnodes') for host_id in host_ids})

        logger.info("Verifying tablet map")
        tablet_replicas = await verify_tablet_map_boundaries(manager, servers[0], ks, 'test', all_vnode_tokens)

        for tr in tablet_replicas:
            replica_hosts = set(r[0] for r in tr.replicas)
            assert replica_hosts == host_ids, \
                f"Tablet at token {tr.last_token}: replica hosts {replica_hosts} != expected {host_ids}"

        logger.info("Verifying data integrity before rolling restart")
        await verify_data_integrity(cql, ks, "test", num_keys)

        logger.info("Starting rolling restarts: mark each node for upgrade, restart it, verify reads/writes at CL=QUORUM from every node")
        expected_keys = num_keys
        for s in servers:
            logger.info(f"Marking node {s.server_id} for tablets migration")
            await manager.api.upgrade_node_to_tablets(s.ip_addr)

            logger.info(f"Verifying intended_storage_mode='tablets' on node {s.server_id}")
            # It is important to verify the intended_storage_mode value on the
            # local group0 copy of the node that is about to be restarted
            # because the upgrade is an offline operation happening on startup,
            # so the node's group0 copy must be up-to-date.
            host_obj = cql.cluster.metadata.get_host(s.ip_addr)
            node_host_id = server_to_host_map[s.server_id]
            rows = await cql.run_async(f"SELECT intended_storage_mode FROM system.topology WHERE key = 'topology' AND host_id = {node_host_id}", host=host_obj)
            assert len(rows) == 1, f"Expected 1 row for host_id {node_host_id}, got {len(rows)}"
            assert rows[0].intended_storage_mode == "tablets", \
                f"Expected intended_storage_mode='tablets' for node {s.server_id}, got '{rows[0].intended_storage_mode}'"

            logger.info(f"Restarting node {s.server_id}")
            await manager.server_restart(s.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)

            # Check for SCYLLADB-2207: issue a full-table scan from each node
            # while the cluster is in semi-migrated state.
            range_scan_stmt = SimpleStatement(f"SELECT * FROM {ks}.test")
            range_scan_stmt.consistency_level = ConsistencyLevel.QUORUM
            for node in servers:
                logger.info(f"Running full-table scan with node {node.server_id} as coordinator after restarting node {s.server_id}")
                host_obj = cql.cluster.metadata.get_host(node.ip_addr)
                rows = await cql.run_async(range_scan_stmt, host=host_obj)
                assert len(rows) == expected_keys, \
                    f"Full-table scan verification failed: node {node.server_id}, expected {expected_keys} rows, got {len(rows)}"

            # Run 10 read/write queries from each node at CL=QUORUM to verify
            # correctness. The cluster is in a semi-migrated state, so some
            # nodes use a tablet ERM and some nodes use a vnode ERM.
            insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.QUORUM
            select_stmt = cql.prepare(f"SELECT c FROM {ks}.test WHERE pk = ?")
            select_stmt.consistency_level = ConsistencyLevel.QUORUM
            for node_idx, node in enumerate(servers):
                logger.info(f"Running read/write verification with node {node.server_id} as coordinator after restarting node {s.server_id}")
                host_obj = cql.cluster.metadata.get_host(node.ip_addr)
                base_key = expected_keys + node_idx * 10
                for i in range(10):
                    key = base_key + i
                    await cql.run_async(insert_stmt, [key, key], host=host_obj)
                    rows = await cql.run_async(select_stmt, [key], host=host_obj)
                    assert len(rows) == 1 and rows[0].c == key, \
                        f"Read/write verification failed: node {node.server_id}, key {key}"
            expected_keys += num_nodes * 10

        logger.info("Verifying migration status after rolling restarts")
        await verify_migration_status(manager, servers[0], ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('tablets', 'tablets') for host_id in host_ids})

        logger.info("Finalizing tablets migration")
        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)

        # Barrier on an arbitrary node to ensure we can observe the latest group0 state from it.
        await read_barrier(manager.api, servers[1].ip_addr)
        host1 = cql.cluster.metadata.get_host(servers[1].ip_addr)

        logger.info("Verifying that the keyspace schema has tablets enabled")
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'", host=host1)
        assert len(res) == 1 and res[0].initial_tablets is not None, \
            "Keyspace is still using vnodes after migration finalization"

        logger.info("Verifying intended_storage_mode is cleared for all nodes after finalization")
        rows = await cql.run_async(f"SELECT host_id, intended_storage_mode FROM system.topology WHERE key = 'topology'", host=host1)
        assert len(rows) == num_nodes, f"Expected {num_nodes} rows, got {len(rows)}"
        for row in rows:
            assert row.intended_storage_mode is None, \
                f"Expected intended_storage_mode=None for node {row.host_id} after finalization, got '{row.intended_storage_mode}'"

        logger.info("Final data integrity check")
        await verify_data_integrity(cql, ks, "test", expected_keys)

        logger.info("Waiting for pow2 convergence to complete")
        await wait_for_pow2_convergence(manager, servers[0], ks, 'test', timeout=scale_timeout(120))


async def test_migration_multidc(manager: ScyllaClusterManager, scale_timeout):
    """Verify vnodes-to-tablets migration on a multi-DC cluster with asymmetric RF.

    Topology:
      DC1: 1 node, 1 rack, RF=1
      DC2: 2 nodes, 2 racks, RF=2

    Steps:
    1. Start a 3-node cluster across 2 DCs with different RF per DC.
    2. Create a vnode table and inject data at CL=QUORUM.
    3. Create tablet map — verify tablet tokens match vnode tokens, and each tablet has
       1 replica in DC1 and 2 replicas in DC2.
    4. Rolling restart — upgrade DC1 first (the minority DC), then DC2. Verify reads/writes
       at CL=QUORUM from every node after each restart to exercise cross-DC mixed-mode.
    5. Finalize — verify keyspace schema has tablets enabled, intended_storage_mode is cleared
       for all nodes.
    """
    num_shards = 2
    tokens_per_node = 16
    num_keys = 1000

    logger.info("Starting 3 nodes: 1 in dc1 (rack1), 2 in dc2 (rack1, rack2)")

    servers = []
    cfg = {'num_tokens': tokens_per_node}
    cmdline = ['--smp', str(num_shards), '--logger-log-level', 'compaction=debug']

    # DC1: 1 node, 1 rack
    servers.append(await manager.server_add(cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"}, config=cfg))
    # DC2: 2 nodes, 2 racks
    servers.append(await manager.server_add(cmdline=cmdline, property_file={"dc": "dc2", "rack": "rack1"}, config=cfg))
    servers.append(await manager.server_add(cmdline=cmdline, property_file={"dc": "dc2", "rack": "rack2"}, config=cfg))

    num_nodes = len(servers)
    cql, _ = await manager.get_ready_cql(servers)

    server_to_host_map = {s.server_id: await manager.get_host_id(s.server_id) for s in servers}
    host_ids = set(server_to_host_map.values())

    all_vnode_tokens = await get_all_vnode_tokens(cql)
    logger.info(f"Total vnodes: {len(all_vnode_tokens)}")

    replication_opts = "{'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 2}"
    logger.info(f"Creating keyspace and table with vnodes (replication: {replication_opts})")
    async with new_test_keyspace(manager, f"WITH replication = {replication_opts} AND tablets = {{'enabled': false}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")

        logger.info(f"Populating table with {num_keys} rows at CL=QUORUM")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.QUORUM
        await asyncio.gather(*(cql.run_async(insert_stmt, [k, k]) for k in range(num_keys)))

        logger.info("Starting vnodes-to-tablets migration (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)

        logger.info("Verifying migration status after creating tablet map")
        await verify_migration_status(manager, servers[0], ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('vnodes', 'vnodes') for host_id in host_ids})

        logger.info("Verifying tablet map")
        tablet_replicas = await verify_tablet_map_boundaries(manager, servers[0], ks, 'test', all_vnode_tokens)

        # Verify per-DC replica counts: 1 in dc1, 2 in dc2.
        dc1_host_ids = {server_to_host_map[servers[0].server_id]}
        dc2_host_ids = {server_to_host_map[servers[1].server_id], server_to_host_map[servers[2].server_id]}
        for tr in tablet_replicas:
            replica_hosts = set(r[0] for r in tr.replicas)
            dc1_replicas = replica_hosts & dc1_host_ids
            dc2_replicas = replica_hosts & dc2_host_ids
            assert len(dc1_replicas) == 1, \
                f"Tablet at token {tr.last_token}: expected 1 dc1 replica, got {len(dc1_replicas)}"
            assert len(dc2_replicas) == 2, \
                f"Tablet at token {tr.last_token}: expected 2 dc2 replicas, got {len(dc2_replicas)}"

        logger.info("Verifying data integrity before rolling restart")
        await verify_data_integrity(cql, ks, "test", num_keys)

        # Upgrade DC1 first (minority), then DC2.
        logger.info("Starting rolling restarts: upgrading DC1 first, then DC2")
        expected_keys = num_keys
        for s in servers:
            logger.info(f"Marking node {s.server_id} for tablets migration")
            await manager.api.upgrade_node_to_tablets(s.ip_addr)

            logger.info(f"Verifying intended_storage_mode='tablets' on node {s.server_id}")
            host_obj = cql.cluster.metadata.get_host(s.ip_addr)
            node_host_id = server_to_host_map[s.server_id]
            rows = await cql.run_async(f"SELECT intended_storage_mode FROM system.topology WHERE key = 'topology' AND host_id = {node_host_id}", host=host_obj)
            assert len(rows) == 1, f"Expected 1 row for host_id {node_host_id}, got {len(rows)}"
            assert rows[0].intended_storage_mode == "tablets", \
                f"Expected intended_storage_mode='tablets' for node {s.server_id}, got '{rows[0].intended_storage_mode}'"

            logger.info(f"Restarting node {s.server_id}")
            await manager.server_restart(s.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)

            # Full-table scan from each node while cluster is in mixed state.
            range_scan_stmt = SimpleStatement(f"SELECT * FROM {ks}.test")
            range_scan_stmt.consistency_level = ConsistencyLevel.QUORUM
            for node in servers:
                logger.info(f"Running full-table scan with node {node.server_id} as coordinator after restarting node {s.server_id}")
                host_obj = cql.cluster.metadata.get_host(node.ip_addr)
                rows = await cql.run_async(range_scan_stmt, host=host_obj)
                assert len(rows) == expected_keys, \
                    f"Full-table scan verification failed: node {node.server_id}, expected {expected_keys} rows, got {len(rows)}"

            # Read/write verification from each node at CL=QUORUM.
            insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.QUORUM
            select_stmt = cql.prepare(f"SELECT c FROM {ks}.test WHERE pk = ?")
            select_stmt.consistency_level = ConsistencyLevel.QUORUM
            for node_idx, node in enumerate(servers):
                logger.info(f"Running read/write verification with node {node.server_id} as coordinator after restarting node {s.server_id}")
                host_obj = cql.cluster.metadata.get_host(node.ip_addr)
                base_key = expected_keys + node_idx * 10
                for i in range(10):
                    key = base_key + i
                    await cql.run_async(insert_stmt, [key, key], host=host_obj)
                    rows = await cql.run_async(select_stmt, [key], host=host_obj)
                    assert len(rows) == 1 and rows[0].c == key, \
                        f"Read/write verification failed: node {node.server_id}, key {key}"
            expected_keys += num_nodes * 10

        logger.info("Verifying migration status after rolling restarts")
        await verify_migration_status(manager, servers[0], ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('tablets', 'tablets') for host_id in host_ids})

        logger.info("Finalizing tablets migration")
        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)

        # Barrier on a node in dc2 to verify cross-DC group0 propagation.
        await read_barrier(manager.api, servers[-1].ip_addr)
        host_last = cql.cluster.metadata.get_host(servers[-1].ip_addr)

        logger.info("Verifying that the keyspace schema has tablets enabled")
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'", host=host_last)
        assert len(res) == 1 and res[0].initial_tablets is not None, \
            "Keyspace is still using vnodes after migration finalization"

        logger.info("Verifying intended_storage_mode is cleared for all nodes after finalization")
        rows = await cql.run_async(f"SELECT host_id, intended_storage_mode FROM system.topology WHERE key = 'topology'", host=host_last)
        assert len(rows) == num_nodes, f"Expected {num_nodes} rows, got {len(rows)}"
        for row in rows:
            assert row.intended_storage_mode is None, \
                f"Expected intended_storage_mode=None for node {row.host_id} after finalization, got '{row.intended_storage_mode}'"

        logger.info("Final data integrity check")
        await verify_data_integrity(cql, ks, "test", expected_keys)

        logger.info("Waiting for pow2 convergence to complete")
        await wait_for_pow2_convergence(manager, servers[0], ks, 'test', timeout=scale_timeout(120))


REPLICA_READY_STATE = 24  # gms::application_state::REPLICA_READY


async def is_replica_ready(manager: ScyllaClusterManager, observer: ServerInfo, target: ServerInfo) -> bool:
    """Whether `observer` sees `target` ready to serve storage proxy RPCs, according to its REPLICA_READY."""
    eps = await manager.api.client.get_json("/failure_detector/endpoints/", host=observer.ip_addr)
    for ep in eps:
        if ep["addrs"] == target.ip_addr:
            for st in ep.get("application_state", []):
                if int(st["application_state"]) == REPLICA_READY_STATE:
                    return st["value"] != "0"
    return True


async def wait_for_replica_ready(manager: ScyllaClusterManager, servers: list[ServerInfo], target: ServerInfo) -> None:
    """Wait until every other server sees `target` alive and ready to serve storage proxy RPCs.

    A node which copies its Paxos state after a storage mode switch announces REPLICA_READY=0
    meanwhile, and coordinators leave it out of reads, writes and LWT until they see it ready.
    """
    async def ready():
        for o in servers:
            if o.server_id == target.server_id:
                continue
            if target.ip_addr not in await manager.api.get_alive_endpoints(o.ip_addr):
                return None
            if not await is_replica_ready(manager, o, target):
                return None
        return True
    await wait_for(ready, time.time() + 60)


async def restart_node_into(manager: ScyllaClusterManager, servers: list[ServerInfo], idx: int,
                            mode: str) -> tuple[Session, list[Host]]:
    """Mark servers[idx] for the storage mode, 'tablets' or 'vnodes', and restart it into it.

    Returns a new session and the hosts of all the servers, as the restart invalidates the old ones.
    """
    s = servers[idx]
    logger.info(f"Restarting node {s.server_id} into {mode}")
    if mode == 'tablets':
        await manager.api.upgrade_node_to_tablets(s.ip_addr)
    else:
        await manager.api.downgrade_node_to_vnodes(s.ip_addr)
    await manager.server_restart(s.server_id)
    await wait_for_replica_ready(manager, servers, s)
    await reconnect_driver(manager)
    return await manager.get_ready_cql(servers)


def rack_counter_id(dc: str, rack: str) -> uuid.UUID:
    """Return the counter ID used by a rack's replicas of a tablet table.

    Mirrors locator::topology::get_rack_uuid(): a name-based (version 3) UUID of "<dc>:<rack>".
    """
    return uuid.UUID(bytes=hashlib.md5(f"{dc}:{rack}".encode(), usedforsecurity=False).digest(), version=3)


async def get_counter_shards(cql, hosts, ks: str, table: str) -> dict[int, dict[uuid.UUID, tuple[int, int]]]:
    """Return the shards of the table's counter column c, as {pk: {counter ID: (clock, value)}}.

    The hosts may also store older versions of a shard, in other replicas or sstables,
    so the version with the highest clock is returned.
    """
    stmt = f"SELECT * FROM MUTATION_FRAGMENTS({ks}.{table})"
    shards = {}
    for rows in await asyncio.gather(*(cql.run_async(stmt, host=host) for host in hosts)):
        for row in rows:
            cells = json.loads(row.value) if row.value else {}  # only rows have a value, not partition bounds
            for shard in cells.get("c") or []:  # null if the cell is deleted
                key_shards = shards.setdefault(row.pk, {})
                counter_id, version = uuid.UUID(shard["id"]), (shard["clock"], shard["value"])
                key_shards[counter_id] = max(key_shards.get(counter_id, version), version)
    return shards


class CounterLoad:
    """Increments every counter of a table through every node, counting the increments.

    A round sends one increment per node and key, all at once, so that updates led
    by different nodes race on the same counters.
    """

    def __init__(self, ks: str, table: str, num_keys: int):
        self.ks = ks
        self.table = table
        self.num_keys = num_keys
        # Per key: increments acknowledged to the client, and increments that failed,
        # which may or may not have been applied.
        self.applied = [0] * num_keys
        self.unknown = [0] * num_keys

    def connect(self, cql, hosts: list[Host]):
        """Send further increments through the given session, coordinated by each of the hosts."""
        self.cql = cql
        self.hosts = hosts
        self.stmt = cql.prepare(f"UPDATE {self.ks}.{self.table} SET c = c + 1 WHERE pk = ?")
        self.stmt.consistency_level = ConsistencyLevel.QUORUM

    async def run_rounds(self, rounds: int, tolerate_failures: bool = False):
        async def increment(host, key):
            try:
                await self.cql.run_async(self.stmt, [key], host=host)
            except (RequestExecutionException, OperationTimedOut, NoHostAvailable, ConnectionException) as e:
                # Any of these can arrive after the leader applied the increment, so it stays unknown.
                if not tolerate_failures:
                    raise
                logger.info(f"Increment of key {key} through {host} failed: {e}")
                self.unknown[key] += 1
            else:
                self.applied[key] += 1

        for _ in range(rounds):
            await asyncio.gather(*(increment(host, key) for host in self.hosts for key in range(self.num_keys)))

    async def run_until(self, stop: asyncio.Event) -> int:
        rounds = 0
        while not stop.is_set():
            await self.run_rounds(1, tolerate_failures=True)
            rounds += 1
        return rounds

    async def verify(self):
        stmt = SimpleStatement(f"SELECT pk, c FROM {self.ks}.{self.table}", consistency_level=ConsistencyLevel.ALL)
        actual = {r.pk: r.c for r in await self.cql.run_async(stmt)}
        wrong = {k: (actual.get(k), self.applied[k], self.applied[k] + self.unknown[k])
                 for k in range(self.num_keys)
                 if not self.applied[k] <= actual.get(k, 0) <= self.applied[k] + self.unknown[k]}
        assert not wrong, f"Counter values outside of the expected range, key: (actual, min, max): {wrong}"

    async def run_checked_rounds(self, rounds: int, writer_ids: set[uuid.UUID]) -> dict[int, dict[uuid.UUID, tuple[int, int]]]:
        """Run the rounds, verify the counters, and check that the nodes wrote under the given counter IDs.

        Every node leads the increments it coordinates, so in every key the shard of each
        writer ID must advance by one per round, and every other shard must stay as it was.
        A shard is compared with its previous version, so a node that resumes a shard must
        continue from the value it left there. Returns the shards after the rounds.
        """
        before = await get_counter_shards(self.cql, self.hosts, self.ks, self.table)
        await self.run_rounds(rounds)
        await self.verify()
        after = await get_counter_shards(self.cql, self.hosts, self.ks, self.table)
        expected = {counter_id: rounds for counter_id in writer_ids}
        for key in range(self.num_keys):
            old = before.get(key, {})
            advanced = {counter_id: value - old.get(counter_id, (0, 0))[1]
                        for counter_id, (clock, value) in after[key].items() if (clock, value) != old.get(counter_id)}
            assert advanced == expected, f"Key {key}: expected shards to advance by {expected}, but they advanced by {advanced}"
        return after


async def finish_tablet_migrations(manager: ScyllaClusterManager, servers: list[ServerInfo]):
    """Disable tablet balancing and wait until every node applied the end of the last migration.

    A tablet migration gives its pending replica the negated rack ID, so the migrations must
    be over before checking which counter IDs the nodes write under. disable_tablet_balancing()
    waits for the active migrations to finish, but only as seen by the node that it asks, and
    another node may apply the end of a migration later (SCYLLADB-6164). A read barrier on
    every node waits until it applied it.
    """
    await manager.disable_tablet_balancing()
    await asyncio.gather(*(read_barrier(manager.api, s.ip_addr) for s in servers))


async def test_migration_with_counters(manager: ScyllaClusterManager, scale_timeout):
    """Verify that counters keep their values through a vnodes-to-tablets migration (SCYLLADB-5413).

    A node leads counter updates under its host ID while it stores the table in vnodes
    and under its rack's ID once it stores it in tablets. Every node replicates every key
    and leads the updates it coordinates, so nodes in different storage modes race on
    the same counters. Both DCs have a rack named rack1, which must still get distinct
    rack IDs.

    Steps:
    1. Start 3 nodes in dc1/rack1, dc2/rack1 and dc2/rack2, and create a counter table
       with RF={'dc1': 1, 'dc2': 2}.
    2. Increment the counters while every node uses vnodes, then start the migration.
    3. Restart the nodes into tablets one at a time. Downgrade the first node back to
       vnodes once another has switched, then upgrade it again, so that it returns to
       each of its IDs. After every restart, increment the counters, check their values
       exactly, and check that each node advanced the shard of its current ID only.
    4. Finalize and wait for pow2 convergence with increments running in the background,
       where a failed one counts as possibly applied, then check the counters again.
    """
    num_keys = 10
    rounds = 5
    racks = [('dc1', 'rack1'), ('dc2', 'rack1'), ('dc2', 'rack2')]

    logger.info(f"Starting {len(racks)} nodes in {racks}")
    servers = await manager.servers_add(len(racks), cmdline=['--smp', '2'], config={'num_tokens': 16},
                                        property_file=[{'dc': dc, 'rack': rack} for dc, rack in racks])
    cql, hosts = await manager.get_ready_cql(servers)
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    node_modes = {host_id: ('vnodes', 'vnodes') for host_id in host_ids}

    def writer_ids() -> set[uuid.UUID]:
        """Return the counter IDs that the nodes write under: host IDs on vnodes, rack IDs on tablets."""
        return {rack_counter_id(dc, rack) if node_modes[host_id][0] == 'tablets' else uuid.UUID(str(host_id))
                for host_id, (dc, rack) in zip(host_ids, racks)}

    replication_opts = "{'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 2}"
    async with new_test_keyspace(manager, f"WITH replication = {replication_opts} AND tablets = {{'enabled': false}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.counters (pk int PRIMARY KEY, c counter)")
        load = CounterLoad(ks, 'counters', num_keys)
        load.connect(cql, hosts)

        async def restart_and_check(idx: int, mode: str):
            cql, hosts = await restart_node_into(manager, servers, idx, mode)
            # The node must have switched, or it still increments under its old counter ID.
            node_modes[host_ids[idx]] = (mode, mode)
            await verify_migration_status(manager, servers[0], ks,
                expected_status='migrating_to_tablets', expected_node_statuses=node_modes)
            logger.info(f"Incrementing counters with nodes in modes {node_modes}")
            load.connect(cql, hosts)
            await load.run_checked_rounds(rounds, writer_ids())

        logger.info("Incrementing counters while every node uses vnodes")
        await load.run_checked_rounds(rounds, writer_ids())

        logger.info("Starting vnodes-to-tablets migration (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)
        await load.run_checked_rounds(rounds, writer_ids())

        for idx, mode in [(0, 'tablets'), (1, 'tablets'), (0, 'vnodes'), (0, 'tablets'), (2, 'tablets')]:
            await restart_and_check(idx, mode)

        logger.info("Finalizing the migration and waiting for pow2 convergence while incrementing counters")
        applied_before, failed_before = sum(load.applied), sum(load.unknown)
        stop = asyncio.Event()
        background = asyncio.create_task(load.run_until(stop))
        try:
            await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)
            # The tablet merges take longer under the load.
            await wait_for_pow2_convergence(manager, servers[0], ks, 'counters', timeout=scale_timeout(120))
        except BaseException:
            # Don't wait for the round in flight, it may take a request timeout to fail.
            background.cancel()
            await asyncio.wait([background])
            raise
        stop.set()
        background_rounds = await background
        applied, failed = sum(load.applied) - applied_before, sum(load.unknown) - failed_before
        logger.info(f"Ran {background_rounds} rounds of increments in the background: {applied} applied, {failed} failed")
        # The increments must have kept running, or the checks below would accept any value.
        assert applied > 10 * failed, f"Too few increments succeeded in the background: {applied} applied, {failed} failed"

        await verify_migration_status(manager, servers[0], ks, expected_status='tablets', expected_node_statuses={})
        await finish_tablet_migrations(manager, servers)
        await load.run_checked_rounds(rounds, writer_ids())


async def test_migration_rollback_with_counters(manager: ScyllaClusterManager):
    """Verify that counters survive rolling back a vnodes-to-tablets migration and migrating again.

    Same cluster and checks as test_migration_with_counters.

    Steps:
    1. Increment the counters on vnodes, start the migration, and restart every node into
       tablets one at a time, with checked increments after each restart.
    2. Restart every node back into vnodes the same way, then finalize, which rolls the
       migration back: the keyspace stays on vnodes and the tablet map is dropped.
    3. Check that every counter still holds the shards written under the rack IDs, and
       that increments go under the host IDs again.
    4. Migrate again, where every node that restarts into tablets must continue its rack
       ID shard from the value it left there, finalize forward and check the counters.
    """
    num_keys = 10
    rounds = 5
    racks = [('dc1', 'rack1'), ('dc2', 'rack1'), ('dc2', 'rack2')]
    rack_ids = {rack_counter_id(dc, rack) for dc, rack in racks}

    logger.info(f"Starting {len(racks)} nodes in {racks}")
    servers = await manager.servers_add(len(racks), cmdline=['--smp', '2'], config={'num_tokens': 16},
                                        property_file=[{'dc': dc, 'rack': rack} for dc, rack in racks])
    cql, hosts = await manager.get_ready_cql(servers)
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    node_modes = {host_id: ('vnodes', 'vnodes') for host_id in host_ids}

    def writer_ids() -> set[uuid.UUID]:
        """Return the counter IDs that the nodes write under: host IDs on vnodes, rack IDs on tablets."""
        return {rack_counter_id(dc, rack) if node_modes[host_id][0] == 'tablets' else uuid.UUID(str(host_id))
                for host_id, (dc, rack) in zip(host_ids, racks)}

    replication_opts = "{'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 2}"
    async with new_test_keyspace(manager, f"WITH replication = {replication_opts} AND tablets = {{'enabled': false}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.counters (pk int PRIMARY KEY, c counter)")
        load = CounterLoad(ks, 'counters', num_keys)
        load.connect(cql, hosts)

        async def restart_and_check(idx: int, mode: str):
            cql, hosts = await restart_node_into(manager, servers, idx, mode)
            node_modes[host_ids[idx]] = (mode, mode)
            await verify_migration_status(manager, servers[0], ks,
                expected_status='migrating_to_tablets', expected_node_statuses=node_modes)
            logger.info(f"Incrementing counters with nodes in modes {node_modes}")
            load.connect(cql, hosts)
            await load.run_checked_rounds(rounds, writer_ids())

        logger.info("Incrementing counters while every node uses vnodes")
        await load.run_checked_rounds(rounds, writer_ids())

        logger.info("Starting vnodes-to-tablets migration (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)
        await load.run_checked_rounds(rounds, writer_ids())
        for idx in range(len(servers)):
            await restart_and_check(idx, 'tablets')
        for idx in range(len(servers)):
            await restart_and_check(idx, 'vnodes')

        logger.info("Finalizing the migration with every node back on vnodes, which rolls it back")
        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)
        await verify_migration_status(manager, servers[0], ks, expected_status='vnodes', expected_node_statuses={})
        tablet_count = await get_tablet_count(manager, servers[0], ks, 'counters')
        assert tablet_count == 0, f"Expected the rollback to drop the tablet map, found {tablet_count} tablets"
        shards = await load.run_checked_rounds(rounds, writer_ids())
        missing = {key: rack_ids - shards.get(key, {}).keys() for key in range(num_keys)
                   if not rack_ids <= shards.get(key, {}).keys()}
        assert not missing, f"Counters lost shards of rack IDs in the rollback, key: IDs: {missing}"

        logger.info("Starting vnodes-to-tablets migration again (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)
        await load.run_checked_rounds(rounds, writer_ids())
        for idx in range(len(servers)):
            await restart_and_check(idx, 'tablets')

        logger.info("Finalizing the migration forward")
        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)
        await verify_migration_status(manager, servers[0], ks, expected_status='tablets', expected_node_statuses={})
        await wait_for_pow2_convergence(manager, servers[0], ks, 'counters')
        await finish_tablet_migrations(manager, servers)
        await load.run_checked_rounds(rounds, writer_ids())


async def setup_single_node(manager: ScyllaClusterManager):
    """Start a single node with random tokens for migration error tests."""
    cfg = {'num_tokens': 16}
    server = await manager.server_add(cmdline=['--smp', '2'], config=cfg)
    cql, _ = await manager.get_ready_cql([server])
    return server, cql


async def leave_accepted_proposal(manager: ScyllaClusterManager, servers: list[ServerInfo], cql: Session,
                                  ks: str, pk: int, value: int) -> None:
    """Make every replica accept an LWT setting `v` of `pk` from `value - 1` to `value`, without learning it.

    The proposal is in the Paxos state of the replicas only, until a Paxos read or write
    of the key repairs it.
    """
    logger.info(f"Leaving an accepted, unlearned proposal v={value} for pk={pk}")
    for s in servers:
        await manager.api.enable_injection(s.ip_addr, "paxos_error_before_learn", one_shot=False)
    try:
        with pytest.raises(RequestExecutionException):
            await cql.run_async(f"UPDATE {ks}.t SET v = {value} WHERE pk = {pk} IF v = {value - 1}")
    finally:
        for s in servers:
            await manager.api.disable_injection(s.ip_addr, "paxos_error_before_learn")
    rows = await cql.run_async(SimpleStatement(f"SELECT v FROM {ks}.t WHERE pk = {pk}",
                                               consistency_level=ConsistencyLevel.ALL))
    assert rows[0].v == value - 1, f"The proposal for pk={pk} reached the table: {rows}"


async def serial_read(cql: Session, ks: str, pk: int) -> int:
    rows = await cql.run_async(SimpleStatement(f"SELECT v FROM {ks}.t WHERE pk = {pk}",
                                               consistency_level=ConsistencyLevel.SERIAL))
    return rows[0].v


class LwtCounter:
    """Advances `v` of a key by one with an LWT, checking that each one applies."""

    def __init__(self, ks: str, pk: int):
        self.ks = ks
        self.pk = pk
        self.value = 0

    async def step(self, cql: Session) -> None:
        rows = await cql.run_async(
            f"UPDATE {self.ks}.t SET v = {self.value + 1} WHERE pk = {self.pk} IF v = {self.value}")
        assert rows[0].applied, f"LWT on pk={self.pk} did not apply on v={self.value}: {rows}"
        self.value += 1


async def paxos_targets(cql: Session, counter: LwtCounter, coordinator: ServerInfo) -> tuple[set[str], set[str]]:
    """Advance `counter` with an LWT coordinated by `coordinator` and return the host IDs it sent
    Paxos prepare and accept to, according to its trace.
    """
    host = next(h for h in cql.cluster.metadata.all_hosts() if h.address == coordinator.rpc_address)
    rs = cql.execute(f"UPDATE {counter.ks}.t SET v = {counter.value + 1} WHERE pk = {counter.pk} IF v = {counter.value}",
                     host=host, trace=True)
    assert rs.one().applied, f"LWT on pk={counter.pk} did not apply on v={counter.value}"
    counter.value += 1
    trace = rs.get_query_trace()

    def targets(prefix: str) -> set[str]:
        return {e.description.rsplit(" to ", 1)[1] for e in trace.events if e.description.startswith(prefix)}

    # The coordinator writes the trace events in the background. Read them at CL=ONE: system_traces
    # has RF=2, and one of its replicas may be a node which serves no reads while it copies its Paxos state.
    async def accept_traced():
        trace.populate(query_cl=ConsistencyLevel.ONE)
        return targets("accept_proposal: send accept") or None
    await wait_for(accept_traced, time.time() + 30)
    return targets("prepare_ballot: sending prepare"), targets("accept_proposal: send accept")


async def local_paxos_state(cql: Session, server: ServerInfo, ks: str, row_key: str,
                            base_id: UUID | None = None) -> set[str]:
    """Return the live columns of `server`'s own Paxos state row of table t for `row_key`, a blob literal.

    Reads t$paxos, or system.paxos if given `base_id`, the ID of t.
    """
    host = next(h for h in cql.cluster.metadata.all_hosts() if h.address == server.rpc_address)
    table = 'system.paxos' if base_id else f'{ks}."t$paxos"'
    cf_id = ', cf_id' if base_id else ''
    # MUTATION_FRAGMENTS reads the data of the node which runs the query only.
    rows = await cql.run_async(f'SELECT mutation_fragment_kind, metadata{cf_id} FROM MUTATION_FRAGMENTS({table})'
                               f' WHERE row_key = {row_key}', host=host)
    columns = set()
    for row in rows:
        # system.paxos keeps the state of every table, keyed by cf_id.
        if row.mutation_fragment_kind == 'clustering row' and (not base_id or row.cf_id == base_id):
            columns |= {c for c, v in json.loads(row.metadata)["columns"].items() if v["is_live"]}
    return columns


async def wait_for_local_proposal(cql: Session, server: ServerInfo, ks: str, base_id: UUID) -> None:
    """Wait until `server` keeps the proposal of leave_accepted_proposal() for pk=0 in system.paxos.

    leave_accepted_proposal() returns once a quorum of replicas accepted the proposal, while the
    accept may still be on its way to the others.
    """
    async def has_proposal():
        return {'proposal', 'proposal_ballot'} <= await local_paxos_state(cql, server, ks, '0x00000000', base_id) or None
    await wait_for(has_proposal, time.time() + 60)


async def wait_for_local_prune(cql: Session, server: ServerInfo, ks: str) -> None:
    """Wait until `server` pruned the commit value of pk=0 in its t$paxos."""
    host = next(h for h in cql.cluster.metadata.all_hosts() if h.address == server.rpc_address)
    async def pruned():
        # MUTATION_FRAGMENTS doesn't merge memtables and SSTables, so look for the deleted cell
        # rather than for the absence of a live one.
        rows = await cql.run_async(f'SELECT mutation_fragment_kind, metadata FROM MUTATION_FRAGMENTS({ks}."t$paxos")'
                                   f' WHERE row_key = 0x00000000', host=host)
        return any(r.mutation_fragment_kind == 'clustering row'
                   and json.loads(r.metadata)["columns"].get("most_recent_commit", {}).get("is_live") is False
                   for r in rows) or None
    await wait_for(pruned, time.time() + 60)


PAXOS_STATE_COPY_LOG = "Copied the Paxos state of"


async def restart_and_count_copies(manager: ScyllaClusterManager, servers: list[ServerInfo], idx: int,
                                   mode: str) -> tuple[Session, int]:
    """Restart servers[idx] into `mode` and return a new session and how many times it copied its Paxos state."""
    s = servers[idx]
    mark = await (await manager.server_open_log(s.server_id)).mark()
    cql, _ = await restart_node_into(manager, servers, idx, mode)
    return cql, await count_paxos_state_copies(manager, s, mark)


async def count_paxos_state_copies(manager: ScyllaClusterManager, server: ServerInfo, mark: int) -> int:
    log = await manager.server_open_log(server.server_id)
    return len(await log.grep(PAXOS_STATE_COPY_LOG, from_mark=mark))


async def get_table_id(manager: ScyllaClusterManager, servers: list[ServerInfo], cql: Session,
                       ks: str, table: str) -> UUID | None:
    # The query may go to any node: make every node see the schema changes made so far.
    for s in servers:
        await read_barrier(manager.api, s.ip_addr)
    rows = await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{table}'")
    return rows[0].id if rows else None


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_with_lwt(manager: ScyllaClusterManager):
    """Verify that a vnodes-to-tablets migration keeps the Paxos state of a table (SCYLLADB-1168).

    A node keeps the Paxos state of a table in system.paxos while it stores the table in
    vnodes, and in <table>$paxos once it stores it in tablets. Losing it on the switch
    lets Paxos forget accepted proposals.

    Steps:
    1. Start 3 nodes, one per rack, and create a table with RF=3.
    2. Start the migration. It creates no Paxos state table.
    3. Make every replica accept a proposal for pk=0 without learning it. The LWT
       coordinator creates the Paxos state table, sharing the table's map.
    4. Restart the nodes into tablets one at a time, running an LWT on pk=1 after each
       restart, while the nodes use different stores. Each node copies its Paxos state
       on that restart.
    5. Restart the first node again. It must not copy again: its storage mode did not
       change.
    6. Switch the first node back to vnodes and to tablets again, running an LWT after
       each restart, so that it copies state into stores which already hold some.
    7. A SERIAL read of pk=0 must repair the proposal, which every node now keeps in
       <table>$paxos only.
    8. Finalize, check that the Paxos state table shares the table's tablet map, and run
       another LWT.
    """
    servers = await manager.servers_add(3, cmdline=['--smp', '2'], config={'num_tokens': 16},
                                        property_file=[{'dc': 'dc1', 'rack': f'rack{i}'} for i in range(1, 4)])
    cql, _ = await manager.get_ready_cql(servers)

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}"
    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
        for pk in (0, 1):
            await cql.run_async(f"INSERT INTO {ks}.t (pk, v) VALUES ({pk}, 0) IF NOT EXISTS")

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)
        base_id = await get_table_id(manager, servers, cql, ks, 't')
        assert await get_table_id(manager, servers, cql, ks, 't$paxos') is None, \
            "Preparing the migration created the Paxos state table"

        await leave_accepted_proposal(manager, servers, cql, ks, pk=0, value=1)
        state_id = await get_table_id(manager, servers, cql, ks, 't$paxos')
        assert state_id is not None, "An LWT during the migration did not create the Paxos state table"
        assert await get_base_table(manager, state_id) == base_id, \
            "The Paxos state table does not share the tablet map of its base table"

        counter = LwtCounter(ks, pk=1)
        await counter.step(cql)
        for idx, s in enumerate(servers):
            cql, copies = await restart_and_count_copies(manager, servers, idx, 'tablets')
            assert copies == 1, f"Node {s.server_id} did not copy its Paxos state when switching to tablets"
            await counter.step(cql)

        logger.info("Restarting a node which already switched")
        s = servers[0]
        mark = await (await manager.server_open_log(s.server_id)).mark()
        await manager.server_restart(s.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        assert await count_paxos_state_copies(manager, s, mark) == 0, \
            f"Node {s.server_id} copied its Paxos state again without switching"
        await counter.step(cql)

        logger.info("Switching a node back to vnodes and to tablets again")
        for mode in ('vnodes', 'tablets'):
            cql, copies = await restart_and_count_copies(manager, servers, 0, mode)
            assert copies == 1, f"Node {s.server_id} did not copy its Paxos state when switching to {mode}"
            await counter.step(cql)

        assert await serial_read(cql, ks, 0) == 1, "The migration lost the accepted proposal for pk=0"

        logger.info("Finalizing the migration")
        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)
        await verify_migration_status(manager, servers[0], ks, expected_status='tablets', expected_node_statuses={})
        for s in servers:
            await read_barrier(manager.api, s.ip_addr)
        assert await get_base_table(manager, state_id) == base_id, \
            "The Paxos state table does not share the tablet map of its base table after finalization"
        await counter.step(cql)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_rollback_with_lwt(manager: ScyllaClusterManager):
    """Verify that rolling back a vnodes-to-tablets migration keeps the Paxos state of a table (SCYLLADB-1168).

    Steps:
    1. Start 3 nodes, one per rack, create a table with RF=3 and start the migration.
    2. Restart every node into tablets, and make every replica accept a proposal for
       pk=0 without learning it, so that the nodes keep it in <table>$paxos only.
    3. Restart every node back into vnodes, running an LWT on pk=1 after each restart.
    4. A SERIAL read of pk=0 must repair the proposal.
    5. Finalize the rollback, check that the Paxos state table is gone, and run another LWT.
    """
    servers = await manager.servers_add(3, cmdline=['--smp', '2'], config={'num_tokens': 16},
                                        property_file=[{'dc': 'dc1', 'rack': f'rack{i}'} for i in range(1, 4)])
    cql, _ = await manager.get_ready_cql(servers)

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}"
    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
        for pk in (0, 1):
            await cql.run_async(f"INSERT INTO {ks}.t (pk, v) VALUES ({pk}, 0) IF NOT EXISTS")

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)
        for idx in range(len(servers)):
            cql, _ = await restart_node_into(manager, servers, idx, 'tablets')

        await leave_accepted_proposal(manager, servers, cql, ks, pk=0, value=1)

        counter = LwtCounter(ks, pk=1)
        await counter.step(cql)
        for idx in range(len(servers)):
            cql, _ = await restart_node_into(manager, servers, idx, 'vnodes')
            await counter.step(cql)

        assert await serial_read(cql, ks, 0) == 1, "The rollback lost the accepted proposal for pk=0"

        logger.info("Finalizing the migration (rollback)")
        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)
        await verify_migration_status(manager, servers[0], ks, expected_status='vnodes', expected_node_statuses={})
        assert await get_table_id(manager, servers, cql, ks, 't$paxos') is None, "The rollback did not drop the Paxos state table"
        await counter.step(cql)


async def test_migration_with_lwt_state_of_moved_ranges(manager: ScyllaClusterManager):
    """Verify that nodes switch to tablets while keeping the Paxos state of ranges they lost (SCYLLADB-1168).

    system.paxos keeps the Paxos state of the ranges a node replicated once: nothing removes
    it when a new node takes them over. The tablet maps mirror the current ring, so that
    state has no place in the node's <table>$paxos, and copying it there must not fail
    the restart.

    Steps:
    1. Start 2 nodes, create a table with RF=1 and run an LWT on every key.
    2. Add a third node, which takes over some of the ranges, with their Paxos state left
       on their old owners.
    3. Start the migration and restart every node into tablets.
    4. The old owners must have skipped the state of the moved ranges, and an LWT on
       every key must still apply.
    5. Finalize the migration.
    """
    num_keys = 64
    cfg = {'num_tokens': 16}
    servers = await manager.servers_add(2, cmdline=['--smp', '2'], config=cfg,
                                        property_file={'dc': 'dc1', 'rack': 'rack1'})
    cql, _ = await manager.get_ready_cql(servers)

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}"
    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
        insert = cql.prepare(f"INSERT INTO {ks}.t (pk, v) VALUES (?, 0) IF NOT EXISTS")
        for pk in range(num_keys):
            await cql.run_async(insert, [pk])

        logger.info("Adding a node, which takes over some ranges of the others")
        servers.append(await manager.server_add(cmdline=['--smp', '2'], config=cfg,
                                                property_file={'dc': 'dc1', 'rack': 'rack1'}))
        cql, _ = await manager.get_ready_cql(servers)
        # Cleanup drops the moved data of the table, but not its Paxos state, which is in a
        # system table.
        for s in servers[:2]:
            await manager.api.cleanup_keyspace(s.ip_addr, ks)

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)
        marks = {}
        for idx, s in enumerate(servers):
            log = await manager.server_open_log(s.server_id)
            marks[s.server_id] = (log, await log.mark())
            cql, _ = await restart_node_into(manager, servers, idx, 'tablets')

        skipped = 0
        for log, mark in marks.values():
            for _, match in await log.grep(PAXOS_STATE_COPY_LOG + r" .* skipped (\d+) row\(s\)", from_mark=mark):
                skipped += int(match.group(1))
        assert skipped > 0, "No node skipped the Paxos state of a range it no longer replicates"

        update = cql.prepare(f"UPDATE {ks}.t SET v = 1 WHERE pk = ? IF v = 0")
        for pk in range(num_keys):
            rows = await cql.run_async(update, [pk])
            assert rows[0].applied, f"LWT on pk={pk} did not apply: {rows}"

        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_with_lwt_creates_paxos_state_table_on_copy(manager: ScyllaClusterManager):
    """Verify that a node creates the Paxos state table of a table that saw no LWT during the migration (SCYLLADB-1168).

    LWT coordinators create the Paxos state table of a migrating table only when they run an
    LWT on it. A table whose Paxos state dates from before the migration has none, and the
    node which switches it to tablets has to create it to copy the state into.

    Steps:
    1. Start 3 nodes, one per rack, and create a table with RF=3.
    2. Make every replica accept a proposal for pk=0 without learning it, before the migration.
    3. Start the migration and restart every node into tablets, with no LWT in between.
    4. The Paxos state table must exist and share the table's tablet map, and a SERIAL read
       of pk=0 must repair the proposal.
    """
    servers = await manager.servers_add(3, cmdline=['--smp', '2'], config={'num_tokens': 16},
                                        property_file=[{'dc': 'dc1', 'rack': f'rack{i}'} for i in range(1, 4)])
    cql, _ = await manager.get_ready_cql(servers)

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}"
    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
        await cql.run_async(f"INSERT INTO {ks}.t (pk, v) VALUES (0, 0) IF NOT EXISTS")
        await leave_accepted_proposal(manager, servers, cql, ks, pk=0, value=1)

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)
        for idx in range(len(servers)):
            cql, _ = await restart_node_into(manager, servers, idx, 'tablets')

        base_id = await get_table_id(manager, servers, cql, ks, 't')
        state_id = await get_table_id(manager, servers, cql, ks, 't$paxos')
        assert state_id is not None, "Copying the Paxos state did not create the Paxos state table"
        assert await get_base_table(manager, state_id) == base_id, \
            "The Paxos state table does not share the tablet map of its base table"
        assert await serial_read(cql, ks, 0) == 1, "The migration lost the accepted proposal for pk=0"

        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)
        await verify_migration_status(manager, servers[0], ks, expected_status='tablets', expected_node_statuses={})


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_with_lwt_during_paxos_state_copy(manager: ScyllaClusterManager):
    """Verify that a node keeps out of Paxos while it copies its Paxos state, and copies again after a crash (SCYLLADB-1168).

    Steps:
    1. Start 3 nodes, one per rack, create a table with RF=3 and start the migration.
    2. Make every replica accept a proposal for pk=0 without learning it.
    3. Restart the first node into tablets, pausing its Paxos state copy. It must report
       the copy as a running task, at 0%.
    4. The other nodes must see it alive but not ready, and leave it out of the LWTs
       they coordinate, which must keep applying.
    5. Kill the node in the middle of the copy and start it again. It must copy again,
       report the copy as a done task, at 100%, and publish that it is ready.
    6. Restart the other nodes into tablets. A SERIAL read of pk=0 must repair the proposal,
       and the migration must finalize.
    """
    servers = await manager.servers_add(3, cmdline=['--smp', '2'], config={'num_tokens': 16},
                                        property_file=[{'dc': 'dc1', 'rack': f'rack{i}'} for i in range(1, 4)])
    cql, _ = await manager.get_ready_cql(servers)

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}"
    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
        for pk in (0, 1):
            await cql.run_async(f"INSERT INTO {ks}.t (pk, v) VALUES ({pk}, 0) IF NOT EXISTS")

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)
        await leave_accepted_proposal(manager, servers, cql, ks, pk=0, value=1)

        s, others = servers[0], servers[1:]
        # The check after the copy below needs the proposal on this node.
        await wait_for_local_proposal(cql, s, ks, await get_table_id(manager, servers, cql, ks, 't'))
        logger.info(f"Restarting node {s.server_id} into tablets, pausing its Paxos state copy")
        await manager.api.upgrade_node_to_tablets(s.ip_addr)
        await manager.server_stop_gracefully(s.server_id)
        await manager.server_update_config(s.server_id, "error_injections_at_startup", ["pause_paxos_state_copy"])
        log = await manager.server_open_log(s.server_id)
        mark = await log.mark()
        await manager.server_start(s.server_id, expected_server_up_state=ServerUpState.HOST_ID_QUERIED,
                                   connect_driver=False)
        await log.wait_for("pause_paxos_state_copy: waiting for message", from_mark=mark)
        tm = TaskManagerClient(manager.api)
        tasks = [t for t in await tm.list_tasks(s.ip_addr, "vnodes_to_tablets_migration")
                 if t.type == "paxos_state_copy"]
        logger.info(f"Paxos state copy tasks: {tasks}")
        assert len(tasks) == 1 and tasks[0].state == "running", \
            f"Node {s.server_id} does not report its Paxos state copy as a running task: {tasks}"
        status = await tm.get_task_status(s.ip_addr, tasks[0].task_id)
        assert (status.progress_units, status.progress_total, status.progress_completed) == ("percent", 100, 0), \
            f"Unexpected progress of the paused Paxos state copy: {status}"

        # Coordinators must leave out a node which is alive but not ready, not only a dead one.
        async def replica_ready_seen_by_others(ready: bool):
            for o in others:
                if s.ip_addr not in await manager.api.get_alive_endpoints(o.ip_addr):
                    return None
                if await is_replica_ready(manager, o, s) != ready:
                    return None
            return True
        await wait_for(lambda: replica_ready_seen_by_others(False), time.time() + 60)

        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, others, time.time() + 60)
        counter = LwtCounter(ks, pk=1)
        # A coordinator sends Paxos prepare and accept to every replica it takes as a participant,
        # and handles its own locally. Run an LWT through each of the other nodes: it must send
        # only to the remaining one, leaving out the node which copies.
        for coordinator, target in ((others[0], others[1]), (others[1], others[0])):
            expected = {str(await manager.get_host_id(target.server_id))}
            prepares, accepts = await paxos_targets(cql, counter, coordinator)
            assert prepares == expected and accepts == expected, \
                f"Node {coordinator.server_id} sent Paxos prepare to {prepares} and accept to {accepts}," \
                f" expected {expected} only, while node {s.server_id} copies its Paxos state"

        logger.info(f"Killing node {s.server_id} in the middle of its Paxos state copy")
        await manager.server_stop(s.server_id, convict=True)
        await manager.server_update_config(s.server_id, "error_injections_at_startup", [])
        # Keep the finished task, to check its progress.
        await manager.server_update_config(s.server_id, "task_ttl_in_seconds", 3600)
        mark = await log.mark()
        await manager.server_start(s.server_id)
        assert await count_paxos_state_copies(manager, s, mark) == 1, \
            f"Node {s.server_id} did not copy its Paxos state again after a crash during the copy"
        tasks = [t for t in await tm.list_tasks(s.ip_addr, "vnodes_to_tablets_migration")
                 if t.type == "paxos_state_copy"]
        assert len(tasks) == 1 and tasks[0].state == "done", \
            f"Node {s.server_id} does not report its Paxos state copy as a done task: {tasks}"
        status = await tm.get_task_status(s.ip_addr, tasks[0].task_id)
        assert status.progress_completed == 100, f"Unexpected progress of the finished Paxos state copy: {status}"
        await wait_for(lambda: replica_ready_seen_by_others(True), time.time() + 60)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        # The SERIAL read of pk=0 below succeeds with the proposal on any two nodes. Check that
        # the copy redone after the crash kept it on this one.
        state = await local_paxos_state(cql, s, ks, '0x00000000')
        assert {'proposal', 'proposal_ballot'} <= state, \
            f"Node {s.server_id} lost the accepted proposal for pk=0 in its Paxos state copy: {state}"
        await counter.step(cql)

        for idx in range(1, len(servers)):
            cql, _ = await restart_node_into(manager, servers, idx, 'tablets')
            await counter.step(cql)
        assert await serial_read(cql, ks, 0) == 1, "The migration lost the accepted proposal for pk=0"

        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)
        await verify_migration_status(manager, servers[0], ks, expected_status='tablets', expected_node_statuses={})
        await counter.step(cql)


async def start_with_paused_copy(manager: ScyllaClusterManager, s: ServerInfo, mode: str) -> int:
    """Restart `s` into `mode`, 'tablets' or 'vnodes', pausing its Paxos state copy.

    Returns the log mark from before the start. Message the pause_paxos_state_copy injection to resume.
    """
    logger.info(f"Restarting node {s.server_id} into {mode}, pausing its Paxos state copy")
    if mode == 'tablets':
        await manager.api.upgrade_node_to_tablets(s.ip_addr)
    else:
        await manager.api.downgrade_node_to_vnodes(s.ip_addr)
    await manager.server_stop_gracefully(s.server_id)
    await manager.server_update_config(s.server_id, "error_injections_at_startup", ["pause_paxos_state_copy"])
    log = await manager.server_open_log(s.server_id)
    mark = await log.mark()
    await manager.server_start(s.server_id, expected_server_up_state=ServerUpState.HOST_ID_QUERIED,
                               connect_driver=False)
    await log.wait_for("pause_paxos_state_copy: waiting for message", from_mark=mark)
    # The node reads the injection at startup only. Keep later restarts from pausing.
    await manager.server_update_config(s.server_id, "error_injections_at_startup", [])
    return mark


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_with_lwt_drop_during_paxos_state_copy(manager: ScyllaClusterManager):
    """Verify that a node completes its Paxos state copy if a migrating table is dropped meanwhile (SCYLLADB-1168).

    Steps:
    1. Start 3 nodes, one per rack, and create tables t, u and w with RF=3. Run an LWT on each,
       so that every node has Paxos state for them. Start the migration.
    2. Restart the first node into tablets, pausing its Paxos state copy. Drop u and resume.
       The node must boot, and keep the Paxos state of t.
    3. Restart the first node back into vnodes, pausing its Paxos state copy. Drop w and resume.
       The node must boot.
    4. The rollback must finalize.
    """
    servers = await manager.servers_add(3, cmdline=['--smp', '2'], config={'num_tokens': 16},
                                        property_file=[{'dc': 'dc1', 'rack': f'rack{i}'} for i in range(1, 4)])
    cql, _ = await manager.get_ready_cql(servers)

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}"
    async with new_test_keyspace(manager, ks_opts) as ks:
        for table in ('t', 'u', 'w'):
            await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int PRIMARY KEY, v int)")
            # At CL=ALL, the learn reaches every node before the INSERT returns.
            await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.{table} (pk, v) VALUES (0, 0) IF NOT EXISTS",
                                                consistency_level=ConsistencyLevel.ALL))

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)

        s, others = servers[0], servers[1:]
        for mode, dropped in (('tablets', 'u'), ('vnodes', 'w')):
            mark = await start_with_paused_copy(manager, s, mode)
            cql = await reconnect_driver(manager)
            await wait_for_cql_and_get_hosts(cql, others, time.time() + 60)
            logger.info(f"Dropping {ks}.{dropped} while node {s.server_id} has its Paxos state copy paused")
            await cql.run_async(f"DROP TABLE {ks}.{dropped}")
            # Make the paused node see the drop before its copy resumes.
            await read_barrier(manager.api, s.ip_addr)
            await manager.api.message_injection(s.ip_addr, "pause_paxos_state_copy")
            await wait_for_replica_ready(manager, servers, s)
            assert await count_paxos_state_copies(manager, s, mark) == 1, \
                f"Node {s.server_id} did not copy its Paxos state when switching to {mode} after a drop"
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)
            if mode == 'tablets':
                state = await local_paxos_state(cql, s, ks, '0x00000000')
                assert 'most_recent_commit_at' in state, \
                    f"Node {s.server_id} lost the Paxos state of pk=0 of t in its copy: {state}"

        logger.info("Finalizing the migration (rollback)")
        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)
        await verify_migration_status(manager, servers[0], ks, expected_status='vnodes', expected_node_statuses={})


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_rollback_with_lwt_after_truncate(manager: ScyllaClusterManager):
    """Test that Paxos repair doesn't resurrect truncated data after a rollback.

    paxos_state::learn() compares the truncation time with the ballot of the decision, not with
    the timestamps of its mutation. If the copy back into system.paxos paired the ballot of a
    decision pruned in $paxos with an older commit value left in system.paxos, Paxos repair
    would apply that value past the TRUNCATE.

    Steps, with nodes A, B and C, RF=3:
    1. Vnodes: commit v=1,w=1 for pk=0 while A's prune is held, then kill A. A's system.paxos
       keeps (B1, V1); B and C prune theirs.
    2. Restart A into tablets: it copies (B1, V1) into t$paxos.
    3. TRUNCATE the table on every replica.
    4. With C down, commit v=2 (w unset) and let A and B prune it: A's t$paxos holds B2 without a
       value, C stays at B1.
    5. Restart A back into vnodes: system.paxos gets B2 next to the old V1.
    6. With B down and C up, run an LWT: the proposer sees C behind B2 and repairs it.
    7. A read at ALL must not return w=1, which the TRUNCATE removed.
    """
    cfg = {'num_tokens': 16, 'hinted_handoff_enabled': False}
    servers = await manager.servers_add(3, cmdline=['--smp', '1'], config=cfg,
                                        property_file=[{'dc': 'dc1', 'rack': f'rack{i}'} for i in range(1, 4)])
    a, b, c = servers
    cql, _ = await manager.get_ready_cql(servers)

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}"
    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int, w int)")
        await manager.api.create_vnode_tablet_migration(a.ip_addr, ks)

        logger.info("1. Commit V1 while A's prune is held, then kill A")
        await manager.api.enable_injection(a.ip_addr, "paxos_state_prune_wait", one_shot=False)
        # At CL=ALL, A saves V1 before the INSERT returns.
        rows = await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk, v, w) VALUES (0, 1, 1) IF NOT EXISTS",
                                                   consistency_level=ConsistencyLevel.ALL))
        assert rows[0].applied, f"The LWT committing V1 did not apply: {rows}"
        await manager.api.upgrade_node_to_tablets(a.ip_addr)
        await manager.server_stop(a.server_id, convict=True)

        logger.info("2. Restart A into tablets: it copies (B1, V1) into t$paxos")
        await manager.server_start(a.server_id)
        await wait_for_replica_ready(manager, servers, a)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        state = await local_paxos_state(cql, a, ks, '0x00000000')
        assert 'most_recent_commit' in state, f"Node {a.server_id} did not copy V1 into t$paxos: {state}"

        logger.info("3. TRUNCATE")
        await cql.run_async(f"TRUNCATE {ks}.t")
        rows = await cql.run_async(SimpleStatement(f"SELECT * FROM {ks}.t WHERE pk = 0",
                                                   consistency_level=ConsistencyLevel.ALL))
        assert not rows, f"TRUNCATE left rows behind: {rows}"

        logger.info("4. Commit V2 with C down")
        await manager.server_stop(c.server_id, convict=True)
        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, [a, b], time.time() + 60)
        rows = await cql.run_async(f"INSERT INTO {ks}.t (pk, v) VALUES (0, 2) IF NOT EXISTS")
        assert rows[0].applied, f"The LWT committing V2 did not apply: {rows}"
        # The coordinator prunes in the background.
        await wait_for_local_prune(cql, a, ks)

        logger.info("5. Restart A back into vnodes")
        await manager.api.downgrade_node_to_vnodes(a.ip_addr)
        await manager.server_restart(a.server_id)
        await wait_for_replica_ready(manager, [a, b], a)

        logger.info("6. With B down and C up, run an LWT: the proposer repairs C")
        await manager.server_start(c.server_id)
        await manager.server_stop(b.server_id, convict=True)
        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, [a, c], time.time() + 60)
        rows = await cql.run_async(SimpleStatement(f"SELECT v, w FROM {ks}.t WHERE pk = 0",
                                                   consistency_level=ConsistencyLevel.QUORUM))
        assert not rows or rows[0].w is None, f"Truncated data came back before the repair: {rows}"
        await cql.run_async(f"UPDATE {ks}.t SET v = 3 WHERE pk = 0 IF v = 2")

        logger.info("7. Read at ALL: w must stay truncated")
        await manager.server_start(b.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        rows = await cql.run_async(SimpleStatement(f"SELECT v, w FROM {ks}.t WHERE pk = 0",
                                                   consistency_level=ConsistencyLevel.ALL))
        assert rows and rows[0].w is None, f"Paxos repair resurrected truncated data: {rows}"
        await manager.api.finalize_vnode_tablet_migration(a.ip_addr, ks)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_rollback_with_lwt_after_tombstone_gc(manager: ScyllaClusterManager):
    """Test that Paxos repair doesn't resurrect deleted data after a rollback and tombstone GC.

    If the copy back into system.paxos paired the ballot of a decision pruned in $paxos with an
    older commit value left in system.paxos, Paxos repair would apply that value once tombstone
    GC purged the deletion that the newer decision made.

    Steps, with nodes A, B and C, RF=3:
    1. Vnodes: commit V1 = INSERT r1 while A's prune is held, then kill A. A's system.paxos keeps
       (B1, V1).
    2. Restart A into tablets: it copies (B1, V1) into t$paxos.
    3. With C down, commit V2 = DELETE r1, and let A and B prune it: A's t$paxos holds B2 without
       a value, C stays at B1.
    4. Restart A back into vnodes and finalize the rollback.
    5. Repair, as the migration guide asks after a rollback: C gets the tombstone of r1, its Paxos
       state stays at B1.
    6. Compact every replica: repair-mode tombstone GC purges the tombstone and r1.
    7. With B down, run an LWT on the partition: the proposer sees C behind B2 and repairs it.
    8. A read at ALL must not return r1, which V2 deleted.
    """
    # Without the flush cache, the repair time, which bounds tombstone GC, is the time of the repair.
    cfg = {'num_tokens': 16, 'hinted_handoff_enabled': False, 'repair_hints_batchlog_flush_cache_time_in_ms': 0}
    servers = await manager.servers_add(3, cmdline=['--smp', '1'], config=cfg,
                                        property_file=[{'dc': 'dc1', 'rack': f'rack{i}'} for i in range(1, 4)])
    a, b, c = servers
    cql, _ = await manager.get_ready_cql(servers)

    async def read_r1(cl):
        return await cql.run_async(SimpleStatement(f"SELECT * FROM {ks}.t WHERE pk = 0 AND ck = 1",
                                                   consistency_level=cl))

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}"
    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int, ck int, v int, PRIMARY KEY (pk, ck))"
                            " WITH tombstone_gc = {'mode': 'repair', 'propagation_delay_in_seconds': '0'}")
        await manager.api.create_vnode_tablet_migration(a.ip_addr, ks)

        logger.info("1. Commit V1 = INSERT r1 while A's prune is held, then kill A")
        await manager.api.enable_injection(a.ip_addr, "paxos_state_prune_wait", one_shot=False)
        # At CL=ALL, A saves V1 before the INSERT returns.
        rows = await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk, ck, v) VALUES (0, 1, 1) IF NOT EXISTS",
                                                   consistency_level=ConsistencyLevel.ALL))
        assert rows[0].applied, f"The LWT committing V1 did not apply: {rows}"
        await manager.api.upgrade_node_to_tablets(a.ip_addr)
        await manager.server_stop(a.server_id, convict=True)

        logger.info("2. Restart A into tablets: it copies (B1, V1) into t$paxos")
        await manager.server_start(a.server_id)
        await wait_for_replica_ready(manager, servers, a)

        logger.info("3. Commit V2 = DELETE r1 with C down")
        await manager.server_stop(c.server_id, convict=True)
        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, [a, b], time.time() + 60)
        state = await local_paxos_state(cql, a, ks, '0x00000000')
        assert 'most_recent_commit' in state, f"Node {a.server_id} did not copy V1 into t$paxos: {state}"
        rows = await cql.run_async(f"DELETE FROM {ks}.t WHERE pk = 0 AND ck = 1 IF EXISTS")
        assert rows[0].applied, f"The LWT committing V2 did not apply: {rows}"
        # The coordinator prunes in the background.
        await wait_for_local_prune(cql, a, ks)

        logger.info("4. Restart A back into vnodes, then finalize the rollback")
        await manager.api.downgrade_node_to_vnodes(a.ip_addr)
        await manager.server_restart(a.server_id)
        await wait_for_replica_ready(manager, [a, b], a)
        await manager.server_start(c.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        await manager.api.finalize_vnode_tablet_migration(a.ip_addr, ks)

        logger.info("5. Repair the table on every node")
        for s in servers:
            await manager.api.repair(s.ip_addr, ks, "t")

        logger.info("6. Flush and compact every replica, purging the tombstone and r1")
        for s in servers:
            await manager.api.keyspace_flush(s.ip_addr, ks, "t")
            await manager.api.keyspace_compaction(s.ip_addr, ks, "t")
        for h in await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60):
            frags = await cql.run_async(f"SELECT * FROM MUTATION_FRAGMENTS({ks}.t) WHERE pk = 0", host=h)
            assert not frags, f"Compaction didn't purge the tombstone of r1 on {h}: {frags}"

        logger.info("7. With B down, run an LWT on the partition: the proposer repairs C")
        await manager.server_stop(b.server_id, convict=True)
        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, [a, c], time.time() + 60)
        rows = await read_r1(ConsistencyLevel.QUORUM)
        assert not rows, f"r1 came back before the repair: {rows}"
        await cql.run_async(f"INSERT INTO {ks}.t (pk, ck, v) VALUES (0, 2, 2) IF NOT EXISTS")

        logger.info("8. Read r1 at ALL")
        await manager.server_start(b.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        rows = await read_r1(ConsistencyLevel.ALL)
        assert not rows, f"Paxos repair resurrected r1 after tombstone GC: {rows}"


async def test_migration_nonexistent_keyspace(manager: ScyllaClusterManager):
    """Verify that migration APIs fail on a non-existent keyspace."""
    server, cql = await setup_single_node(manager)

    with pytest.raises(HTTPError, match="Can't find a keyspace"):
        await manager.api.create_vnode_tablet_migration(server.ip_addr, "ks")
    with pytest.raises(HTTPError, match="Can't find a keyspace"):
        await manager.api.get_vnode_tablet_migration_status(server.ip_addr, "ks")
    with pytest.raises(HTTPError, match="Can't find a keyspace"):
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, "ks")


async def test_migration_already_tablets(manager: ScyllaClusterManager):
    """Verify that starting migration on a keyspace that already uses tablets fails."""
    server, cql = await setup_single_node(manager)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks_tablets:
        with pytest.raises(HTTPError, match="already uses tablets"):
            await manager.api.create_vnode_tablet_migration(server.ip_addr, ks_tablets)


async def test_migration_empty_keyspace(manager: ScyllaClusterManager):
    """Verify that starting migration on a keyspace with no tables fails."""
    server, cql = await setup_single_node(manager)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks_empty:
        with pytest.raises(HTTPError, match="has no tables to migrate"):
            await manager.api.create_vnode_tablet_migration(server.ip_addr, ks_empty)


async def test_migration_finalize_without_migration(manager: ScyllaClusterManager):
    """Verify that finalizing migration without starting one first fails."""
    server, cql = await setup_single_node(manager)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks_vnodes:
        await cql.run_async(f"CREATE TABLE {ks_vnodes}.t (pk int PRIMARY KEY)")
        with pytest.raises(HTTPError, match="does not have a tablet map"):
            await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks_vnodes)


async def test_migration_upgrade_without_migration(manager: ScyllaClusterManager):
    """Verify that upgrading a node to tablets without an active migration fails."""
    server, cql = await setup_single_node(manager)

    with pytest.raises(HTTPError, match="no migration is in progress"):
        await manager.api.upgrade_node_to_tablets(server.ip_addr)


async def test_migration_overlapping_migrations(manager: ScyllaClusterManager):
    """Verify that starting a second migration while one is already in progress fails."""
    server, cql = await setup_single_node(manager)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks1:
        await cql.run_async(f"CREATE TABLE {ks1}.t (pk int PRIMARY KEY)")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks1)
        await manager.api.upgrade_node_to_tablets(server.ip_addr)

        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks2:
            await cql.run_async(f"CREATE TABLE {ks2}.t (pk int PRIMARY KEY)")
            with pytest.raises(HTTPError, match="Another migration is in progress"):
                await manager.api.create_vnode_tablet_migration(server.ip_addr, ks2)

        # Rollback: schema changes are not yet supported for migrating keyspaces.
        # TODO: Remove this once support is added.
        await manager.api.downgrade_node_to_vnodes(server.ip_addr)
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks1)


async def test_migration_finalize_before_upgrade(manager: ScyllaClusterManager):
    """Verify that finalizing migration before the node has finished upgrading fails."""
    server, cql = await setup_single_node(manager)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY)")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)
        await manager.api.upgrade_node_to_tablets(server.ip_addr)

        with pytest.raises(HTTPError, match=fr"Migration finalization failed for keyspace '{ks}': Node .* has not yet migrated table {ks}.t to tablets"):
            await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        # Rollback: schema changes are not yet supported for migrating keyspaces.
        # TODO: Remove this once support is added.
        await manager.api.downgrade_node_to_vnodes(server.ip_addr)
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)


async def test_migration_task_not_abortable(manager: ScyllaClusterManager):
    """Verify that aborting a vnodes-to-tablets migration task via the task manager fails."""
    server, cql = await setup_single_node(manager)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY)")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)

        tm = TaskManagerClient(manager.api)
        tasks = await tm.list_tasks(server.ip_addr, "vnodes_to_tablets_migration")
        ks_tasks = [t for t in tasks if t.keyspace == ks and t.type == "vnodes_to_tablets_migration"]
        assert len(ks_tasks) == 1, f"Expected 1 migration task for keyspace '{ks}', got {len(ks_tasks)}"

        task = ks_tasks[0]
        status = await tm.get_task_status(server.ip_addr, task.task_id)
        assert status.is_abortable is False, f"Expected task to be non-abortable, got is_abortable={status.is_abortable}"

        with pytest.raises(HTTPError, match="cannot be aborted"):
            await tm.abort_task(server.ip_addr, task.task_id)

        # Rollback: schema changes are not yet supported for migrating keyspaces.
        # TODO: Remove this once support is added.
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)


async def test_migration_wait_task(manager: ScyllaClusterManager):
    """Verify that the task manager "wait" API works for vnodes-to-tablets migration tasks.

    Exercises two scenarios:
    1. Wait on a migration task that is rolled back — expect "suspended" state.
    2. Wait on a migration task that completes successfully — expect "done" state.
    """
    server, cql = await setup_single_node(manager)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY)")

        tm = TaskManagerClient(manager.api)

        # Scenario 1: wait + rollback

        logger.info("Starting migration")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)

        tasks = await tm.list_tasks(server.ip_addr, "vnodes_to_tablets_migration")
        migration_tasks = [t for t in tasks if t.type == "vnodes_to_tablets_migration"]
        assert len(migration_tasks) == 1
        assert migration_tasks[0].keyspace == ks
        task_id = migration_tasks[0].task_id

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        logger.info(f"Starting wait on the migration task '{task_id}'")
        wait_task = asyncio.create_task(tm.wait_for_task(server.ip_addr, task_id))

        await log.wait_for('migration_virtual_task: waiting for vnodes-to-tablets migration to finish', from_mark=mark)

        logger.info("Rolling back migration")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Expecting wait to finish with 'suspended' state")
        wait_status = await wait_task
        assert wait_status.state == "suspended", f"Expected 'suspended' after rollback, got '{wait_status.state}'"
        assert wait_status.progress_completed == 0, f"Expected 0 upgraded nods for rolled back migration, got {wait_status.progress_completed}"

        # Scenario 2: wait + full migration

        logger.info("Starting migration again")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)

        tasks = await tm.list_tasks(server.ip_addr, "vnodes_to_tablets_migration")
        migration_tasks = [t for t in tasks if t.type == "vnodes_to_tablets_migration"]
        assert len(migration_tasks) == 1
        assert migration_tasks[0].keyspace == ks
        task_id = migration_tasks[0].task_id

        logger.info("Marking the node for tablets migration and restarting")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql([server])

        mark = await log.mark()

        logger.info(f"Starting wait on the migration task '{task_id}'")
        wait_task = asyncio.create_task(tm.wait_for_task(server.ip_addr, task_id))

        await log.wait_for('migration_virtual_task: waiting for vnodes-to-tablets migration to finish', from_mark=mark)

        logger.info("Finalizing migration")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Expecting wait to finish with 'done' state")
        wait_status = await wait_task
        assert wait_status.state == "done", f"Expected 'done' after finalization, got '{wait_status.state}'"
        assert wait_status.progress_completed == 1, f"Expected 1 upgraded node for completed migration, got {wait_status.progress_completed}"


@pytest.mark.parametrize("num_keyspaces", [2, pytest.param(100, marks=pytest.mark.no_parallel)])
async def test_migration_multiple_keyspaces(manager: ScyllaClusterManager, num_keyspaces: int):
    """Verify that multiple keyspaces can be migrated from vnodes to tablets simultaneously.

    The 100-keyspace variant checks that the migration handles many keyspaces at once
    (100 tablet maps in group0, 100 finalization requests). The count is bounded by the
    memory of a test.py node: after the restart every migrating table is loaded with one
    storage group per tablet, and 200 keyspaces already exhaust shard 0 during startup.
    """
    num_shards = 3
    tokens_per_node = 16

    logger.info(f"Starting a node with {num_shards} shards and {tokens_per_node} random tokens")
    cfg = {'num_tokens': tokens_per_node}
    servers = await manager.servers_add(1, cmdline=['--smp', str(num_shards)], config=cfg)
    server = servers[0]
    host_id = await manager.get_host_id(server.server_id)

    cql, _ = await manager.get_ready_cql(servers)

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}"

    keyspaces = []
    logger.info(f"Creating {num_keyspaces} vnode keyspaces with tables")
    for _ in range(num_keyspaces):
        ks = await create_new_test_keyspace(cql, ks_opts)
        keyspaces.append(ks)
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, c int)")

    logger.info("Preparing all keyspaces for migration (creating tablet maps)")
    for ks in keyspaces:
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)

    logger.info("Marking node for tablets migration and restarting")
    await manager.api.upgrade_node_to_tablets(server.ip_addr)
    await manager.server_restart(server.server_id)
    await reconnect_driver(manager)
    cql, _ = await manager.get_ready_cql(servers)

    logger.info("Verifying first and last keyspaces show as migrating")
    for ks in [keyspaces[0], keyspaces[-1]]:
        await verify_migration_status(manager, server, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id: ('tablets', 'tablets')})

    logger.info("Finalizing migration for first keyspace")
    await manager.api.finalize_vnode_tablet_migration(server.ip_addr, keyspaces[0])

    logger.info("Verifying first keyspace has tablets enabled")
    res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{keyspaces[0]}'")
    assert len(res) == 1 and res[0].initial_tablets is not None, \
        "First keyspace should use tablets after finalization"

    logger.info("Verifying intended_storage_mode is preserved (other keyspaces still migrating)")
    rows = await cql.run_async("SELECT host_id, intended_storage_mode FROM system.topology WHERE key = 'topology'")
    for row in rows:
        assert row.intended_storage_mode is not None, \
            f"intended_storage_mode should be preserved for node {row.host_id} while other keyspaces are still migrating"

    # Each finalization is a separate global topology request, and the coordinator processes
    # them one by one, so this phase grows with the number of keyspaces.
    logger.info("Finalizing migration for remaining keyspaces")
    await asyncio.gather(*(manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks) for ks in keyspaces[1:]))

    logger.info("Verifying all keyspaces have tablets enabled")
    rows = await cql.run_async("SELECT keyspace_name, initial_tablets FROM system_schema.scylla_keyspaces")
    tablet_enabled = {r.keyspace_name for r in rows if r.initial_tablets is not None}
    not_migrated = [ks for ks in keyspaces if ks not in tablet_enabled]
    assert not not_migrated, f"Keyspaces still using vnodes after migration: {not_migrated}"

    logger.info("Verifying intended_storage_mode is cleared (no more migrating keyspaces)")
    rows = await cql.run_async("SELECT host_id, intended_storage_mode FROM system.topology WHERE key = 'topology'")
    for row in rows:
        assert row.intended_storage_mode is None, \
            f"intended_storage_mode should be cleared for node {row.host_id} after all migrations are done, got '{row.intended_storage_mode}'"


async def tables_with_tablet_map(manager: ScyllaClusterManager, server: ServerInfo, ks: str, tables: list[str]) -> list[str]:
    """Return the tables among `tables` which have a tablet map, as seen by `server`."""
    return [t for t in tables if await get_tablet_count(manager, server, ks, t) > 0]


async def assert_all_tables_have_tablet_map(manager: ScyllaClusterManager, server: ServerInfo, ks: str, tables: list[str]):
    mapped = await tables_with_tablet_map(manager, server, ks, tables)
    missing = sorted(set(tables) - set(mapped))
    assert not missing, f"tables of {ks} without a tablet map: {missing}"


# Logged by the topology coordinator after it commits a command of a prepare_migration
# request which leaves the request in the queue, i.e. after every command but the last.
# The coordinator logs it once the command is applied, so a pass which loses its guard and
# retries doesn't add to the count.
PREPARE_PART_LOG = r"Committed a part of the vnodes-to-tablets migration preparation of keyspace"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_prepare_resumed_after_coordinator_change(manager: ScyllaClusterManager, scale_timeout):
    """Verify that preparing a migration survives losing the topology coordinator.

    The tablet maps of a keyspace are written by several group0 commands, and the request
    stays in the queue until the last one. If the coordinator dies in between, the next
    coordinator has to pick the request up and write the maps which are still missing,
    so that the keyspace doesn't end up with tablet maps for only some of its tables.
    """
    num_tables = 4

    cfg = {'num_tokens': 16}
    property_file = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]
    servers = await manager.servers_add(3, cmdline=['--smp', '2'], config=cfg, property_file=property_file)
    cql, _ = await manager.get_ready_cql(servers)

    coordinator = await get_coordinator_host(manager)
    coordinator_host_id = await manager.get_host_id(coordinator.server_id)
    other = [s for s in servers if s.server_id != coordinator.server_id]
    logger.info(f"Topology coordinator is {coordinator.server_id}")

    for s in servers:
        await manager.api.enable_injection(s.ip_addr, 'prepare_migration_one_table_per_command',
                                           one_shot=False)
    # Only the current coordinator pauses; whoever takes over must run to completion.
    await manager.api.enable_injection(coordinator.ip_addr, 'prepare_migration_after_part',
                                       one_shot=True)
    # The injection state comes back per shard, so the list is never empty by itself.
    armed = await manager.api.get_injection(coordinator.ip_addr, 'prepare_migration_after_part')
    assert any(shard['enabled'] for shard in armed), \
        f"the pause injection is not armed on the coordinator: {armed}"

    async with new_migrating_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}") as ks:
        tables = [f't{i}' for i in range(num_tables)]
        for t in tables:
            await cql.run_async(f"CREATE TABLE {ks}.{t} (pk int PRIMARY KEY, c int)")

        # Drive the request from a node which is not going away, so that the API call
        # survives the coordinator being stopped.
        logger.info("Starting prepare from a non-coordinator node")
        prepare = asyncio.create_task(
                manager.api.create_vnode_tablet_migration(other[0].ip_addr, ks))
        try:
            logger.info("Waiting for the coordinator to commit the first command")
            await manager.api.wait_for_injection_enter(coordinator.ip_addr, 'prepare_migration_after_part',
                                                       deadline=time.time() + scale_timeout(60))

            # Kill it rather than shutting it down: a graceful stop waits for the topology
            # coordinator fiber, which is parked in the injection, and this is meant to
            # stand for a coordinator which dies in the middle of the request anyway.
            logger.info(f"Killing the coordinator {coordinator.server_id}")
            await manager.server_stop(coordinator.server_id, convict=True)
            await wait_new_coordinator_elected(manager, coordinator_host_id, time.time() + scale_timeout(120))

            logger.info("Waiting for the new coordinator to finish preparing")
            await prepare
        finally:
            # Whatever failed above, don't leave the API call dangling, and surface its
            # own error rather than a timeout waiting for something it never started.
            if not prepare.done():
                prepare.cancel()
            await asyncio.gather(prepare, return_exceptions=True)

        # Every table must have a map, including the ones the stopped coordinator wrote.
        await assert_all_tables_have_tablet_map(manager, other[0], ks, tables)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_prepare_with_replace_between_commands(manager: ScyllaClusterManager, scale_timeout):
    """Verify that a node replaced between two commands of a preparation is in every map.

    A replace request goes before a queued prepare_migration request, so it can run
    between two of its commands. The replace moves the tablet maps written before it off
    the replaced node, and the commands after it build theirs from the ring it leaves,
    which has the same tokens but the replacing node in place of the replaced one. Either
    way every table has to end up with the replacing node as a replica, with no trace of
    the replaced one and no tablet left in a transition.
    """
    num_nodes = 3
    num_tables = 4
    cmdline = ['--smp', '2']
    cfg = {'num_tokens': 16}
    property_file = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, num_nodes + 1)]
    servers = await manager.servers_add(num_nodes, cmdline=cmdline, config=cfg, property_file=property_file)
    cql, _ = await manager.get_ready_cql(servers)

    # Keep the coordinator, which pauses between the commands, and drive the request from
    # the node which is neither it nor the one replaced.
    coordinator = await get_coordinator_host(manager)
    replaced, survivor = [s for s in servers if s.server_id != coordinator.server_id]
    replaced_host_id = await manager.get_host_id(replaced.server_id)
    logger.info(f"Topology coordinator is {coordinator.server_id}, replacing {replaced.server_id}")

    for s in servers:
        await manager.api.enable_injection(s.ip_addr, 'prepare_migration_one_table_per_command',
                                           one_shot=False)
    await manager.api.enable_injection(coordinator.ip_addr, 'prepare_migration_after_part',
                                       one_shot=True)

    async with new_migrating_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}") as ks:
        tables = [f't{i}' for i in range(num_tables)]
        for t in tables:
            await cql.run_async(f"CREATE TABLE {ks}.{t} (pk int PRIMARY KEY, c int)")

        log = await manager.server_open_log(coordinator.server_id)
        coordinator_host = cql.cluster.metadata.get_host(coordinator.ip_addr)

        logger.info("Starting prepare, pausing after its first command")
        prepare = asyncio.create_task(
                manager.api.create_vnode_tablet_migration(survivor.ip_addr, ks))
        replace = None
        try:
            await manager.api.wait_for_injection_enter(coordinator.ip_addr, 'prepare_migration_after_part',
                                                       deadline=time.time() + scale_timeout(60))
            mapped = await tables_with_tablet_map(manager, survivor, ks, tables)
            assert len(mapped) == 1, f"expected exactly one table with a tablet map before the replace, got {mapped}"

            logger.info(f"Killing node {replaced.server_id} and replacing it")
            await manager.server_stop(replaced.server_id, convict=True)
            replace_cfg = ReplaceConfig(replaced_id=replaced.server_id, reuse_ip_addr=False, use_host_id=True)
            replace = asyncio.create_task(
                    manager.server_add(replace_cfg, cmdline=cmdline, property_file=replaced.property_file(), config=cfg))

            # The coordinator can't run the replace while it is parked in the injection, so
            # let it go only once the replace is queued: it takes the replace before the
            # next command of the preparation.
            async def replace_queued():
                rows = await cql.run_async("SELECT topology_request FROM system.topology WHERE key = 'topology'",
                                           host=coordinator_host)
                return True if any(row.topology_request == 'replace' for row in rows) else None
            await wait_for(replace_queued, time.time() + scale_timeout(120))

            mark = await log.mark()
            await manager.api.message_injection(coordinator.ip_addr, 'prepare_migration_after_part')
            new_server = await replace
            await prepare
        finally:
            tasks = [task for task in (prepare, replace) if task is not None]
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        # Guard against the replace not having run between the commands, which would leave
        # the test covering nothing it says it does: no command of the preparation may
        # come after the pause and before the replace finishes, and the rest come after it.
        # The first command was logged before the pause and the last completes the request
        # rather than leaving it queued, so that leaves two.
        replace_done, _ = await log.wait_for(r"updating topology state: replace: read fence completed", from_mark=mark)
        parts = await log.grep(PREPARE_PART_LOG, from_mark=mark)
        parts_after_replace = await log.grep(PREPARE_PART_LOG, from_mark=replace_done)
        assert len(parts_after_replace) == len(parts) == num_tables - 2, \
            f"expected all {num_tables - 2} remaining partial command(s) after the replace, found"\
            f" {len(parts)} after the pause and {len(parts_after_replace)} of them after the replace"

        await reconnect_driver(manager)
        live_servers = [coordinator, survivor, new_server]
        cql, _ = await manager.get_ready_cql(live_servers)
        expected_hosts = {await manager.get_host_id(s.server_id) for s in live_servers}
        assert replaced_host_id not in expected_hosts

        # With RF equal to the number of nodes every tablet has every node as a replica.
        await read_barrier(manager.api, survivor.ip_addr)
        host = cql.cluster.metadata.get_host(survivor.ip_addr)
        for t in tables:
            table_id = await manager.get_table_or_view_id(ks, t)
            rows = await cql.run_async(
                    f"SELECT last_token, replicas, new_replicas, stage, transition FROM system.tablets WHERE table_id = {table_id}",
                    host=host)
            assert rows, f"table {ks}.{t} has no tablet map"
            for row in rows:
                replica_hosts = {str(host_id) for host_id, _ in row.replicas}
                assert replica_hosts == expected_hosts, \
                    f"tablet of {ks}.{t} at token {row.last_token}: expected replicas {expected_hosts}, got {replica_hosts}"
                assert row.new_replicas is None and row.stage is None and row.transition is None, \
                    f"tablet of {ks}.{t} at token {row.last_token} is still in a transition:"\
                    f" new_replicas={row.new_replicas}, stage={row.stage}, transition={row.transition}"


@pytest.mark.slow
async def test_migration_tablet_maps_exceed_command_size(manager: ScyllaClusterManager):
    """Verify a keyspace whose tablet maps really exceed what one group0 command carries.

    Unlike the unit test test_prepare_splits_tablet_maps_across_commands, which shrinks
    the budget to nothing with an error injection, this one builds a keyspace whose maps
    exceed the real per-command budget - half of max_command_size, or the largest message
    rpc admits, whichever is smaller - so that the size accounting itself is exercised:
    with 512 tokens on each of 3 nodes a table has 1537 tablets, and a tablet row with 3
    replicas takes a few hundred bytes, so a table is around half a megabyte and a few
    dozen of them pass the budget.

    This is the shape of keyspace SCYLLADB-1149 is about; before the maps were written by
    several commands, a keyspace like this could not be migrated at all.
    """
    # The budget is not a fixed number - it follows the memory a shard has - so aim past
    # it rather than at it: these tables come to about twice what one command carries. The
    # assertion below catches it if that stops being true.
    num_tables = 60

    cfg = {'num_tokens': 512}
    property_file = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]
    servers = await manager.servers_add(3, cmdline=['--smp', '2'], config=cfg, property_file=property_file)
    cql, _ = await manager.get_ready_cql(servers)

    async with new_migrating_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': false}") as ks:
        tables = [f't{i}' for i in range(num_tables)]
        logger.info(f"Creating {num_tables} tables")
        for t in tables:
            await cql.run_async(f"CREATE TABLE {ks}.{t} (pk int PRIMARY KEY, c int)")

        coordinator = await get_coordinator_host(manager)
        log = await manager.server_open_log(coordinator.server_id)
        mark = await log.mark()

        logger.info("Preparing the migration")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)

        # The maps have to have needed more than one command, otherwise the test isn't
        # covering what it says it does.
        parts = await log.grep(PREPARE_PART_LOG, from_mark=mark)
        assert len(parts) > 0, \
            f"the tablet maps fit into a single command ({len(parts)} partial command(s)),"\
            " so the test no longer covers the splitting; raise num_tables"
        logger.info(f"Tablet maps were written by {len(parts) + 1} commands")

        await assert_all_tables_have_tablet_map(manager, servers[0], ks, tables)


@pytest.mark.parametrize("num_tables,tokens_per_node", [
    (2, 16),
    pytest.param(100, 4, marks=[
        pytest.mark.no_parallel,
        pytest.mark.skip_mode(mode='debug', reason='pow2 convergence of 100 tables takes ~12 minutes in debug'),
    ]),
])
async def test_migration_multiple_tables(manager: ScyllaClusterManager, num_tables: int, tokens_per_node: int,
                                         scale_timeout: callable):
    """Verify vnodes-to-tablets migration on keyspace with multiple tables.

    The test verifies that all tables get correct tablet maps, that resharding
    and finalization work for all tables, and that pow2 convergence completes
    for every table. The 100-table variant checks that a single migration
    handles a keyspace with many tables; it uses fewer vnodes so that the
    pow2 convergence has fewer tablets to merge and finishes within a minute
    in release and dev. The convergence timeout, which bounds the time
    without progress, is scaled by build mode. The variant is skipped in
    debug, where each of the serialized merge rounds takes several seconds
    and the whole convergence takes over 10 minutes.
    """
    num_shards = 3

    logger.info(f"Starting a node with {num_shards} shards and {tokens_per_node} random tokens")
    cfg = {'num_tokens': tokens_per_node}
    servers = await manager.servers_add(1, cmdline=['--smp', str(num_shards)], config=cfg)
    server = servers[0]

    cql, _ = await manager.get_ready_cql(servers)

    vnode_boundaries = await get_all_vnode_tokens(cql)
    logger.info(f"Vnode boundaries ({len(vnode_boundaries)} tokens): {vnode_boundaries}")

    table_names = [f"t{i}" for i in range(num_tables)]
    logger.info(f"Creating keyspace with {num_tables} vnode tables")
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': false}}") as ks:
        for tname in table_names:
            await cql.run_async(f"CREATE TABLE {ks}.{tname} (pk int PRIMARY KEY, c int)")

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Verifying tablet map boundaries for all tables")
        for tname in table_names:
            await verify_tablet_map_boundaries(manager, server, ks, tname, vnode_boundaries)

        logger.info("Marking node for tablets migration")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)

        logger.info("Restarting the node to trigger resharding")
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Finalizing tablets migration")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Verifying that the keyspace schema has tablets enabled")
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
        assert len(res) == 1 and res[0].initial_tablets is not None, \
            "keyspace is still using vnodes after migration finalization"

        logger.info("Waiting for pow2 convergence on all tables")
        for tname in table_names:
            await wait_for_pow2_convergence(manager, server, ks, tname, timeout=scale_timeout(240))


async def test_tablet_status_in_migration_api(manager: ScyllaClusterManager, scale_timeout):
    """"Verify the ?include=tablet_status query parameter in the migration API.

    When set, the migration API response is extended with a 'tablets' field that
    contains per-table pow2 convergence status. Intended for use after migration
    finalization to track convergence progress via the same API.

    Steps:
    1. Before migration: no-op; no 'tablets' field in response.
    2. During migration: no-op; no 'tablets' field in response.
    3. After finalization: 'tablets' field is present and its fields have correct values.
    4. Without query param: no 'tablets' field in response.
    5. After pow2 convergence: convergence is reported as completed for all tables.
    """
    num_shards = 3
    tokens_per_node = 16

    logger.info(f"Starting a node with {num_shards} shards and {tokens_per_node} random tokens")
    cfg = {'num_tokens': tokens_per_node}
    servers = await manager.servers_add(1, cmdline=['--smp', str(num_shards)], config=cfg)
    server = servers[0]

    cql, _ = await manager.get_ready_cql(servers)

    logger.info("Creating keyspace with two empty vnode-based tables")
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': false}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t1 (pk int PRIMARY KEY, c int)")
        await cql.run_async(f"CREATE TABLE {ks}.t2 (pk int PRIMARY KEY, c int)")

        logger.info("Before migration - verify no tablet status in response")
        status = await manager.api.get_vnode_tablet_migration_status(server.ip_addr, ks, with_tablet_status=True)
        assert status['status'] == 'vnodes'
        assert 'tablets' not in status, "tablets field should not be present before migration"

        logger.info("Starting vnodes-to-tablets migration")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Marking node for tablets migration")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)

        logger.info("Restarting node to trigger resharding")
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("During migration - verify no tablet status in response")
        status = await manager.api.get_vnode_tablet_migration_status(server.ip_addr, ks, with_tablet_status=True)
        assert status['status'] == 'migrating_to_tablets'
        assert 'tablets' not in status, "tablets field should not be present during migration"

        # Disable tablet balancing to prevent pow2 convergence from running
        # before we can check the post-finalization status.
        await manager.api.disable_tablet_balancing(server.ip_addr)

        logger.info("Finalizing migration")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("After finalization - verify tablet status is present with in_progress convergence")
        status = await manager.api.get_vnode_tablet_migration_status(server.ip_addr, ks, with_tablet_status=True)
        assert status['status'] == 'tablets'
        assert 'tablets' in status, "tablets field should be present after finalization"

        pow2 = status['tablets']['pow2_convergence']
        assert pow2['status'] == 'in_progress'
        assert pow2['tables_total'] == 2
        assert pow2['tables_converging'] == 2
        assert len(pow2['tables']) == 2

        table_names = {t['table'] for t in pow2['tables']}
        assert table_names == {'t1', 't2'}, f"Expected tables t1 and t2, got {table_names}"

        for t in pow2['tables']:
            assert 'converging' in t
            assert 'current_tablet_count' in t
            assert 'target_pow2_tablet_count' in t
            assert t['converging'] is True

            # Verify current/target tablet counts match system.tablets
            table_name = t['table']
            expected_count = await get_tablet_count(manager, server, ks, table_name)
            expected_target = await get_target_pow2_tablet_count(manager, server, ks, table_name)
            assert t['current_tablet_count'] == expected_count, \
                f"Table {table_name}: API reports {t['current_tablet_count']} tablets, system.tablets has {expected_count}"
            assert t['target_pow2_tablet_count'] == expected_target, \
                f"Table {table_name}: API reports target {t['target_pow2_tablet_count']}, system.tablets has {expected_target}"

        logger.info("Without query param - verify no tablet status")
        status = await manager.api.get_vnode_tablet_migration_status(server.ip_addr, ks, with_tablet_status=False)
        assert 'tablets' not in status, "tablets field should not be present without query param"

        # Re-enable tablet balancing to allow pow2 convergence to proceed.
        await manager.api.enable_tablet_balancing(server.ip_addr)

        logger.info("After pow2 convergence - verify all tables have converged")
        await wait_for_pow2_convergence(manager, server, ks, 't1', timeout=scale_timeout(120))
        await wait_for_pow2_convergence(manager, server, ks, 't2', timeout=scale_timeout(120))

        status = await manager.api.get_vnode_tablet_migration_status(server.ip_addr, ks, with_tablet_status=True)
        pow2 = status['tablets']['pow2_convergence']
        assert pow2['status'] == 'complete'
        assert pow2['tables_converging'] == 0
        assert pow2['tables_total'] == 2

        for t in pow2['tables']:
            assert t['converging'] is False
            assert t['target_pow2_tablet_count'] == 0
            tablet_count = t['current_tablet_count']
            assert tablet_count > 0 and (tablet_count & (tablet_count - 1)) == 0, \
                f"Tablet count {tablet_count} for table {t['table']} is not a power of two"


async def test_pow2_convergence_virtual_task(manager: ScyllaClusterManager):
    """Verify that pow2 convergence is tracked via a virtual task.

    Coverage:
    - Task visibility: keyspace-level and table-level tasks appear during convergence.
    - Progress: keyspace task reports tables converged/total; table tasks report percent complete.
    - Parent-child: table tasks reference keyspace task as parent; keyspace task lists
      table tasks as children.
    - Not abortable: abort attempt is rejected.
    - Wait API: wait on keyspace-level task returns "done" when convergence finishes.
    - Lifetime: tasks disappear after convergence completes.

    Edge cases not covered (but could be added in the future):
    - Drop converging keyspace during task wait.
    - Drop converging table during task wait.
    - Drop all converging tables during task wait.
    """
    num_shards = 3
    tokens_per_node = 16

    logger.info(f"Starting a node with {num_shards} shards and {tokens_per_node} random tokens")
    cfg = {'num_tokens': tokens_per_node}
    servers = await manager.servers_add(1, cmdline=['--smp', str(num_shards)], config=cfg)
    server = servers[0]

    cql, _ = await manager.get_ready_cql(servers)

    logger.info("Creating keyspace with two empty vnode-based tables")
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': false}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t1 (pk int PRIMARY KEY, c int)")
        await cql.run_async(f"CREATE TABLE {ks}.t2 (pk int PRIMARY KEY, c int)")

        # Disable tablet balancing so convergence doesn't start after finalization.
        await manager.api.disable_tablet_balancing(server.ip_addr)

        logger.info("Starting vnodes-to-tablets migration")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Marking node for tablets migration")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)

        logger.info("Restarting node to trigger resharding")
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Finalizing migration")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        # At this point: migration is done, tables have target_pow2 != 0,
        # but load balancing is disabled so no merges will run.

        tm = TaskManagerClient(manager.api)

        logger.info("Verifying pow2 convergence tasks appear in task manager")
        tasks = await tm.list_tasks(server.ip_addr, "vnodes_to_tablets_migration")

        # Filter pow2_convergence tasks.
        convergence_tasks = [t for t in tasks if t.type == "pow2_convergence"]
        ks_tasks = [t for t in convergence_tasks if t.scope == "keyspace" and t.keyspace == ks]
        table_tasks = [t for t in convergence_tasks if t.scope == "table" and t.keyspace == ks]

        assert len(ks_tasks) == 1, f"Expected 1 keyspace-level convergence task, got {len(ks_tasks)}"
        assert len(table_tasks) == 2, f"Expected 2 table-level convergence tasks, got {len(table_tasks)}"

        ks_task = ks_tasks[0]
        assert ks_task.kind == "cluster"
        assert ks_task.state == "running"

        table_names = {t.table for t in table_tasks}
        assert table_names == {'t1', 't2'}, f"Expected tables t1 and t2, got {table_names}"
        for t in table_tasks:
            assert t.kind == "cluster"
            assert t.state == "running"

        logger.info("Verifying keyspace-level task status (progress and children)")
        ks_status = await tm.get_task_status(server.ip_addr, ks_task.task_id)
        assert ks_status.kind == "cluster"
        assert ks_status.state == "running"
        assert ks_status.is_abortable is False
        assert ks_status.progress_units == "tables"
        assert ks_status.progress_total == 2, f"Expected total=2, got {ks_status.progress_total}"
        assert ks_status.progress_completed == 0, f"Expected completed=0, got {ks_status.progress_completed}"

        # Children should be the two table-level task IDs.
        children_task_ids = {c['task_id'] for c in ks_status.children_ids}
        expected_children = {t.task_id for t in table_tasks}
        assert children_task_ids == expected_children, \
            f"Keyspace task children mismatch: got {children_task_ids}, expected {expected_children}"

        logger.info("Verifying table-level task status (progress, entity, parent)")
        for t_task in table_tasks:
            t_status = await tm.get_task_status(server.ip_addr, t_task.task_id)
            assert t_status.kind == "cluster"
            assert t_status.state == "running"
            assert t_status.is_abortable is False
            assert t_status.progress_units == "percent"
            assert t_status.progress_total == 100
            # Validate progress against the authoritative values in system.tablets.
            current_tablet_count = await get_tablet_count(manager, server, ks, t_task.table)
            target_pow2_tablet_count = await get_target_pow2_tablet_count(manager, server, ks, t_task.table)
            assert current_tablet_count > 0, f"Table {t_task.table}: expected current_tablet_count > 0, got {current_tablet_count}"
            expected_progress = int((target_pow2_tablet_count * 100.0 / current_tablet_count) + 0.5)
            assert t_status.progress_completed == expected_progress, \
                f"Table {t_task.table}: expected progress {expected_progress} (target={target_pow2_tablet_count}, current={current_tablet_count}), got {t_status.progress_completed}"
            expected_entity = f"{current_tablet_count} tablets (target: {target_pow2_tablet_count})"
            assert t_status.entity == expected_entity, \
                f"Table {t_task.table}: expected entity '{expected_entity}', got '{t_status.entity}'"
            # Parent should be the keyspace-level task.
            assert t_status.parent_id == ks_task.task_id, \
                f"Table {t_task.table}: expected parent_id={ks_task.task_id}, got {t_status.parent_id}"

        logger.info("Verifying convergence tasks are not abortable")
        with pytest.raises(HTTPError):
            await tm.abort_task(server.ip_addr, ks_task.task_id)

        with pytest.raises(HTTPError):
            await tm.abort_task(server.ip_addr, table_tasks[0].task_id)

        logger.info("Starting wait on keyspace-level convergence task")
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        wait_task = asyncio.create_task(tm.wait_for_task(server.ip_addr, ks_task.task_id))

        await log.wait_for('pow2_convergence_virtual_task: waiting for pow2 convergence to finish', from_mark=mark)

        logger.info("Enabling tablet load balancing to let convergence proceed")
        await manager.api.enable_tablet_balancing(server.ip_addr)

        logger.info("Waiting for convergence to complete via task manager")
        wait_status = await asyncio.wait_for(wait_task, timeout=120)
        assert wait_status.state == "done", f"Expected 'done' state, got '{wait_status.state}'"
        assert wait_status.progress_completed == wait_status.progress_total, \
            f"Expected progress_completed == progress_total, got {wait_status.progress_completed}/{wait_status.progress_total}"

        logger.info("Verifying convergence tasks have disappeared")
        tasks = await tm.list_tasks(server.ip_addr, "vnodes_to_tablets_migration")
        convergence_tasks = [t for t in tasks if t.type == "pow2_convergence"]
        assert len(convergence_tasks) == 0, \
            f"Expected no convergence tasks after completion, got {len(convergence_tasks)}"


async def test_migration_with_zero_token_node(manager: ScyllaClusterManager):
    """Verify vnodes-to-tablets migration succeeds in the presence of zero-token nodes (arbiter DCs).

    Reproduces SCYLLADB-3268: finalization used to fail with "No load stats available" for
    zero-token nodes because collect_tablet_load_stats only queried token-owning nodes, but
    the finalization check iterated all normal nodes.

    Also reproduces SCYLLADB-3849 for the zero-token node: the status API used to derive
    current_mode from system.tablet_sizes, which is keyed by tablet replica, so a node
    holding no replicas of the keyspace was reported as using vnodes however far it had
    actually got. Each node now records the mode it runs in, so the status is checked at
    every step of the migration here, one node at a time.

    Steps:
    1. Start a 2-node cluster: one token-owning node in dc1 and one zero-token node in dc2 (arbiter DC).
    2. Create a vnode keyspace with RF={'dc1': 1, 'dc2': 0}.
    3. Start the migration — both nodes report vnodes.
    4. Mark both nodes for upgrade — both still report vnodes, having not restarted yet.
    5. Restart the nodes one at a time, verifying that only the restarted one reports tablets.
    6. Finalize the migration — this should succeed (previously it would fail).
    7. Verify the keyspace now uses tablets and the data is intact.
    """
    num_keys = 100
    tokens_per_node = 16

    logger.info("Starting a token-owning node in dc1")
    cfg = {'num_tokens': tokens_per_node}
    server_dc1 = await manager.server_add(cmdline=['--smp', '2'], config=cfg, property_file={"dc": "dc1", "rack": "rack1"})

    logger.info("Starting a zero-token node in dc2 (arbiter DC)")
    zero_token_cfg = cfg | {'join_ring': False}
    server_dc2 = await manager.server_add(cmdline=['--smp', '2'], config=zero_token_cfg, property_file={"dc": "dc2", "rack": "rack1"})

    # Only wait for the token-owning node to be CQL-ready: the zero-token node has no
    # tokens in the ring metadata, so the driver does not treat it as a replica for any
    # query. It does serve CQL though, and the driver may still route a query to it, so
    # reads that must observe a specific group0 state are pinned to a host explicitly.
    token_owning_servers = [server_dc1]
    cql, _ = await manager.get_ready_cql(token_owning_servers)

    host_id_dc1 = await manager.get_host_id(server_dc1.server_id)
    host_id_dc2 = await manager.get_host_id(server_dc2.server_id)

    logger.info("Creating keyspace with RF={'dc1': 1, 'dc2': 0}")
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 0} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")

        logger.info(f"Populating table with {num_keys} rows")
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))

        logger.info("Starting vnodes-to-tablets migration")
        await manager.api.create_vnode_tablet_migration(server_dc1.ip_addr, ks)

        logger.info("Verifying migration status after creating tablet map")
        await verify_migration_status(manager, server_dc1, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id_dc1: ('vnodes', 'vnodes'),
                                    host_id_dc2: ('vnodes', 'vnodes')})

        logger.info("Marking both nodes for tablets migration")
        await manager.api.upgrade_node_to_tablets(server_dc1.ip_addr)
        await manager.api.upgrade_node_to_tablets(server_dc2.ip_addr)

        # Marking a node only states an intent. Neither node has restarted, so neither
        # switched its storage mode - the zero-token node included.
        logger.info("Verifying that marking the nodes did not change the mode they run in")
        await verify_migration_status(manager, server_dc1, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id_dc1: ('vnodes', 'tablets'),
                                    host_id_dc2: ('vnodes', 'tablets')})

        logger.info("Restarting token-owning node to trigger resharding")
        await manager.server_restart(server_dc1.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(token_owning_servers)

        # No retries: a node publishes its mode before it finishes starting up, and the
        # status API takes a read barrier, so the switch is visible right away.
        logger.info("Verifying that only the restarted node reports tablets")
        await verify_migration_status(manager, server_dc1, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id_dc1: ('tablets', 'tablets'),
                                    host_id_dc2: ('vnodes', 'tablets')})

        logger.info("Restarting zero-token node to trigger its migration")
        await manager.server_restart(server_dc2.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(token_owning_servers)

        logger.info("Verifying that the zero-token node reports tablets after its restart")
        await verify_migration_status(manager, server_dc1, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id_dc1: ('tablets', 'tablets'),
                                    host_id_dc2: ('tablets', 'tablets')})

        logger.info("Finalizing tablets migration (should succeed with zero-token node present)")
        await manager.api.finalize_vnode_tablet_migration(server_dc1.ip_addr, ks)

        # finalize_vnode_tablet_migration returns once the group0 command is applied on the
        # topology coordinator; other nodes apply it asynchronously. Barrier before reading
        # the schema so we observe the latest group0 state.
        await read_barrier(manager.api, server_dc1.ip_addr)
        host_dc1 = cql.cluster.metadata.get_host(server_dc1.ip_addr)

        logger.info("Verifying that the keyspace schema has tablets enabled")
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'", host=host_dc1)
        assert len(res) == 1 and res[0].initial_tablets is not None, \
            "Keyspace is still using vnodes after migration finalization"

        logger.info("Verifying both storage mode columns are cleared after finalization")
        rows = await cql.run_async("SELECT host_id, intended_storage_mode, current_storage_mode FROM system.topology WHERE key = 'topology'", host=host_dc1)
        assert len(rows) == 2, f"Expected 2 rows, got {len(rows)}"
        for row in rows:
            assert row.intended_storage_mode is None and row.current_storage_mode is None, \
                f"Expected both storage modes cleared for node {row.host_id}, got " \
                f"intended='{row.intended_storage_mode}' current='{row.current_storage_mode}'"

        logger.info("Verifying data integrity after finalization")
        await verify_data_integrity(cql, ks, "test", num_keys)


@pytest.mark.parametrize("down_node", ["token_owner", "zero_token"])
async def test_finalize_refused_while_node_down(manager: ScyllaClusterManager, down_node: str):
    """Verify that finalization refuses while a normal node is down, and names that node.

    Regression test for https://scylladb.atlassian.net/browse/SCYLLADB-2351.

    Finalization is irreversible and decides from each node's load stats, so it collects
    them afresh and requires every normal node to answer. The coordinator keeps a down
    node's last answer, and finalization must not fall back to it: with
    force_vnodes_for_migrating_tables the node may come back in a different mode. A
    zero-token node used to slip through, because only a down token owner made the
    collection incomplete.

    Steps:
    1. Start two token-owning nodes in dc1 and a zero-token node in dc2 (arbiter DC).
    2. Migrate a keyspace to tablets on every node, up to finalization.
    3. Stop one node - a token owner or the zero-token one.
       - Verify that finalization fails, naming the stopped node.
    4. Start the node again.
       - Verify that finalization succeeds and the keyspace uses tablets.
    """
    num_keys = 100
    cfg = {'num_tokens': 16}

    logger.info("Starting two token-owning nodes in dc1 and a zero-token node in dc2")
    token_owning_servers = [
        await manager.server_add(cmdline=['--smp', '2'], config=cfg, property_file={"dc": "dc1", "rack": rack})
        for rack in ("rack1", "rack2")
    ]
    zero_token_server = await manager.server_add(cmdline=['--smp', '2'], config=cfg | {'join_ring': False},
                                                 property_file={"dc": "dc2", "rack": "rack1"})
    servers = token_owning_servers + [zero_token_server]
    api_server = token_owning_servers[0]
    stopped_server = token_owning_servers[1] if down_node == "token_owner" else zero_token_server
    stopped_host_id = await manager.get_host_id(stopped_server.server_id)

    cql, _ = await manager.get_ready_cql(token_owning_servers)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 0} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))

        logger.info("Migrating the keyspace to tablets on every node")
        await manager.api.create_vnode_tablet_migration(api_server.ip_addr, ks)
        for server in servers:
            await manager.api.upgrade_node_to_tablets(server.ip_addr)
            await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(token_owning_servers)

        # Quiesce collects every node's load stats, so the coordinator now holds an answer
        # from each node that passes finalization's checks. Without the liveness check,
        # finalization would go ahead on the stopped node's copy.
        await manager.api.quiesce_topology(api_server.ip_addr)

        logger.info(f"Stopping the {down_node} node {stopped_host_id}")
        await manager.server_stop_gracefully(stopped_server.server_id)
        await manager.others_not_see_server(stopped_server.ip_addr)

        logger.info("Verifying that finalization refuses while the node is down")
        with pytest.raises(HTTPError, match=fr"Migration finalization failed for keyspace '{ks}': "
                                            fr"Cannot verify every node's storage mode: node {stopped_host_id} is down"):
            await manager.api.finalize_vnode_tablet_migration(api_server.ip_addr, ks)

        logger.info("Starting the node again")
        await manager.server_start(stopped_server.server_id)
        await manager.servers_see_each_other(servers)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(token_owning_servers)

        logger.info("Verifying that finalization succeeds once every node is up")
        await manager.api.finalize_vnode_tablet_migration(api_server.ip_addr, ks)
        await read_barrier(manager.api, api_server.ip_addr)
        api_host = cql.cluster.metadata.get_host(api_server.ip_addr)
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'", host=api_host)
        assert len(res) == 1 and res[0].initial_tablets is not None, \
            "Keyspace is still using vnodes after migration finalization"

        await verify_data_integrity(cql, ks, "test", num_keys)


async def test_no_tablet_routing_before_finalization(manager: ScyllaClusterManager):
    """Tablet routing info must not reach CQL clients before the migration is finalized.

    Regression test for SCYLLADB-2396: an upgraded node stores the migrating table in tablets
    while the keyspace still replicates by vnodes, which used to be enough to hand the client a
    tablet map the migration may still discard.

    Deterministic: with RF=1 every tablet has one replica, and requests go to the other node,
    where check_locality() returns routing info whatever shard they land on. Tablet balancing
    is off, so the key's tablet neither moves nor resizes.

    The LWT site is not covered here; test_migration_with_lwt covers LWT during the
    migration. Nor is TABLETS_ROUTING_V2: the
    servers run without experimental features, strongly-consistent-tables among them, so that
    they do not offer it and the driver negotiates V1.
    """
    num_nodes = 2
    num_shards = 2
    tokens_per_node = 16
    num_keys = 64

    logger.info(f"Starting {num_nodes} nodes with {num_shards} shards each")
    cfg = {'tablet_load_stats_refresh_interval_in_seconds': 1, 'num_tokens': tokens_per_node,
           'experimental_features': []}
    servers = [await manager.server_add(cmdline=['--smp', str(num_shards)],
                                        property_file={"dc": "dc1", "rack": f"rack{i}"},
                                        config=cfg)
               for i in range(1, num_nodes + 1)]
    cql, _ = await manager.get_ready_cql(servers)

    logger.info("Disabling tablet balancing to keep the tablet map fixed for the whole test")
    await manager.api.disable_tablet_balancing(servers[0].ip_addr)

    host_ids = {s.server_id: await manager.get_host_id(s.server_id) for s in servers}
    # Requests go to `coordinator`, for a key whose only replica is `owner`.
    coordinator, owner = servers[0], servers[1]

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}"

    logger.info("Creating keyspace and table with vnodes (RF=1)")
    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        await asyncio.gather(*(cql.run_async(insert_stmt, [k, k]) for k in range(num_keys)))

        logger.info("Starting vnodes-to-tablets migration (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(coordinator.ip_addr, ks)

        tablets = sorted(await get_all_tablet_replicas(manager, coordinator, ks, 'test'),
                         key=lambda t: t.last_token)
        assert tablets, f"{ks}.test has no tablet map"

        # Tablet ranges are contiguous and sorted by last_token.
        def owning_replicas(token: int) -> list:
            tablet = next((t for t in tablets if token <= t.last_token), None)
            assert tablet is not None, f"No tablet of {ks}.test covers token {token}"
            return tablet.replicas

        rows = await cql.run_async(f"SELECT pk, token(pk) AS t FROM {ks}.test")
        owner_host_id = host_ids[owner.server_id]
        keys_on_owner = [r.pk for r in rows if [h for h, _ in owning_replicas(r.t)] == [owner_host_id]]
        assert keys_on_owner, f"No key of {ks}.test is replicated only on {owner.server_id}"
        key = min(keys_on_owner)
        logger.info(f"Key {key} is replicated only on {owner.server_id}; "
                    f"it will be queried through {coordinator.server_id}")

        logger.info("Rolling upgrade: both nodes store the table in tablets, keyspace still vnodes")
        for s in servers:
            await manager.api.upgrade_node_to_tablets(s.ip_addr)
            await manager.server_restart(s.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)

        await verify_migration_status(manager, coordinator, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={h: ('tablets', 'tablets') for h in host_ids.values()})

        logger.info("Querying the key while the migration is not finalized")
        published = await tablet_routing_published(cql, coordinator, ks, 'test', key)
        assert not any(published.values()), \
            f"Server published tablet routing info while the keyspace migration was not finalized: {published}"

        logger.info("Finalizing tablets migration")
        await manager.api.finalize_vnode_tablet_migration(coordinator.ip_addr, ks)
        await read_barrier(manager.api, coordinator.ip_addr)
        await verify_migration_status(manager, coordinator, ks,
            expected_status='tablets', expected_node_statuses={})

        # Control: without it, the assertion above would also hold if nothing reached the
        # publication path.
        logger.info("Repeating the same requests after finalization")
        published = await tablet_routing_published(cql, coordinator, ks, 'test', key)
        assert all(published.values()), \
            f"Server withheld tablet routing info after the keyspace migration was finalized: {published}"

        logger.info("Verifying data integrity")
        await verify_data_integrity(cql, ks, "test", num_keys)


async def test_migration_status_api_with_rf_zero_dc(manager: ScyllaClusterManager):
    """Verify the migration status API for a token-owning node in a DC where the keyspace has RF=0.

    Reproduces SCYLLADB-3849: the API used to derive current_mode from
    system.tablet_sizes, whose replicas map is built from each tablet's replica set.
    A node that holds no replica of the migrating keyspace could never appear there,
    so it was reported as using vnodes for the whole migration. Unlike a zero-token
    node, the node here owns tokens - it just replicates nothing for this keyspace,
    because the keyspace gives its DC RF=0.

    Such a node still has to be upgraded: its tables have nothing to reshard, but
    their storage_group_manager and sstable_set are flavor-dependent and built once
    at startup, so they would stay vnode-flavored if the user later raised the RF.

    The RF=0 node is restarted first, so that the run fails at the first status check
    after that restart if the mode is derived from tablet replicas again.

    Steps:
    1. Start two token-owning nodes, one in dc1 and one in dc2.
    2. Create a vnode keyspace with RF={'dc1': 1, 'dc2': 0}, so the dc2 node has no replicas.
    3. Start the migration and mark both nodes — both still report vnodes.
    4. Restart the dc2 node — only it reports tablets.
    5. Restart the dc1 node — both report tablets.
    6. Finalize and verify the keyspace uses tablets and the data is intact.
    """
    num_keys = 100
    tokens_per_node = 16

    logger.info("Starting one token-owning node in each of dc1 and dc2")
    cfg = {'num_tokens': tokens_per_node}
    server_dc1 = await manager.server_add(cmdline=['--smp', '2'], config=cfg, property_file={"dc": "dc1", "rack": "rack1"})
    server_dc2 = await manager.server_add(cmdline=['--smp', '2'], config=cfg, property_file={"dc": "dc2", "rack": "rack1"})
    servers = [server_dc1, server_dc2]

    cql, _ = await manager.get_ready_cql(servers)

    host_id_dc1 = await manager.get_host_id(server_dc1.server_id)
    host_id_dc2 = await manager.get_host_id(server_dc2.server_id)

    logger.info("Creating keyspace with RF={'dc1': 1, 'dc2': 0}")
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 0} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")

        logger.info(f"Populating table with {num_keys} rows")
        # CL=ONE rather than the driver's default: the round-robin policy may pick the
        # dc2 node as coordinator, and a LOCAL_* level cannot be met in a DC with RF=0.
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        stmt.consistency_level = ConsistencyLevel.ONE
        await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))

        logger.info("Starting vnodes-to-tablets migration")
        await manager.api.create_vnode_tablet_migration(server_dc1.ip_addr, ks)

        logger.info("Verifying that the tablet map has no replicas in dc2")
        tablet_replicas = await get_all_tablet_replicas(manager, server_dc1, ks, 'test')
        replica_hosts = {r[0] for tr in tablet_replicas for r in tr.replicas}
        assert replica_hosts == {host_id_dc1}, \
            f"Expected all tablet replicas on the dc1 node, got {replica_hosts}"

        logger.info("Verifying migration status after creating tablet map")
        await verify_migration_status(manager, server_dc1, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id_dc1: ('vnodes', 'vnodes'),
                                    host_id_dc2: ('vnodes', 'vnodes')})

        logger.info("Marking both nodes for tablets migration")
        await manager.api.upgrade_node_to_tablets(server_dc1.ip_addr)
        await manager.api.upgrade_node_to_tablets(server_dc2.ip_addr)

        logger.info("Verifying that marking the nodes did not change the mode they run in")
        await verify_migration_status(manager, server_dc1, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id_dc1: ('vnodes', 'tablets'),
                                    host_id_dc2: ('vnodes', 'tablets')})

        logger.info("Restarting the dc2 node, which holds no replicas of the keyspace")
        await manager.server_restart(server_dc2.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Verifying that the node with no replicas reports tablets after its restart")
        await verify_migration_status(manager, server_dc1, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id_dc1: ('vnodes', 'tablets'),
                                    host_id_dc2: ('tablets', 'tablets')})

        logger.info("Restarting the dc1 node to trigger resharding")
        await manager.server_restart(server_dc1.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Verifying that both nodes report tablets")
        await verify_migration_status(manager, server_dc1, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={host_id_dc1: ('tablets', 'tablets'),
                                    host_id_dc2: ('tablets', 'tablets')})

        logger.info("Finalizing tablets migration")
        await manager.api.finalize_vnode_tablet_migration(server_dc1.ip_addr, ks)

        await read_barrier(manager.api, server_dc2.ip_addr)
        host_dc2 = cql.cluster.metadata.get_host(server_dc2.ip_addr)

        logger.info("Verifying that the keyspace schema has tablets enabled")
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'", host=host_dc2)
        assert len(res) == 1 and res[0].initial_tablets is not None, \
            "Keyspace is still using vnodes after migration finalization"

        logger.info("Verifying data integrity after finalization")
        await verify_data_integrity(cql, ks, "test", num_keys, cl=ConsistencyLevel.ONE)


async def test_migration_status_reset_between_migrations(manager: ScyllaClusterManager, scale_timeout):
    """Verify that a node's recorded storage mode does not leak into the next migration.

    The mode a node runs in is recorded per node, not per keyspace, and it is cleared
    when a migration is finalized. Without that clearing, a node that migrated one
    keyspace would look as if it had already switched for the next keyspace as well -
    before it restarted, and therefore before its tables for that keyspace got their
    tablet flavor.

    Steps:
    1. Start a single node and create two vnode keyspaces.
    2. Migrate and finalize the first keyspace, so the node ends up running in tablets mode.
    3. Start a migration for the second keyspace and verify the node reports vnodes.
    4. Mark and restart it, verify it reports tablets, then finalize.
    """
    num_keys = 100

    logger.info("Starting a single node")
    cfg = {'num_tokens': 16}
    servers = await manager.servers_add(1, cmdline=['--smp', '2'], config=cfg)
    server = servers[0]
    host_id = await manager.get_host_id(server.server_id)

    cql, _ = await manager.get_ready_cql(servers)

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}"
    async with new_test_keyspace(manager, ks_opts) as ks1:
        async with new_test_keyspace(manager, ks_opts) as ks2:
            for ks in (ks1, ks2):
                await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
                stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
                await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))

            logger.info(f"Migrating {ks1}")
            await manager.api.create_vnode_tablet_migration(server.ip_addr, ks1)
            await manager.api.upgrade_node_to_tablets(server.ip_addr)
            await manager.server_restart(server.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)

            await verify_migration_status(manager, server, ks1,
                expected_status='migrating_to_tablets',
                expected_node_statuses={host_id: ('tablets', 'tablets')})

            logger.info(f"Finalizing the migration of {ks1}")
            await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks1)
            await read_barrier(manager.api, server.ip_addr)

            # Let the post-finalization tablet merge settle, so the restarts below do
            # not land mid-merge.
            logger.info(f"Waiting for pow2 convergence of {ks1}")
            await wait_for_pow2_convergence(manager, server, ks1, 'test', timeout=scale_timeout(120))

            logger.info("Verifying both storage mode columns are cleared after finalization")
            rows = await cql.run_async("SELECT intended_storage_mode, current_storage_mode FROM system.topology WHERE key = 'topology'")
            assert len(rows) == 1, f"Expected 1 row, got {len(rows)}"
            assert rows[0].intended_storage_mode is None and rows[0].current_storage_mode is None, \
                f"Expected both storage modes cleared, got intended='{rows[0].intended_storage_mode}' " \
                f"current='{rows[0].current_storage_mode}'"

            # A node only publishes the mode while an intent is recorded for it, so a
            # restart outside a migration must not put the column back.
            logger.info("Restarting the node outside a migration and rechecking the columns")
            await manager.server_restart(server.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)
            await read_barrier(manager.api, server.ip_addr)
            rows = await cql.run_async("SELECT intended_storage_mode, current_storage_mode FROM system.topology WHERE key = 'topology'")
            assert rows[0].intended_storage_mode is None and rows[0].current_storage_mode is None, \
                f"Restart outside a migration resurrected a storage mode: intended='{rows[0].intended_storage_mode}' " \
                f"current='{rows[0].current_storage_mode}'"

            # The node runs tablet-flavored tables for ks1 now, but its tables for ks2 were
            # built before ks2 had a tablet map, so it has to restart again. The status must
            # say so instead of reporting the mode left over from the previous migration.
            logger.info(f"Starting a migration for {ks2} and verifying the node reports vnodes")
            await manager.api.create_vnode_tablet_migration(server.ip_addr, ks2)
            await verify_migration_status(manager, server, ks2,
                expected_status='migrating_to_tablets',
                expected_node_statuses={host_id: ('vnodes', 'vnodes')})

            logger.info(f"Marking and restarting the node for {ks2}")
            await manager.api.upgrade_node_to_tablets(server.ip_addr)
            await manager.server_restart(server.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)

            await verify_migration_status(manager, server, ks2,
                expected_status='migrating_to_tablets',
                expected_node_statuses={host_id: ('tablets', 'tablets')})

            logger.info(f"Finalizing the migration of {ks2}")
            await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks2)
            await read_barrier(manager.api, server.ip_addr)

            logger.info("Verifying both keyspaces use tablets")
            for ks in (ks1, ks2):
                res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
                assert len(res) == 1 and res[0].initial_tablets is not None, \
                    f"Keyspace {ks} is still using vnodes after migration finalization"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_in_mixed_cluster(manager: ScyllaClusterManager):
    """Verify a migration started on a cluster that has not finished upgrading runs to the end.

    TOPOLOGY_CURRENT_STORAGE_MODE is only enabled once every node advertises it, so a
    cluster part-way through a version upgrade has it off, and a migration can still be
    started there. Prepare then records no mode and no node publishes one, so every node
    reads as null and both readers have to cope: the status API answers from
    system.tablet_sizes, the way the release that could start such a migration did, and
    finalization decides from load stats.

    The framework runs one binary, so the old node is modelled by suppressing the feature
    on it alone - which is what keeps the feature off cluster-wide, exactly as an older
    node would. Lifting the suppression later stands in for that node being upgraded.

    Steps:
    1. Start two nodes, one with the feature suppressed, and prepare a migration from the
       other - it is allowed, and no node records a mode.
    2. Mark and restart both; they switch while still publishing nothing, and the status
       reports tablets for both, which only the tablet sizes can answer.
    3. Restart the suppressed node without the suppression, so the feature turns on
       mid-migration. The nodes stay null, since neither restarts again.
    4. Finalize, which must not be blocked by the absent modes.
    """
    num_keys = 100
    FEATURE = 'TOPOLOGY_CURRENT_STORAGE_MODE'

    # The fallback reads system.tablet_sizes, which the coordinator refreshes on its own
    # schedule, so this test does depend on that interval where the others no longer do.
    cfg = {'tablet_load_stats_refresh_interval_in_seconds': 1, 'num_tokens': 16}
    suppressed = cfg | {'error_injections_at_startup': [
        {'name': 'suppress_features', 'value': 'TOPOLOGY_CURRENT_STORAGE_MODE'}]}

    logger.info("Starting one node that does not support the feature and one that does")
    # One node per rack, so that the keyspace (RF=2) will be RF-rack-valid with
    # tablets, which the migration requires when rf_rack_valid_keyspaces is set.
    old_node = await manager.server_add(cmdline=['--smp', '2'], config=suppressed,
                                        property_file={"dc": "dc1", "rack": "rack1"})
    new_node = await manager.server_add(cmdline=['--smp', '2'], config=cfg,
                                        property_file={"dc": "dc1", "rack": "rack2"})
    servers = [old_node, new_node]
    host_ids = {s.server_id: await manager.get_host_id(s.server_id) for s in servers}
    cql, _ = await manager.get_ready_cql(servers)

    async def recorded_modes() -> dict:
        """The published modes, read behind a barrier from the node we barriered.

        system.topology is applied asynchronously on each node, so a driver-chosen
        coordinator that lags would report null for a mode another node has already
        published, and the assertions below would pass on a broken publication guard.
        """
        await read_barrier(manager.api, new_node.ip_addr)
        host = cql.cluster.metadata.get_host(new_node.ip_addr)
        rows = await cql.run_async(
            "SELECT host_id, current_storage_mode FROM system.topology WHERE key = 'topology'", host=host)
        return {r.host_id: r.current_storage_mode for r in rows}

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'enabled': false}"
    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        stmt.consistency_level = ConsistencyLevel.QUORUM
        await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))

        # The point of the setup: one node withholding support keeps the feature off for
        # the whole cluster, so the node that does support it still cannot use the column.
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        for host in hosts:
            assert FEATURE not in await get_enabled_features(cql, host), \
                f"{FEATURE} is enabled on {host}, so this is not a mixed cluster"

        # The upgraded node issues the request; the feature is off because of the other one.
        logger.info("Preparing a migration from the node that does support the feature")
        await manager.api.create_vnode_tablet_migration(new_node.ip_addr, ks)

        logger.info("Verifying that no node recorded a mode")
        modes = await recorded_modes()
        assert len(modes) == 2 and all(m is None for m in modes.values()), \
            f"Expected no recorded modes, got {modes}"

        await verify_migration_status(manager, new_node, ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses={h: ('vnodes', 'vnodes') for h in host_ids.values()})

        logger.info("Marking and restarting both nodes, neither of which publishes a mode")
        for s in servers:
            await manager.api.upgrade_node_to_tablets(s.ip_addr)
            await manager.server_restart(s.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)

        modes = await recorded_modes()
        assert all(m is None for m in modes.values()), \
            f"Expected no mode to be published, got {modes}"

        # Only the tablet sizes can answer this: the column is empty and both nodes switched.
        # Poll, because they come from load stats, which are refreshed periodically.
        logger.info("Verifying the status reports tablets for both nodes from the tablet sizes")
        expected = {h: ('tablets', 'tablets') for h in host_ids.values()}
        deadline = time.time() + 60
        while True:
            status = await manager.api.get_vnode_tablet_migration_status(new_node.ip_addr, ks)
            modes = {n['host_id']: (n['current_mode'], n['intended_mode']) for n in status['nodes']}
            if modes == expected:
                break
            assert time.time() < deadline, f"Status never reported tablets from tablet sizes, last: {modes}"
            await asyncio.sleep(0.5)

        # The upgrade finishes mid-migration. Neither node restarts again, so neither
        # publishes, and the status must keep answering from the tablet sizes.
        logger.info("Upgrading the remaining node, so the feature turns on mid-migration")
        await manager.server_stop_gracefully(old_node.server_id)
        await manager.server_remove_config_option(old_node.server_id, 'error_injections_at_startup')
        await manager.server_start(old_node.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        for host in hosts:
            await wait_for_feature(FEATURE, cql, host, time.time() + 60)

        # Still null, so the status below is answered from the tablet sizes rather than
        # the column: the restart above could not publish, the feature being enabled only
        # after the node had already written its metadata.
        modes = await recorded_modes()
        assert all(m is None for m in modes.values()), \
            f"A node published a mode once the feature turned on, got {modes}"

        await verify_migration_status(manager, new_node, ks,
            expected_status='migrating_to_tablets', expected_node_statuses=expected)

        logger.info("Finalizing, which must not be blocked by the absent modes")
        await manager.api.finalize_vnode_tablet_migration(new_node.ip_addr, ks)
        # The query below may go to either node, so wait for both of them to
        # apply the finalization.
        await asyncio.gather(*(read_barrier(manager.api, s.ip_addr) for s in servers))

        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
        assert len(res) == 1 and res[0].initial_tablets is not None, \
            "Keyspace is still using vnodes after migration finalization"
        await verify_data_integrity(cql, ks, "test", num_keys)


@asynccontextmanager
async def new_migrating_test_keyspace(manager: ScyllaClusterManager, opts: str):
    """Like new_test_keyspace(), but doesn't drop the keyspace afterwards.

    For use in tests that leave the keyspace in the middle of a vnodes-to-tablets
    migration. new_test_keyspace() would fail in such tests because
    DROP KEYSPACE is rejected until the migration is finalized or rolled back.
    """
    yield await create_new_test_keyspace(manager.get_cql(), opts)


@pytest.mark.parametrize("rbno_enabled", [
    pytest.param(True, id="repair"),
    pytest.param(False, id="range_streamer"),
])
async def test_replace_during_migration(manager: ScyllaClusterManager, rbno_enabled: bool):
    """Replace a dead node when a vnodes-to-tablets migration is in progress.

    The test verifies that replace on a semi-migrated cluster succeeds, the
    tablet map is updated to reference the new node as replica, and the
    migration can resume after replace. A 3-node cluster is used so that Raft
    quorum is preserved with a dead node (required to run the node replacement).
    """
    num_nodes = 3
    num_shards = 2
    tokens_per_node = 16
    num_keys = 1000

    logger.info(f"Starting a cluster with {num_nodes} nodes, {num_shards} shards, "
                f"{tokens_per_node} tokens per node, rbno_enabled={rbno_enabled}")
    cfg = {
        'num_tokens': tokens_per_node,
        'enable_repair_based_node_ops': rbno_enabled,
    }
    cmdline = ['--smp', str(num_shards)]
    property_file = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, num_nodes + 1)]
    servers = await manager.servers_add(num_nodes, cmdline=cmdline, config=cfg, property_file=property_file)

    cql, _ = await manager.get_ready_cql(servers)

    async def upgrade_and_restart_node(server: ServerInfo):
        logger.info(f"Marking node {server.server_id} for tablets migration")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)
        logger.info(f"Restarting node {server.server_id} for resharding")
        await manager.server_restart(server.server_id)

    server_to_host_map = {s.server_id: await manager.get_host_id(s.server_id) for s in servers}
    host_ids = set(server_to_host_map.values())

    logger.info(f"Creating keyspace and table with RF={num_nodes} using vnodes")
    async with new_test_keyspace(manager,
            f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {num_nodes}}} "
            f"AND tablets = {{'enabled': false}}") as ks:
        table_name = "test"
        await cql.run_async(f"CREATE TABLE {ks}.{table_name} (pk int PRIMARY KEY, c int)")

        logger.info(f"Populating table with {num_keys} rows at CL=ALL")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.{table_name} (pk, c) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, [k, k]) for k in range(num_keys)))
        # LWT must keep working across a replace during the migration (SCYLLADB-1168).
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
        await cql.run_async(f"INSERT INTO {ks}.t (pk, v) VALUES (1, 0) IF NOT EXISTS")
        counter = LwtCounter(ks, pk=1)

        logger.info("Starting vnodes-to-tablets migration (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)

        logger.info("Partially migrating cluster: upgrading 2 nodes to tablets")
        upgraded_servers = servers[:2]
        nonupgraded_servers = servers[2:]
        for s in upgraded_servers:
            await upgrade_and_restart_node(s)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        await counter.step(cql)

        # Pick one of the upgraded servers to replace mid-migration.
        replaced_server = upgraded_servers[0]
        replaced_host_id = server_to_host_map[replaced_server.server_id]
        replaced_tokens = await manager.api.get_tokens(replaced_server.ip_addr)

        logger.info(f"Stopping node {replaced_server.server_id} to replace mid-migration")
        await manager.server_stop(replaced_server.server_id, convict=True)

        logger.info(f"Adding replacement node (same shard count {num_shards})")
        replace_cfg = ReplaceConfig(replaced_id=replaced_server.server_id, reuse_ip_addr=False, use_host_id=True)
        new_server = await manager.server_add(replace_cfg,
                                              cmdline=cmdline,
                                              property_file=replaced_server.property_file(),
                                              config=cfg)
        new_host_id = await manager.get_host_id(new_server.server_id)
        logger.info(f"Replacement node started: server_id={new_server.server_id}, host_id={new_host_id}")

        await reconnect_driver(manager)
        surviving_servers = [s for s in servers if s.server_id != replaced_server.server_id] + [new_server]
        cql, _ = await manager.get_ready_cql(surviving_servers)

        await counter.step(cql)

        logger.info("Verifying node statuses after replacement")
        # The replace ends when the new node applied its end, and the other
        # nodes apply it later. The query below may go to any of them.
        await asyncio.gather(*(read_barrier(manager.api, s.ip_addr) for s in surviving_servers))
        rs = await cql.run_async("SELECT host_id, node_state, current_storage_mode FROM system.topology WHERE key = 'topology'")
        for row in rs:
            if row.host_id == UUID(replaced_host_id):
                assert row.node_state == "left", f"Replaced node {row.host_id} should be left, got {row.node_state}"
            else:
                assert row.node_state == "normal", f"Surviving node {row.host_id} should be normal, got {row.node_state}"
        new_row = next(r for r in rs if r.host_id == UUID(new_host_id))
        assert new_row.current_storage_mode == "vnodes", \
            f"Replacing node {new_host_id} records current_storage_mode={new_row.current_storage_mode}"

        logger.info("Verifying that the new node has the same token ranges as the replaced node")
        new_tokens = await manager.api.get_tokens(new_server.ip_addr)
        assert replaced_tokens == new_tokens, \
            f"Replacement node tokens {new_tokens} do not match replaced node tokens {replaced_tokens}"

        # Due to RF=num_nodes, the new node should be a replica for all tablets.
        logger.info("Verifying tablet map after replacement")
        expected_host_ids = (host_ids - {server_to_host_map[replaced_server.server_id]}) | {new_host_id}

        check_server = servers[1]
        await read_barrier(manager.api, check_server.ip_addr)
        host = manager.get_cql().cluster.metadata.get_host(check_server.ip_addr)
        table_id = await manager.get_table_or_view_id(ks, table_name)
        tablet_rows = await manager.get_cql().run_async(
            f"SELECT last_token, replicas, new_replicas, stage, transition FROM system.tablets WHERE table_id = {table_id}", host=host)

        for row in tablet_rows:
            replica_hosts = {str(host_id) for host_id, _ in row.replicas}
            assert replica_hosts == expected_host_ids, f"Tablet at token {row.last_token}: expected replicas {expected_host_ids}, got {replica_hosts}"
            assert row.new_replicas is None, f"Tablet at token {row.last_token}: expected new_replicas to be empty, got {row.new_replicas}"
            assert row.stage is None, f"Tablet at token {row.last_token}: expected stage to be None, got {row.stage}"
            assert row.transition is None, f"Tablet at token {row.last_token}: expected transition to be None, got {row.transition}"

        logger.info("Verifying migration status after replacement (new node should be on vnodes)")
        upgraded_servers.remove(replaced_server)
        nonupgraded_servers.append(new_server)
        server_to_host_map[new_server.server_id] = new_host_id
        expected_node_statuses = {
            str(server_to_host_map[s.server_id]): (status, status)
            for servers, status in ((upgraded_servers, "tablets"), (nonupgraded_servers, "vnodes"))
            for s in servers
        }
        await verify_migration_status(manager, surviving_servers[0], ks,
            expected_status='migrating_to_tablets',
            expected_node_statuses=expected_node_statuses)

        logger.info("Verifying data set on new node")
        await verify_data_integrity(cql, ks, table_name, num_keys, cl=ConsistencyLevel.LOCAL_ONE, server=new_server)

        logger.info("Resuming migration: upgrading the two vnode-based nodes")
        for s in nonupgraded_servers:
            await upgrade_and_restart_node(s)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(surviving_servers)

        logger.info("Finalizing tablets migration")
        await manager.api.finalize_vnode_tablet_migration(check_server.ip_addr, ks)

        # Barrier on an arbitrary node to ensure we can observe the latest group0 state from it.
        await read_barrier(manager.api, check_server.ip_addr)
        host1 = cql.cluster.metadata.get_host(check_server.ip_addr)

        logger.info("Verifying keyspace uses tablets after finalization")
        res = await cql.run_async(
            f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'", host=host1)
        assert len(res) == 1 and res[0].initial_tablets is not None, \
            "Keyspace is still using vnodes after migration finalization"


@pytest.mark.parametrize("rbno_enabled", [
    pytest.param(True, id="repair"),
    pytest.param(False, id="range_streamer"),
])
async def test_replace_during_migration_tablet_followers(manager: ScyllaClusterManager, rbno_enabled: bool):
    """Verify that streaming works correctly from tablet-only followers.

    The test creates a 3-node cluster, upgrades two nodes to tablets and then
    replaces the vnode-based node. The new node is expected to stream the full
    dataset from the two upgraded nodes.

    The test contains 2 tweaks that trigger problematic edge cases in
    repair-based and range streaming which are expected to be fixed as part of
    node replacement support (SCYLLADB-1165):

    * Tweak for repair-based streaming:
      Followers are created with more shards than the new node. This causes
      the test to fail if the follower chooses local instead of multishard read
      strategy. With less or equal shards on the follower, the problem would be
      masked by the master's multishard writer: a follower's local read would
      return incomplete data per repair session, but the collection of all
      repair sessions would return the complete data. The master starts one
      repair session per master shard.

    * Tweak for range streaming:
      Data on followers reside on memtables. This causes the test to fail if
      the follower's streaming reader does not read from all tablets.
    """
    num_keys = 1000
    tokens_per_node = 16
    replaced_cmdline = ['--smp', '2']
    follower_cmdline = ['--smp', '3']
    cfg = {
        'num_tokens': tokens_per_node,
        'enable_repair_based_node_ops': rbno_enabled,
    }
    property_files = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]

    logger.info("Starting replaced node with 2 shards")
    replaced_server = await manager.server_add(cmdline=replaced_cmdline, config=cfg, property_file=property_files[0])

    logger.info("Starting two follower nodes with 3 shards")
    follower_servers = [
        await manager.server_add(cmdline=follower_cmdline, config=cfg, property_file=property_files[1]),
        await manager.server_add(cmdline=follower_cmdline, config=cfg, property_file=property_files[2]),
    ]
    servers = [replaced_server] + follower_servers
    cql, _ = await manager.get_ready_cql(servers)

    async def upgrade_and_restart_node(server: ServerInfo):
        logger.info(f"Marking node {server.server_id} for tablets migration")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)
        logger.info(f"Restarting node {server.server_id} for resharding")
        await manager.server_restart(server.server_id)

    logger.info("Creating keyspace and table with RF=3 using vnodes")
    async with new_migrating_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} "
            "AND tablets = {'enabled': false}") as ks:
        table_name = "test"
        await cql.run_async(f"CREATE TABLE {ks}.{table_name} (pk int PRIMARY KEY, c int)")

        logger.info("Starting vnodes-to-tablets migration (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(replaced_server.ip_addr, ks)

        logger.info("Migrating the two follower nodes to tablets")
        for s in follower_servers:
            await upgrade_and_restart_node(s)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        # Inject data after restarts to ensure they will reside on memtables.
        logger.info(f"Populating table with {num_keys} rows at CL=ALL")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.{table_name} (pk, c) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, [k, k]) for k in range(num_keys)))

        replaced_host_id = await manager.get_host_id(replaced_server.server_id)
        replaced_tokens = await manager.api.get_tokens(replaced_server.ip_addr)

        logger.info(f"Stopping 2-shard node {replaced_server.server_id} to replace mid-migration")
        await manager.server_stop(replaced_server.server_id, convict=True)

        logger.info("Adding 2-shard replacement node")
        replace_cfg = ReplaceConfig(replaced_id=replaced_server.server_id, reuse_ip_addr=False, use_host_id=True)
        new_server = await manager.server_add(replace_cfg,
                                              cmdline=replaced_cmdline,
                                              property_file=replaced_server.property_file(),
                                              config=cfg)
        logger.info(f"Replacement node started: server_id={new_server.server_id}, host_id={await manager.get_host_id(new_server.server_id)}")

        await reconnect_driver(manager)
        surviving_servers = follower_servers + [new_server]
        cql, _ = await manager.get_ready_cql(surviving_servers)

        logger.info("Verifying that the new node has the same token ranges as the replaced node")
        new_tokens = await manager.api.get_tokens(new_server.ip_addr)
        assert replaced_tokens == new_tokens, \
            f"Replacement node tokens {new_tokens} do not match replaced node tokens {replaced_tokens}"

        logger.info("Verifying node statuses after replacement")
        # The replace ends when the new node applied its end, and the other
        # nodes apply it later. The query below may go to any of them.
        await asyncio.gather(*(read_barrier(manager.api, s.ip_addr) for s in surviving_servers))
        rows = await cql.run_async("SELECT host_id, node_state FROM system.topology WHERE key = 'topology'")
        for row in rows:
            if row.host_id == UUID(replaced_host_id):
                assert row.node_state == "left", f"Replaced node {row.host_id} should be left, got {row.node_state}"
            else:
                assert row.node_state == "normal", f"Surviving node {row.host_id} should be normal, got {row.node_state}"

        logger.info("Reading all rows from the replacement node at CL=LOCAL_ONE")
        await verify_data_integrity(cql, ks, table_name, num_keys, cl=ConsistencyLevel.LOCAL_ONE, server=new_server)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_replace_during_migration_tablet_followers_unflushed(manager: ScyllaClusterManager):
    """Verify that repair-based replace streams unflushed data from tablet-only followers.

    Same setup as test_replace_during_migration_tablet_followers, except that
    the followers are forced to split their reads into the repair master's
    shard ranges, i.e. to read many small ranges per tablet, and that part of
    the data is flushed on the followers while the rest is left in their
    memtables.

    Without the injection, followers choose the split reads only when their
    estimated partition count, which comes from sstable summaries, exceeds the
    number of the master's shard ranges, so this test would depend on how
    partitions are estimated.
    """
    num_flushed_keys = 1000
    num_unflushed_keys = 1000
    replaced_cmdline = ['--smp', '2']
    follower_cmdline = ['--smp', '3']
    cfg = {
        'num_tokens': 16,
        'enable_repair_based_node_ops': True,
    }
    property_files = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]

    replaced_server = await manager.server_add(cmdline=replaced_cmdline, config=cfg, property_file=property_files[0])
    follower_servers = [
        await manager.server_add(cmdline=follower_cmdline, config=cfg, property_file=property_files[1]),
        await manager.server_add(cmdline=follower_cmdline, config=cfg, property_file=property_files[2]),
    ]
    servers = [replaced_server] + follower_servers
    cql, _ = await manager.get_ready_cql(servers)

    async with new_migrating_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} "
            "AND tablets = {'enabled': false}") as ks:
        table_name = "test"
        await cql.run_async(f"CREATE TABLE {ks}.{table_name} (pk int PRIMARY KEY, c int)")

        await manager.api.create_vnode_tablet_migration(replaced_server.ip_addr, ks)
        for s in follower_servers:
            await manager.api.upgrade_node_to_tablets(s.ip_addr)
            await manager.server_restart(s.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        insert_stmt = cql.prepare(f"INSERT INTO {ks}.{table_name} (pk, c) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        logger.info(f"Writing {num_flushed_keys} rows and flushing them on the followers")
        await asyncio.gather(*(cql.run_async(insert_stmt, [k, k]) for k in range(num_flushed_keys)))
        for s in follower_servers:
            await manager.api.keyspace_flush(s.ip_addr, ks, table_name)
        logger.info(f"Writing {num_unflushed_keys} more rows, left in memtables")
        num_keys = num_flushed_keys + num_unflushed_keys
        await asyncio.gather(*(cql.run_async(insert_stmt, [k, k]) for k in range(num_flushed_keys, num_keys)))

        for s in follower_servers:
            await manager.api.enable_injection(s.ip_addr, "repair_reader_force_multishard_split", one_shot=False)

        await manager.server_stop(replaced_server.server_id, convict=True)
        replace_cfg = ReplaceConfig(replaced_id=replaced_server.server_id, reuse_ip_addr=False, use_host_id=True)
        new_server = await manager.server_add(replace_cfg,
                                              cmdline=replaced_cmdline,
                                              property_file=replaced_server.property_file(),
                                              config=cfg)

        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(follower_servers + [new_server])
        logger.info("Reading all rows from the replacement node at CL=LOCAL_ONE")
        await verify_data_integrity(cql, ks, table_name, num_keys, cl=ConsistencyLevel.LOCAL_ONE, server=new_server)


@asynccontextmanager
async def drop_writes(manager: ScyllaClusterManager, server: ServerInfo, ks: str, table: str, num_writes: int):
    """Make `server` reject writes to ks.table while the block runs.

    The helper forces `server` to reject writes via the `database_apply` injection.
    The injection is parameterized with the keyspace and table name so that
    other writes are unaffected.

    On exit, the helper waits until `num_writes` failures appear in the node's
    metrics to make sure that no write is still queued on `server` when
    disabling the injection. This assumes that no unrelated write failures will
    happen on `server` meanwhile. Otherwise, a late write can still apply.

    Also requires that writes happen at a CL that `server` is not needed for.
    """
    async def writes_failed() -> int:
        metrics = await manager.metrics.query(server.ip_addr)
        return int(metrics.get("scylla_database_total_writes_failed") or 0)

    async def dropped_all_writes():
        return True if await writes_failed() - before >= num_writes else None

    before = await writes_failed()
    async with inject_error(manager.api, server.ip_addr, "database_apply",
                            {"ks_name": ks, "cf_name": table, "what": "throw"}):
        yield
        await wait_for(dropped_all_writes, time.time() + 120,
                       label=f"server {server.server_id} dropped {num_writes} writes")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_replace_during_migration_repairs_tablet_follower(manager: ScyllaClusterManager):
    """Verify that repair-based replace can write missing rows to a tablet-only follower.

    This test focuses on the write path of a tablet-based repair follower.

    The repair master (the replacing node) is vnode-based, so each repair
    session covers a vnode range. If a follower misses rows, the master writes
    them to it. On a tablet-based follower, the rows of one session will
    appear as belonging to several tablets, because pow2 pre-splitting divides
    each vnode range into multiple tablets. The test expects that the follower
    still writes each tablet's rows to a separate sstable.

    The test differs from test_replace_during_migration_tablet_followers in
    the following ways, which make the master write rows for several tablets
    on the same shard of a follower:

    * One follower misses all writes, so that the master writes rows to it.
      The test drops the writes on that follower with the database_apply
      error injection, and writes at CL=QUORUM so that the writes succeed.
    * Hinted handoff is disabled, so that hints cannot fix the follower
      before the replace.
    * The follower runs with one shard, so that all its tablets are on the
      same shard.
    """
    num_keys = 1000
    replaced_cmdline = ['--smp', '2']
    cfg = {
        'num_tokens': 16,
        'enable_repair_based_node_ops': True,
        'hinted_handoff_enabled': False,
    }
    property_files = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]

    logger.info("Creating a cluster with 3 racks, 1 node per rack")
    replaced_server = await manager.server_add(cmdline=replaced_cmdline, config=cfg, property_file=property_files[0])
    synced_follower = await manager.server_add(cmdline=['--smp', '2'], config=cfg, property_file=property_files[1])
    stale_follower = await manager.server_add(cmdline=['--smp', '1'], config=cfg, property_file=property_files[2])
    follower_servers = [synced_follower, stale_follower]
    servers = [replaced_server] + follower_servers
    cql, _ = await manager.get_ready_cql(servers)

    logger.info("Creating keyspace and table with RF=3 using vnodes")
    async with new_migrating_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} "
            "AND tablets = {'enabled': false}") as ks:
        table_name = "test"
        await cql.run_async(f"CREATE TABLE {ks}.{table_name} (pk int PRIMARY KEY, c int)")

        logger.info("Starting vnodes-to-tablets migration")
        await manager.api.create_vnode_tablet_migration(replaced_server.ip_addr, ks)

        logger.info("Upgrading 2 nodes to tablets")
        for s in follower_servers:
            await manager.api.upgrade_node_to_tablets(s.ip_addr)
            await manager.server_restart(s.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info(f"Writing {num_keys} rows at CL=QUORUM, dropped on follower {stale_follower.server_id}")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.{table_name} (pk, c) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.QUORUM
        async with drop_writes(manager, stale_follower, ks, table_name, num_writes=num_keys):
            await asyncio.gather(*(cql.run_async(insert_stmt, [k, k]) for k in range(num_keys)))

        async def get_local_keys(server: ServerInfo) -> set[int]:
            # MUTATION_FRAGMENTS reads only local data from the host that
            # serves the query.
            host = cql.cluster.metadata.get_host(server.ip_addr)
            rows = await cql.run_async(f"SELECT pk FROM MUTATION_FRAGMENTS({ks}.{table_name})", host=host)
            return {r.pk for r in rows}

        logger.info("Verifying that the out-of-sync follower has no data")
        stale_keys = await get_local_keys(stale_follower)
        assert not stale_keys, f"The out-of-sync follower has {len(stale_keys)} keys before the replace"

        logger.info(f"Stopping node {replaced_server.server_id} to replace mid-migration")
        await manager.server_stop(replaced_server.server_id, convict=True)

        logger.info("Adding the replacement node")
        replace_cfg = ReplaceConfig(replaced_id=replaced_server.server_id, reuse_ip_addr=False, use_host_id=True)
        new_server = await manager.server_add(replace_cfg,
                                              cmdline=replaced_cmdline,
                                              property_file=replaced_server.property_file(),
                                              config=cfg)

        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(follower_servers + [new_server])

        logger.info("Verifying that repair wrote all rows to the previously out-of-sync follower")
        stale_keys = await get_local_keys(stale_follower)
        missing = set(range(num_keys)) - stale_keys
        assert not missing, f"The previously out-of-sync follower misses keys {sorted(missing)}"


async def test_replace_during_migration_rejects_shard_count_mismatch(manager: ScyllaClusterManager):
    """Verify that node replacement during vnodes-to-tablets migration fails if shard counts do not match."""
    cfg = {'num_tokens': 1}
    replaced_cmdline = ['--smp', '2']
    replacing_cmdline = ['--smp', '1']

    logger.info("Starting a 3-node cluster")
    property_files = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]
    servers = await manager.servers_add(3, cmdline=replaced_cmdline, config=cfg, property_file=property_files)
    s0, s1, _ = servers

    cql, _ = await manager.get_ready_cql(servers)

    async with new_migrating_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} "
            "AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")

        logger.info("Starting vnodes-to-tablets migration (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(s0.ip_addr, ks)

        logger.info(f"Stopping s1 ({s1.server_id}) to replace it")
        await manager.server_stop(s1.server_id, convict=True)

        logger.info("Starting replacement of s1 with a different shard count (expected to fail)")
        replace_cfg = ReplaceConfig(replaced_id=s1.server_id, reuse_ip_addr=False, use_host_id=True)
        new_server = await manager.server_add(replace_cfg,
                                              cmdline=replacing_cmdline,
                                              property_file=s1.property_file(),
                                              config=cfg,
                                              expected_error="during vnode-to-tablet migration: shard_count mismatch")

        log = await manager.server_open_log(new_server.server_id)
        rollback_pattern = r"Cannot replace node .* during vnode-to-tablet migration: shard_count mismatch \(replacing=1, replaced=2\)"
        matches = await log.grep(rollback_pattern)
        assert len(matches) == 1


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_replace_during_migration_chunked_updates(manager: ScyllaClusterManager):
    """Verify that tablet-map updates for migrating tables can be chunked.

    If the number of migrating tables is large, the tablet-map updates for node
    replacement may be too large to fit in a single group0 command. In this
    case, it is split into multiple commands. This test verifies that with an
    injection that forces each tablet map to be updated in a separate command.
    """
    num_shards = 2
    num_tokens = 16
    injection = 'topology_coordinator/generate_vnodes_to_tablets_replace_updates/one_table_per_command'

    cfg = {'num_tokens': num_tokens}
    cmdline = ['--smp', str(num_shards)]

    logger.info("Starting a 3-node cluster (one rack per node)")
    property_files = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]
    servers = await manager.servers_add(3, cmdline=cmdline, config=cfg, property_file=property_files)
    s0, s1, s2 = servers

    logger.info(f"Pinning raft group0 leader on s0 ({s0.server_id})")
    await ensure_group0_leader_on(manager, s0)

    cql, _ = await manager.get_ready_cql(servers)

    async with new_migrating_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} "
            "AND tablets = {'enabled': false}") as ks:
        table_names = ['t1', 't2']
        for table_name in table_names:
            await cql.run_async(f"CREATE TABLE {ks}.{table_name} (pk int PRIMARY KEY, c int)")

        s1_host_id = str(await manager.get_host_id(s1.server_id))

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(s0.ip_addr, ks)

        logger.info(f"Enabling injection {injection!r} on s0")
        await manager.api.enable_injection(s0.ip_addr, injection, one_shot=False)

        logger.info(f"Stopping s1 ({s1.server_id}) to replace it")
        await manager.server_stop(s1.server_id, convict=True)

        logger.info("Starting replacement of dead node s1")
        replace_cfg = ReplaceConfig(replaced_id=s1.server_id, reuse_ip_addr=False, use_host_id=True)
        new_server = await manager.server_add(replace_cfg,
                                              cmdline=cmdline,
                                              property_file=s1.property_file(),
                                              config=cfg)
        new_host_id = str(await manager.get_host_id(new_server.server_id))
        logger.info(f"Replacement node started: server_id={new_server.server_id}, host_id={new_host_id}")

        # The injection should be triggered 6 times, 3 topology transitions * 2 tables.
        await manager.api.wait_for_injection_enter(s0.ip_addr, injection, threshold=6)

        await reconnect_driver(manager)
        live_servers = [s0, new_server, s2]
        cql, _ = await manager.get_ready_cql(live_servers)

        logger.info("Verifying both tablet maps were finalized with the replacement host")
        await read_barrier(manager.api, s0.ip_addr)
        host = cql.cluster.metadata.get_host(s0.ip_addr)
        for table_name in table_names:
            table_id = await manager.get_table_or_view_id(ks, table_name)
            tablet_rows = await cql.run_async(
                f"SELECT last_token, replicas, new_replicas, stage, transition FROM system.tablets WHERE table_id = {table_id}",
                host=host)
            assert tablet_rows, f"No tablet rows found for {ks}.{table_name} after replace"
            for row in tablet_rows:
                replica_hosts = {str(h) for h, _ in row.replicas}
                assert new_host_id in replica_hosts, \
                    f"Tablet at {row.last_token} in {table_name}: new node {new_host_id} not in replicas {replica_hosts}"
                assert s1_host_id not in replica_hosts, \
                    f"Tablet at {row.last_token} in {table_name}: dead node {s1_host_id} still in replicas {replica_hosts}"
                assert row.new_replicas is None, \
                    f"Tablet at {row.last_token} in {table_name}: expected new_replicas=None, got {row.new_replicas}"
                assert row.stage is None, \
                    f"Tablet at {row.last_token} in {table_name}: expected stage=None, got {row.stage}"
                assert row.transition is None, \
                    f"Tablet at {row.last_token} in {table_name}: expected transition=None, got {row.transition}"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_replace_during_migration_separate_commands(manager: ScyllaClusterManager):
    """Verify the two-step commit path when tablet updates don't fit in one command with the vnode updates.

    Each replace transition commits the tablet-map updates for migrating
    tables together with the vnode topology updates in a single group0
    command. When they don't fit in one command, the tablet updates are
    committed first, in separate commands, followed by the vnode topology
    updates. This test forces that fallback with an error injection.
    """
    num_shards = 2
    num_tokens = 16
    injection = 'topology_coordinator/update_topology_state_with_replace_tablet_updates/force_split'

    cfg = {'num_tokens': num_tokens}
    cmdline = ['--smp', str(num_shards)]

    logger.info("Starting a 3-node cluster (one rack per node)")
    property_files = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]
    servers = await manager.servers_add(3, cmdline=cmdline, config=cfg, property_file=property_files)
    s0, s1, s2 = servers

    logger.info(f"Pinning raft group0 leader on s0 ({s0.server_id})")
    await ensure_group0_leader_on(manager, s0)

    cql, _ = await manager.get_ready_cql(servers)

    async with new_migrating_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} "
            "AND tablets = {'enabled': false}") as ks:
        table_names = ['t1', 't2']
        for table_name in table_names:
            await cql.run_async(f"CREATE TABLE {ks}.{table_name} (pk int PRIMARY KEY, c int)")

        s1_host_id = str(await manager.get_host_id(s1.server_id))

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(s0.ip_addr, ks)

        logger.info(f"Enabling injection {injection!r} on s0")
        await manager.api.enable_injection(s0.ip_addr, injection, one_shot=False)

        logger.info(f"Stopping s1 ({s1.server_id}) to replace it")
        await manager.server_stop(s1.server_id, convict=True)

        logger.info("Starting replacement of dead node s1")
        replace_cfg = ReplaceConfig(replaced_id=s1.server_id, reuse_ip_addr=False, use_host_id=True)
        new_server = await manager.server_add(replace_cfg,
                                              cmdline=cmdline,
                                              property_file=s1.property_file(),
                                              config=cfg)
        new_host_id = str(await manager.get_host_id(new_server.server_id))
        logger.info(f"Replacement node started: server_id={new_server.server_id}, host_id={new_host_id}")

        # The injection should be triggered 3 times, once per topology transition
        # (write_both_read_old, write_both_read_new, finalize).
        await manager.api.wait_for_injection_enter(s0.ip_addr, injection, threshold=3)

        await reconnect_driver(manager)
        live_servers = [s0, new_server, s2]
        cql, _ = await manager.get_ready_cql(live_servers)

        logger.info("Verifying both tablet maps were finalized with the replacement host")
        await read_barrier(manager.api, s0.ip_addr)
        host = cql.cluster.metadata.get_host(s0.ip_addr)
        for table_name in table_names:
            table_id = await manager.get_table_or_view_id(ks, table_name)
            tablet_rows = await cql.run_async(
                f"SELECT last_token, replicas, new_replicas, stage, transition FROM system.tablets WHERE table_id = {table_id}",
                host=host)
            assert tablet_rows, f"No tablet rows found for {ks}.{table_name} after replace"
            for row in tablet_rows:
                replica_hosts = {str(h) for h, _ in row.replicas}
                assert new_host_id in replica_hosts, \
                    f"Tablet at {row.last_token} in {table_name}: new node {new_host_id} not in replicas {replica_hosts}"
                assert s1_host_id not in replica_hosts, \
                    f"Tablet at {row.last_token} in {table_name}: dead node {s1_host_id} still in replicas {replica_hosts}"
                assert row.new_replicas is None, \
                    f"Tablet at {row.last_token} in {table_name}: expected new_replicas=None, got {row.new_replicas}"
                assert row.stage is None, \
                    f"Tablet at {row.last_token} in {table_name}: expected stage=None, got {row.stage}"
                assert row.transition is None, \
                    f"Tablet at {row.last_token} in {table_name}: expected transition=None, got {row.transition}"


async def _check_migrating_tablet_map(manager: ScyllaClusterManager, server: ServerInfo, ks: str, table_name: str,
                                      expected_stage: str, expected_replicas_host_ids: set,
                                      expected_new_replicas_host_ids: set) -> None:
    """Read all rows for this table from system.tablets on `server` (after a read barrier) and assert,
    for every row:
      - stage == expected_stage
      - transition == 'rebuild'
      - {str(host) for (host, _) in replicas} == expected_replicas_host_ids
      - {str(host) for (host, _) in new_replicas} == expected_new_replicas_host_ids
    """
    await read_barrier(manager.api, server.ip_addr)
    host = manager.get_cql().cluster.metadata.get_host(server.ip_addr)
    table_id = await manager.get_table_or_view_id(ks, table_name)
    tablet_rows = await manager.get_cql().run_async(
        f"SELECT last_token, replicas, new_replicas, stage, transition FROM system.tablets WHERE table_id = {table_id}",
        host=host)
    assert tablet_rows, f"No tablet rows found for {ks}.{table_name} — tablet map is empty"
    for row in tablet_rows:
        replica_hosts = {str(h) for h, _ in row.replicas}
        new_replica_hosts = {str(h) for h, _ in row.new_replicas} if row.new_replicas is not None else set()
        assert row.stage == expected_stage, \
            f"Tablet at {row.last_token}: expected stage={expected_stage!r}, got {row.stage!r}"
        assert row.transition == 'rebuild', \
            f"Tablet at {row.last_token}: expected transition='rebuild', got {row.transition!r}"
        assert replica_hosts == expected_replicas_host_ids, \
            f"Tablet at {row.last_token}: expected replicas {expected_replicas_host_ids}, got {replica_hosts}"
        assert new_replica_hosts == expected_new_replicas_host_ids, \
            f"Tablet at {row.last_token}: expected new_replicas {expected_new_replicas_host_ids}, got {new_replica_hosts}"


async def _read_key(cql, ks: str, key: int, host) -> None:
    """Read a single row at CL=ONE via `host` (a Cassandra driver Host object) and assert the value.

    Verifies that a write that was supposed to reach `host` as a replica is actually readable.
    """
    stmt = cql.prepare(f"SELECT c FROM {ks}.test WHERE pk = ?")
    stmt.consistency_level = ConsistencyLevel.ONE
    rows = await cql.run_async(stmt, [key], host=host)
    assert len(rows) == 1 and rows[0].c == key, \
        f"CL=ONE read via {host} for pk={key} returned {rows}"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_request_routing_during_replace(manager: ScyllaClusterManager, scale_timeout):
    """Verify that CQL coordinators correctly route reads and writes to the
    replacing node during the write_both_read_old and write_both_read_new
    topology states if the table is undergoing vnodes-to-tablets migration.

    The difference between a normal vnode/tablet-based table and a migrating
    table is that, in the latter case, the cluster is in a mixed state with
    some nodes using a vnode ERM and others using a tablet ERM. To ensure that
    the replacement process remains transparent to user queries while the
    cluster is in this mixed state, the topology coordinator must update both
    ERMs in lockstep as part of the replacement process.

    Note that this test focuses only on the coordinator-to-replica request
    routing logic during the topology transitions. The end-to-end correctness
    of the replacement process is covered by test_replace_during_migration.

    Steps:
    1. Start a 3-node cluster {s0, s1, s2}, one node per rack.
    2. Create a vnode-based table, RF=3.
    3. Start vnodes-to-tablets migration and upgrade node s0 to tablets.
    4. Ensure the group0 leader runs on s1 and enable error injections for
       write_both_read_old and write_both_read_new on that node.
    5. Start replacing s2 with s2'. Wait for the replacement process to pause in write_both_read_old.
    6. Write keys K1 and K2 to s0 and s1 respectively.
       In one case the coordinator uses a tablet ERM, in the other it uses a vnode ERM.
       Read the keys to verify they are readable from both nodes.
       We also expect the write to be routed to s2', but s2' is not yet ready to serve CQL requests as coordinator, only as replica.
    7. Progress to write_both_read_new.
       Again, write and read new keys K3 and K4 to s0 and s1.
    8. Finish the replacement process and verify that K1..K4 are readable from s2'.
    """
    num_shards = 2
    num_tokens = 16
    K1, K2, K3, K4 = 1, 2, 3, 4
    INJECTION_WBRO = 'topology_coordinator/write_both_read_old/before_version_increment'
    INJECTION_WBRN = 'topology_coordinator/write_both_read_new/after_barrier'

    cfg = {
        'num_tokens': num_tokens,
    }
    cmdline = ['--smp', str(num_shards)]

    logger.info("Starting a 3-node cluster (one rack per node)")
    property_files = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]
    servers = await manager.servers_add(3, cmdline=cmdline, config=cfg, property_file=property_files)
    s0, s1, s2 = servers[0], servers[1], servers[2]

    cql, _ = await manager.get_ready_cql(servers)

    async with new_migrating_test_keyspace(manager,
            f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} "
            f"AND tablets = {{'enabled': false}}") as ks:
        table_name = 'test'
        await cql.run_async(f"CREATE TABLE {ks}.{table_name} (pk int PRIMARY KEY, c int)")

        s0_id = str(await manager.get_host_id(s0.server_id))
        s1_id = str(await manager.get_host_id(s1.server_id))
        s2_id = str(await manager.get_host_id(s2.server_id))

        logger.info("Starting vnodes-to-tablets migration (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(s1.ip_addr, ks)

        logger.info(f"Upgrading s0 ({s0.server_id}) to tablets")
        await manager.api.upgrade_node_to_tablets(s0.ip_addr)
        await manager.server_restart(s0.server_id)

        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info(f"Pinning raft group0 leader on s1 ({s1.server_id})")
        await ensure_group0_leader_on(manager, s1)

        logger.info(f"Enabling injection {INJECTION_WBRO!r} on s1")
        await manager.api.enable_injection(s1.ip_addr, INJECTION_WBRO, one_shot=True)
        logger.info(f"Enabling injection {INJECTION_WBRN!r} on s1")
        await manager.api.enable_injection(s1.ip_addr, INJECTION_WBRN, one_shot=True)

        logger.info(f"Stopping s2 ({s2.server_id}) — to be replaced")
        await manager.server_stop(s2.server_id, convict=True)

        logger.info("Starting replacement for s2 in background")
        replace_cfg = ReplaceConfig(replaced_id=s2.server_id, reuse_ip_addr=False, use_host_id=True)
        replace_task = asyncio.create_task(manager.server_add(replace_cfg, cmdline=cmdline, property_file=s2.property_file(), config=cfg))

        # PAUSE 1: write_both_read_old
        # The replacing node s2' must be in the tablet write set.
        # When this injection is hit, streaming has finished.
        # The following writes can reach s2' only via the CQL write path.
        logger.info(f"Waiting for injection {INJECTION_WBRO!r}")
        await manager.api.wait_for_injection_enter(s1.ip_addr, INJECTION_WBRO, deadline=time.time() + scale_timeout(60))

        # Discover the replacement node's host ID from system.topology.
        # We cannot use get_host_id() because we don't have the new node's ServerNum yet.
        await read_barrier(manager.api, s1.ip_addr)
        s1_cql_host = cql.cluster.metadata.get_host(s1.ip_addr)
        topology_rows = await cql.run_async(
            "SELECT host_id FROM system.topology WHERE key = 'topology'",
            host=s1_cql_host)
        old_ids = {s0_id, s1_id, s2_id}
        s2p_candidates = [str(r.host_id) for r in topology_rows if str(r.host_id) not in old_ids]
        assert len(s2p_candidates) == 1
        s2p_id = s2p_candidates[0]
        logger.info(f"Replacement node (s2') host_id: {s2p_id}")

        logger.info("Checking tablet map: stage=write_both_read_old (before K1 write)")
        await _check_migrating_tablet_map(
            manager, s0, ks, table_name,
            expected_stage='write_both_read_old',
            expected_replicas_host_ids={s0_id, s1_id, s2_id},
            expected_new_replicas_host_ids={s0_id, s1_id, s2p_id})

        s0_host = cql.cluster.metadata.get_host(s0.ip_addr)
        s1_host = cql.cluster.metadata.get_host(s1.ip_addr)
        write_stmt = cql.prepare(f"INSERT INTO {ks}.{table_name} (pk, c) VALUES (?, ?)")
        write_stmt.consistency_level = ConsistencyLevel.QUORUM

        logger.info(f"Writing K1={K1} via s0 (tablets-based coordinator)")
        await cql.run_async(write_stmt, [K1, K1], host=s0_host)
        await _read_key(cql, ks, K1, s0_host)
        await _read_key(cql, ks, K1, s1_host)

        logger.info(f"Writing K2={K2} via s1 (vnodes-based coordinator)")
        await cql.run_async(write_stmt, [K2, K2], host=s1_host)
        await _read_key(cql, ks, K2, s0_host)
        await _read_key(cql, ks, K2, s1_host)

        logger.info(f"Releasing injection {INJECTION_WBRO!r}")
        await manager.api.message_injection(s1.ip_addr, INJECTION_WBRO)

        # PAUSE 2: write_both_read_new
        # The replacing node s2' must be in the tablet read and write set.
        logger.info(f"Waiting for injection {INJECTION_WBRN!r}")
        await manager.api.wait_for_injection_enter(s1.ip_addr, INJECTION_WBRN, deadline=time.time() + scale_timeout(60))

        logger.info("Checking tablet map: stage=write_both_read_new (before K3 write)")
        await _check_migrating_tablet_map(
            manager, s0, ks, table_name,
            expected_stage='write_both_read_new',
            expected_replicas_host_ids={s0_id, s1_id, s2_id},
            expected_new_replicas_host_ids={s0_id, s1_id, s2p_id})

        logger.info(f"Writing K3={K3} via s0 (tablets-based coordinator)")
        await cql.run_async(write_stmt, [K3, K3], host=s0_host)
        await _read_key(cql, ks, K3, s0_host)
        await _read_key(cql, ks, K3, s1_host)

        logger.info(f"Writing K4={K4} via s1 (vnodes-based coordinator)")
        await cql.run_async(write_stmt, [K4, K4], host=s1_host)
        await _read_key(cql, ks, K4, s0_host)
        await _read_key(cql, ks, K4, s1_host)

        logger.info(f"Releasing injection {INJECTION_WBRN!r}")
        await manager.api.message_injection(s1.ip_addr, INJECTION_WBRN)

        # REPLACE COMPLETES
        logger.info("Waiting for replace to complete")
        new_server = await replace_task
        logger.info(f"Replacement node started: server_id={new_server.server_id}")

        await reconnect_driver(manager)
        live_servers = [s0, s1, new_server]
        cql, _ = await manager.get_ready_cql(live_servers)

        # POST-REPLACE VERIFICATION
        logger.info("Verifying final tablet map: replicas swapped, no pending transitions")
        await read_barrier(manager.api, s0.ip_addr)
        s0_host = cql.cluster.metadata.get_host(s0.ip_addr)
        table_id = await manager.get_table_or_view_id(ks, table_name)
        tablet_rows = await cql.run_async(
            f"SELECT last_token, replicas, new_replicas, stage, transition FROM system.tablets WHERE table_id = {table_id}",
            host=s0_host)
        assert tablet_rows, f"No tablet rows found for {ks}.{table_name} after replace"
        for row in tablet_rows:
            replica_hosts = {str(h) for h, _ in row.replicas}
            assert s2p_id in replica_hosts, \
                f"Tablet at {row.last_token}: replacement node {s2p_id} not in replicas {replica_hosts}"
            assert s2_id not in replica_hosts, \
                f"Tablet at {row.last_token}: dead node {s2_id} still in replicas {replica_hosts}"
            assert row.new_replicas is None, \
                f"Tablet at {row.last_token}: expected new_replicas=None, got {row.new_replicas}"
            assert row.stage is None, \
                f"Tablet at {row.last_token}: expected stage=None, got {row.stage}"
            assert row.transition is None, \
                f"Tablet at {row.last_token}: expected transition=None, got {row.transition}"

        logger.info("Verifying K1..K4 are present in s2'")
        new_server_host = cql.cluster.metadata.get_host(new_server.ip_addr)
        for k in [K1, K2, K3, K4]:
            await _read_key(cql, ks, k, new_server_host)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_replace_rollback_during_migration(manager: ScyllaClusterManager):
    """Verify that the topology coordinator correctly rolls back tablet map changes
    when a node replacement fails during streaming, and that a subsequent
    replacement succeeds.
    """
    num_shards = 2
    num_tokens = 16

    cfg = {'num_tokens': num_tokens}
    cmdline = ['--smp', str(num_shards)]

    logger.info("Starting a 3-node cluster (one rack per node)")
    property_files = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]
    servers = await manager.servers_add(3, cmdline=cmdline, config=cfg, property_file=property_files)
    s0, s1, s2 = servers
    s1_host_id = str(await manager.get_host_id(s1.server_id))

    logger.info(f"Pinning raft group0 leader on s0 ({s0.server_id})")
    await ensure_group0_leader_on(manager, s0)

    cql, _ = await manager.get_ready_cql(servers)

    async with new_migrating_test_keyspace(manager,
            f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} "
            f"AND tablets = {{'enabled': false}}") as ks:
        table_name = 'test'
        await cql.run_async(f"CREATE TABLE {ks}.{table_name} (pk int PRIMARY KEY, c int)")

        logger.info("Starting vnodes-to-tablets migration (creating tablet map)")
        await manager.api.create_vnode_tablet_migration(s0.ip_addr, ks)

        logger.info("Taking log mark on s0 before the failed replace")
        log = await manager.server_open_log(s0.server_id)
        mark = await log.mark()

        # --- FAILED REPLACE ---
        logger.info(f"Stopping s1 ({s1.server_id}) — to be replaced")
        await manager.server_stop(s1.server_id, convict=True)

        logger.info("Starting replacement of dead node s1 with stream_ranges_fail injection (expected to fail)")
        replace_cfg = ReplaceConfig(replaced_id=s1.server_id, reuse_ip_addr=False, use_host_id=True)
        await manager.server_add(replace_cfg,
                                 cmdline=cmdline,
                                 property_file=s1.property_file(),
                                 config={**cfg, 'error_injections_at_startup': ['stream_ranges_fail']},
                                 expected_error="Replace failed. See earlier errors")

        rollback_pattern = r"raft_topology - rollback.*after replacing failure, moving transition state to left token ring"
        matches = await log.grep(rollback_pattern, from_mark=mark)
        assert len(matches) == 1

        logger.info("Verifying tablet map is clean after rollback")
        table_id = await manager.get_table_or_view_id(ks, table_name)
        await read_barrier(manager.api, s0.ip_addr)
        host = manager.get_cql().cluster.metadata.get_host(s0.ip_addr)
        tablet_rows = await manager.get_cql().run_async(
            f"SELECT last_token, replicas, new_replicas, stage, transition "
            f"FROM system.tablets WHERE table_id = {table_id}",
            host=host)
        assert tablet_rows, f"No tablet rows found for {ks}.{table_name} after rollback"
        for row in tablet_rows:
            replica_hosts = {str(h) for h, _ in row.replicas}
            assert s1_host_id in replica_hosts, \
                f"Tablet at {row.last_token}: dead node {s1_host_id} should still be in replicas after rollback, got {replica_hosts}"
            assert row.new_replicas is None, \
                f"Tablet at {row.last_token}: expected new_replicas=None after rollback, got {row.new_replicas}"
            assert row.stage is None, \
                f"Tablet at {row.last_token}: expected stage=None after rollback, got {row.stage}"
            assert row.transition is None, \
                f"Tablet at {row.last_token}: expected transition=None after rollback, got {row.transition}"

        # --- RECOVERY: SECOND REPLACE (SUCCESSFUL) ---
        logger.info("Starting second replacement of dead node s1 (expected to succeed)")
        new_server = await manager.server_add(replace_cfg,
                                              cmdline=cmdline,
                                              property_file=s1.property_file(),
                                              config=cfg)
        new_host_id = str(await manager.get_host_id(new_server.server_id))
        logger.info(f"Second replacement node started: server_id={new_server.server_id}, host_id={new_host_id}")

        await reconnect_driver(manager)
        surviving = [s0, new_server, s2]
        cql, _ = await manager.get_ready_cql(surviving)

        logger.info("Verifying final tablet map after successful second replace")
        await read_barrier(manager.api, s0.ip_addr)
        host = cql.cluster.metadata.get_host(s0.ip_addr)
        table_id = await manager.get_table_or_view_id(ks, table_name)
        tablet_rows = await cql.run_async(
            f"SELECT last_token, replicas, new_replicas, stage, transition FROM system.tablets WHERE table_id = {table_id}",
            host=host)
        assert tablet_rows, f"No tablet rows found for {ks}.{table_name} after second replace"
        for row in tablet_rows:
            replica_hosts = {str(h) for h, _ in row.replicas}
            assert new_host_id in replica_hosts, \
                f"Tablet at {row.last_token}: new node {new_host_id} not in replicas {replica_hosts}"
            assert s1_host_id not in replica_hosts, \
                f"Tablet at {row.last_token}: dead node {s1_host_id} still in replicas {replica_hosts}"
            assert row.new_replicas is None, \
                f"Tablet at {row.last_token}: expected new_replicas=None, got {row.new_replicas}"
            assert row.stage is None, \
                f"Tablet at {row.last_token}: expected stage=None, got {row.stage}"
            assert row.transition is None, \
                f"Tablet at {row.last_token}: expected transition=None, got {row.transition}"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_replace_rollback_coordinator_failover(manager: ScyllaClusterManager):
    """Verify that a new coordinator resumes an interrupted replace rollback.

    A replace rollback first commits the left_token_ring transition state, and
    then reverts the replace transitions of migrating tablets, possibly in
    multiple commands. If the coordinator fails over in between, the new
    coordinator must finish the revert and complete the rollback.
    """
    num_shards = 2
    num_tokens = 16
    one_table_per_command = 'topology_coordinator/generate_vnodes_to_tablets_replace_updates/one_table_per_command'
    pause = 'topology_coordinator/replace_rollback/pause_after_tablet_batch'

    cfg = {'num_tokens': num_tokens}
    cmdline = ['--smp', str(num_shards)]

    logger.info("Starting a 3-node cluster (one rack per node)")
    property_files = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]
    servers = await manager.servers_add(3, cmdline=cmdline, config=cfg, property_file=property_files)
    s0, s1, s2 = servers

    logger.info(f"Pinning raft group0 leader on s0 ({s0.server_id})")
    await ensure_group0_leader_on(manager, s0)

    cql, _ = await manager.get_ready_cql(servers)

    async with new_migrating_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} "
            "AND tablets = {'enabled': false}") as ks:
        table_names = ['t1', 't2']
        for table_name in table_names:
            await cql.run_async(f"CREATE TABLE {ks}.{table_name} (pk int PRIMARY KEY, c int)")

        s1_host_id = str(await manager.get_host_id(s1.server_id))
        s2_host_id = await manager.get_host_id(s2.server_id)

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(s0.ip_addr, ks)

        logger.info(f"Enabling injections {one_table_per_command!r} and {pause!r} on s0")
        await manager.api.enable_injection(s0.ip_addr, one_table_per_command, one_shot=False)
        await manager.api.enable_injection(s0.ip_addr, pause, one_shot=True)

        logger.info(f"Stopping s1 ({s1.server_id}) to replace it")
        await manager.server_stop(s1.server_id, convict=True)

        # Fail streaming only once. The old coordinator rolls back, and the new
        # coordinator must finish that rollback instead of streaming again.
        logger.info("Starting replacement of dead node s1 with a one-shot streaming failure (expected to fail)")
        replace_cfg = ReplaceConfig(replaced_id=s1.server_id, reuse_ip_addr=False, use_host_id=True)
        replace_task = asyncio.create_task(manager.server_add(replace_cfg,
                cmdline=cmdline,
                property_file=s1.property_file(),
                config={**cfg, 'error_injections_at_startup': [{'name': 'stream_ranges_fail', 'one_shot': True}]},
                expected_error="Replace failed. See earlier errors"))

        logger.info("Waiting for s0 to pause after the first tablet batch of the rollback")
        await manager.api.wait_for_injection_enter(s0.ip_addr, pause)

        logger.info(f"Moving group0 leadership, and thus the topology coordinator, from s0 to s2 ({s2.server_id})")
        await trigger_stepdown(manager, s0, target_host_id=s2_host_id)
        await manager.api.message_injection(s0.ip_addr, pause)

        await replace_task

        logger.info("Verifying that the request reports the original failure")
        await read_barrier(manager.api, s2.ip_addr)
        cql = manager.get_cql()
        host = cql.cluster.metadata.get_host(s2.ip_addr)
        rows = await cql.run_async("SELECT error FROM system.topology_requests", host=host)
        errors = [row.error for row in rows if row.error]
        assert any("Rolled back: Failed stream ranges" in e for e in errors), \
            f"Expected the original streaming failure in topology request errors, got {errors}"

        logger.info("Verifying that the tablet maps are clean after the rollback")
        for table_name in table_names:
            table_id = await manager.get_table_or_view_id(ks, table_name)
            tablet_rows = await cql.run_async(
                f"SELECT last_token, replicas, new_replicas, stage, transition FROM system.tablets WHERE table_id = {table_id}",
                host=host)
            assert tablet_rows, f"No tablet rows found for {ks}.{table_name} after rollback"
            for row in tablet_rows:
                replica_hosts = {str(h) for h, _ in row.replicas}
                assert s1_host_id in replica_hosts, \
                    f"Tablet at {row.last_token} in {table_name}: dead node {s1_host_id} should still be in replicas after rollback, got {replica_hosts}"
                assert row.new_replicas is None, \
                    f"Tablet at {row.last_token} in {table_name}: expected new_replicas=None after rollback, got {row.new_replicas}"
                assert row.stage is None, \
                    f"Tablet at {row.last_token} in {table_name}: expected stage=None after rollback, got {row.stage}"
                assert row.transition is None, \
                    f"Tablet at {row.last_token} in {table_name}: expected transition=None after rollback, got {row.transition}"


async def create_table_with_views(cql, ks: str):
    """Create the table {ks}.test, with partition key pk and a regular column c,
    and then create one view and index of each kind:
    - the view mv and the underlying view of the local secondary index
      local_idx share the base table's partition key, so the migration
      co-locates them with the base table,
    - the view mv_by_c and the underlying view of the global secondary index
      idx_c have a different partition key, so the migration gives them tablet
      maps of their own.

    All views use the 'repair' tombstone_gc mode, set explicitly. The migration
    finalization code automatically converts 'repair' to 'timeout' for colocated
    views, since 'repair' is not yet supported under tablets. This behavior is
    covered by the tests below. Note that 'repair' is the default under vnodes,
    but it's better not to rely on defaults.
    """
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
    await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT pk, c FROM {ks}.test "
                        "WHERE pk IS NOT NULL AND c IS NOT NULL PRIMARY KEY (pk, c) "
                        "WITH tombstone_gc = {'mode': 'repair'}")
    await cql.run_async(f"CREATE INDEX local_idx ON {ks}.test ((pk), c)")
    await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv_by_c AS SELECT pk, c FROM {ks}.test "
                        "WHERE pk IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, pk) "
                        "WITH tombstone_gc = {'mode': 'repair'}")
    await cql.run_async(f"CREATE INDEX idx_c ON {ks}.test (c)")
    # CREATE INDEX can't set the tombstone_gc mode, so alter the underlying views.
    for index in ('local_idx', 'idx_c'):
        await cql.run_async(f"ALTER MATERIALIZED VIEW {ks}.{index}_index WITH tombstone_gc = {{'mode': 'repair'}}")


COLOCATED_VIEWS = ('mv', 'local_idx_index')
NON_COLOCATED_VIEWS = ('mv_by_c', 'idx_c_index')
ALL_VIEWS = COLOCATED_VIEWS + NON_COLOCATED_VIEWS


async def verify_views_match_base(cql, ks: str, expected: dict[int, int], timeout: float = 60):
    """Verify that the dataset of the base table {ks}.test (pk, c) matches the
    `expected` and that the views created by create_table_with_views()
    eventually reflect it. It reads the views in full, and queries the indexes
    for a sample of the keys.

    View updates propagate asynchronously, so poll until the views catch up.
    """
    deadline = time.time() + timeout

    def read(query):
        return cql.run_async(SimpleStatement(query, consistency_level=ConsistencyLevel.QUORUM))

    rows = await read(f"SELECT pk, c FROM {ks}.test")
    assert {r.pk: r.c for r in rows} == expected, "Base table content mismatch"

    expected_view_rows = {(c, pk) for pk, c in expected.items()}
    # Index lookups are point queries, so check a sample of the keys.
    sample = sorted(expected.items())[::max(1, len(expected) // 50)]

    def diff(view, actual):
        missing = sorted(expected_view_rows - actual)
        extra = sorted(actual - expected_view_rows)
        return f"{view}: {len(missing)} missing, e.g. {missing[:5]}; {len(extra)} extra, e.g. {extra[:5]}"

    while True:
        mismatches = []
        for view in ('mv', 'mv_by_c'):
            rows = {(r.c, r.pk) for r in await read(f"SELECT c, pk FROM {ks}.{view}")}
            if rows != expected_view_rows:
                mismatches.append(diff(view, rows))
        for pk, c in sample:
            pks = [r.pk for r in await read(f"SELECT pk FROM {ks}.test WHERE pk = {pk} AND c = {c}")]
            if pks != [pk]:
                mismatches.append(f"local_idx: pk={pk}, c={c} returned pk={pks}, expected [{pk}]")
                break
        for pk, c in sample:
            pks = [r.pk for r in await read(f"SELECT pk FROM {ks}.test WHERE c = {c}")]
            if pks != [pk]:
                mismatches.append(f"idx_c: c={c} returned pk={pks}, expected [{pk}]")
                break
        if not mismatches:
            return
        assert time.time() < deadline, "Views don't match the base table:\n" + "\n".join(mismatches)
        await asyncio.sleep(1)


@pytest.mark.parametrize("rf,num_nodes", [(1, 3), (3, 3)])
async def test_migration_with_views(manager: ScyllaClusterManager, rf: int, num_nodes: int, scale_timeout):
    """Verify vnodes-to-tablets migration for a keyspace with views of both
    kinds: views co-located with their base table and views with a tablet map
    of their own.

    This test covers what the migration does to the views' data and metadata:
    the tablet maps it creates, the resharding of the view sstables on each
    node, the finalization, and the pow2 convergence. It doesn't write during
    the migration; writes on a partially upgraded cluster are covered by
    test_migration_with_views_under_writes.

    The data checks read at QUORUM, as users would, so with RF=3 a node that
    lost data could go unnoticed, hidden by the other replicas and read
    repair. The RF=1 case is the strict data check: QUORUM reads the only
    replica, so any data a node loses shows up.

    Before the migration, the test updates the view key of some rows. This
    deletes the old view rows with shadowable tombstones, so the view
    sstables that the storage upgrade reshards contain them. Resharding
    once had a bug where it dropped the sstable feature flag that lets readers
    accept such tombstones, and nodes aborted on restart (scylladb/scylladb#30847).
    Regression tests exist elsewhere, but it doesn't hurt to test it here as well.

    Steps:
    1. Create a vnode keyspace with a table and views of both kinds; insert
       data at CL=ALL and update the view key of some rows.
    2. Start the migration.
       - Verify the co-located views share the base table's tablet map, and
         the other views own tablet maps derived from the vnodes.
    3. Upgrade each node and restart it (triggers resharding).
       - Verify the views match the base table.
    4. Finalize the migration.
       - Verify the keyspace uses tablets, the co-located views switched to the
         'timeout' tombstone_gc mode and the other views kept 'repair', and the
         pow2 convergence status API reports every co-location group.
    5. Wait for pow2 convergence of all tables.
       - Verify the views match the base table on the converged layout.
       - Verify the views remain built and view building keeps working on
         the migrated keyspace (a new view can be created and built by the
         view building coordinator).
    """
    num_shards = 2
    tokens_per_node = 16
    num_keys = 1000

    logger.info(f"Starting {num_nodes} node(s) with {num_shards} shards and {tokens_per_node} random tokens")
    # Co-located tables stall each pow2 convergence round until the next load
    # stats refresh (SCYLLADB-5244), so refresh them often.
    cfg = {'tablet_load_stats_refresh_interval_in_seconds': 1, 'num_tokens': tokens_per_node}
    # As many racks as RF keeps the keyspace RF-rack-valid, which views in a
    # tablet keyspace require.
    racks = [{'dc': 'dc1', 'rack': f'rack{i % rf}'} for i in range(num_nodes)]
    servers = await manager.servers_add(num_nodes, cmdline=['--smp', str(num_shards)], config=cfg,
                                        property_file=racks)
    server = servers[0]

    cql, _ = await manager.get_ready_cql(servers)

    vnode_boundaries = await get_all_vnode_tokens(cql)

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} AND tablets = {{'enabled': false}}") as ks:
        await create_table_with_views(cql, ks)

        logger.info("Populating the base table and updating the view key of some rows")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, [k, k]) for k in range(num_keys)))
        update_stmt = cql.prepare(f"UPDATE {ks}.test SET c = ? WHERE pk = ?")
        update_stmt.consistency_level = ConsistencyLevel.ALL
        expected = {k: k for k in range(num_keys)}
        for k in range(0, num_keys, 10):
            await cql.run_async(update_stmt, [k + num_keys, k])
            expected[k] = k + num_keys

        logger.info("Waiting for the views to be built")
        for view_name in ALL_VIEWS:
            await wait_for_view(cql, view_name, num_nodes)
        await verify_views_match_base(cql, ks, expected)

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)
        # The request returns once `server` applied the new tablet maps, but
        # get_base_table() below may query another node, which may apply them
        # later (SCYLLADB-6204). A read barrier on every node waits for that.
        await asyncio.gather(*(read_barrier(manager.api, s.ip_addr) for s in servers))

        logger.info("Verifying the tablet maps of the base table and the views")
        await verify_tablet_map_boundaries(manager, server, ks, 'test', vnode_boundaries)
        base_id = await manager.get_table_or_view_id(ks, 'test')
        for view_name in COLOCATED_VIEWS:
            view_id = await manager.get_table_or_view_id(ks, view_name)
            view_base_id = await get_base_table(manager, view_id)
            assert view_base_id == base_id, \
                f"Expected view {view_name} to be co-located with base table {base_id}, got base {view_base_id}"
        for view_name in NON_COLOCATED_VIEWS:
            view_id = await manager.get_table_or_view_id(ks, view_name)
            assert await get_base_table(manager, view_id) == view_id, \
                f"Expected view {view_name} to own its tablet map"
            await verify_tablet_map_boundaries(manager, server, ks, view_name, vnode_boundaries)

        for s in servers:
            logger.info(f"Marking node {s.server_id} for tablets migration and restarting it to trigger resharding")
            await manager.api.upgrade_node_to_tablets(s.ip_addr)
            await manager.server_restart(s.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)

            logger.info(f"Verifying that the views match the base table after resharding of {s.server_id}")
            await verify_views_match_base(cql, ks, expected)

        logger.info("Finalizing tablets migration")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)
        for s in servers:
            await read_barrier(manager.api, s.ip_addr)

        logger.info("Verifying that the keyspace schema has tablets enabled")
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
        assert len(res) == 1 and res[0].initial_tablets is not None, \
            "keyspace is still using vnodes after migration finalization"

        # Co-located tables don't support the 'repair' tombstone_gc mode, so
        # finalization switches the co-located views to 'timeout'. Views with
        # a tablet map of their own support 'repair' and keep it.
        logger.info("Verifying the tombstone_gc mode of the views")
        for view_name in ALL_VIEWS:
            mode = 'timeout' if view_name in COLOCATED_VIEWS else 'repair'
            desc = await describe_view(cql, ks, view_name)
            assert f"'mode': '{mode}'" in desc, f"Expected view {view_name} to use the '{mode}' tombstone_gc mode: {desc}"

        logger.info("Verifying that the pow2 convergence status reports every tablet map owner")
        status = await manager.api.get_vnode_tablet_migration_status(server.ip_addr, ks, with_tablet_status=True)
        tables = {t['table'] for t in status['tablets']['pow2_convergence']['tables']}
        assert tables == {'test', *NON_COLOCATED_VIEWS}, f"Unexpected tables in the pow2 convergence status: {tables}"

        logger.info("Waiting for pow2 convergence of every tablet map")
        for table_name in ('test', *NON_COLOCATED_VIEWS):
            await wait_for_pow2_convergence(manager, server, ks, table_name, timeout=scale_timeout(120))

        logger.info("Verifying that the views match the base table after pow2 convergence")
        await verify_views_match_base(cql, ks, expected)

        # Creating a new view exercises the view building coordinator on the
        # migrated keyspace and triggers a view building state reload, which
        # would mark the migrated views as unbuilt if their build status
        # entries were not all SUCCESS.
        logger.info("Creating a new view on the migrated keyspace")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv2 AS SELECT pk, c FROM {ks}.test "
                            "WHERE pk IS NOT NULL AND c IS NOT NULL PRIMARY KEY (pk, c)")
        await wait_for_view(cql, 'mv2', num_nodes)

        logger.info("Verifying that the migrated views are still marked as built")
        for view_name in ALL_VIEWS:
            rows = await cql.run_async(f"SELECT * FROM system.built_views WHERE keyspace_name = '{ks}' AND view_name = '{view_name}'")
            assert len(rows) == 1, f"Expected view {view_name} to remain built after migration"


async def test_migration_rollback_with_views(manager: ScyllaClusterManager):
    """Verify that rolling back a migration of a keyspace with views of both
    kinds removes the tablet metadata of the base table and of every view,
    and leaves the views working on vnodes.

    This test covers the rollback path only; test_migration_with_views covers
    the forward path.

    Steps:
    1. Create a vnode keyspace with a table and views of both kinds; insert
       data.
    2. Start the migration, and upgrade the node and restart it.
       - Update the view key of some rows, and verify the views match the
         base table while the node uses tablets.
    3. Downgrade the node and restart it again, and finalize the migration
       (rollback path).
       - Verify the keyspace still uses vnodes and the tablet metadata of the
         base table and the views has been removed.
       - Verify the rollback left the views unchanged, and they remain built.
       - Update the view key of other rows, and verify the views match the
         base table on vnodes.
    """
    num_shards = 2
    tokens_per_node = 16
    num_keys = 200

    logger.info(f"Starting a node with {num_shards} shards and {tokens_per_node} random tokens")
    cfg = {'num_tokens': tokens_per_node}
    servers = await manager.servers_add(1, cmdline=['--smp', str(num_shards)], config=cfg)
    server = servers[0]

    cql, _ = await manager.get_ready_cql(servers)

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'enabled': false}}") as ks:
        await create_table_with_views(cql, ks)

        logger.info("Populating the base table")
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))
        expected = {k: k for k in range(num_keys)}

        logger.info("Waiting for the views to be built")
        for view_name in ALL_VIEWS:
            await wait_for_view(cql, view_name, 1)

        original_descs = {view_name: await describe_view(cql, ks, view_name) for view_name in ALL_VIEWS}

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)
        table_ids = [await manager.get_table_or_view_id(ks, name) for name in ('test', *ALL_VIEWS)]

        logger.info("Marking node for tablets migration and restarting")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Updating the view key of some rows while the node uses tablets")
        update_stmt = cql.prepare(f"UPDATE {ks}.test SET c = ? WHERE pk = ?")
        for k in range(0, num_keys, 10):
            await cql.run_async(update_stmt, [k + num_keys, k])
            expected[k] = k + num_keys
        await verify_views_match_base(cql, ks, expected)

        logger.info("Marking node for downgrade back to vnodes and restarting")
        await manager.api.downgrade_node_to_vnodes(server.ip_addr)
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Finalizing migration (rollback path)")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Verifying that the keyspace schema still uses vnodes")
        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
        assert len(res) == 0, "Expected keyspace to still use vnodes after rollback"

        logger.info("Verifying that the tablet metadata of the base table and the views has been removed")
        await read_barrier(manager.api, server.ip_addr)
        for table_id in table_ids:
            rows = await cql.run_async(f"SELECT * FROM system.tablets WHERE table_id = {table_id}")
            assert len(rows) == 0, f"Expected no tablet metadata for table {table_id} after rollback, got {len(rows)} row(s)"

        logger.info("Verifying that the rollback left the views unchanged")
        for view_name, original_desc in original_descs.items():
            desc = await describe_view(cql, ks, view_name)
            assert desc == original_desc, f"Expected view {view_name} to be unchanged after rollback.\nBefore: {original_desc}\nAfter: {desc}"

        logger.info("Verifying that the views remain built and keep working on vnodes")
        for view_name in ALL_VIEWS:
            rows = await cql.run_async(f"SELECT * FROM system.built_views WHERE keyspace_name = '{ks}' AND view_name = '{view_name}'")
            assert len(rows) == 1, f"Expected view {view_name} to remain built after rollback"
        update_stmt = cql.prepare(f"UPDATE {ks}.test SET c = ? WHERE pk = ?")
        for k in range(5, num_keys, 10):
            await cql.run_async(update_stmt, [k + 2 * num_keys, k])
            expected[k] = k + 2 * num_keys
        await verify_views_match_base(cql, ks, expected)


async def test_migration_with_orphan_view_build_status(manager: ScyllaClusterManager):
    """Verify that finalization removes the build status entries of views that
    no longer exist.

    Before 2026.4, dropping a view of a vnode keyspace left its entries in
    system.view_build_status_v2 for the view builder of every node to remove
    asynchronously, without retrying if the removal failed. An entry is left
    behind for good only if this fails on every node at once, which is almost
    impossible. But once the keyspace uses tablets, such an entry would stop
    the group0 state machine on every node, so finalization removes it just
    in case.
    """
    server, cql = await setup_single_node(manager)
    host_id = await manager.get_host_id(server.server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, c int)")

        # Recreate what an older version could leave behind: an entry of a
        # view that doesn't exist. Current versions remove the entries in the
        # same group0 command that drops the view, so write it directly.
        logger.info("Inserting a build status entry of a dropped view")
        await cql.run_async("INSERT INTO system.view_build_status_v2 (keyspace_name, view_name, host_id, status) "
                            f"VALUES ('{ks}', 'dropped_view', {host_id}, 'SUCCESS')")

        logger.info("Migrating the keyspace to tablets")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)
        await manager.api.upgrade_node_to_tablets(server.ip_addr)
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql([server])
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)

        logger.info("Verifying that finalization removed the entry")
        rows = await cql.run_async("SELECT * FROM system.view_build_status_v2 "
                                   f"WHERE keyspace_name = '{ks}' AND view_name = 'dropped_view'")
        assert len(rows) == 0, f"Expected the build status entry of the dropped view to be removed, got {rows}"

        logger.info("Verifying that group0 still applies commands")
        await cql.run_async(f"CREATE TABLE {ks}.t2 (pk int PRIMARY KEY)", timeout=60)


FAIL_STAGING_INJECTION = "view_update_generator_consume_staging_sstable"


async def create_pending_staging_sstables(manager: ScyllaClusterManager, cql, server: ServerInfo, ks: str, num_keys: int) -> str:
    """Leave pending staging sstables of table `t` on `server`.

    Write rows that `server` fails to apply, then repair the table so that
    `server` gets them as staging sstables, and keep their processing failing.
    Returns a glob that matches the staging sstables of `server`.
    """
    logger.info("Writing rows that the node fails to apply")
    await manager.api.enable_injection(server.ip_addr, "database_apply", one_shot=False,
                                       parameters={"ks_name": ks, "cf_name": "t", "what": "throw"})
    stmt = SimpleStatement(f"INSERT INTO {ks}.t (pk, c) VALUES (%s, %s)", consistency_level=ConsistencyLevel.ONE)
    for k in range(num_keys):
        await cql.run_async(stmt, [k, k])
    await manager.api.disable_injection(server.ip_addr, "database_apply")

    logger.info("Repairing the table while staging processing fails on the node")
    workdir = await manager.server_get_workdir(server.server_id)
    staging_glob = os.path.join(workdir, "data", ks, "t-*", "staging", "*-Data.db")
    await manager.api.enable_injection(server.ip_addr, FAIL_STAGING_INJECTION, one_shot=False)
    await manager.api.repair(server.ip_addr, ks, 't')
    assert glob.glob(staging_glob), "Expected the repair to write staging sstables on the node"
    return staging_glob


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_with_pending_staging_sstables(manager: ScyllaClusterManager):
    """Verify that staging sstables pending on a node survive the resharding
    of its storage upgrade and still produce view updates.

    Steps:
    1. Write rows that one node fails to apply, then repair the table so that the
       node gets them as staging sstables, and keep their processing failing.
    2. Start the migration, and upgrade and restart both nodes.
       - Verify that the staging sstables survive the upgrade.
    3. Let staging processing succeed, before finalizing the migration.
       - Verify that the staging sstables are processed and the view on that
         node has all the rows.
    4. Finalize the migration.
    """
    num_keys = 100

    cfg = {'num_tokens': 16, 'hinted_handoff_enabled': False}
    # One node per rack, so that the keyspace is RF-rack-valid once it uses tablets.
    servers = await manager.servers_add(2, cmdline=['--smp', '2'], config=cfg,
                                        property_file=[{'dc': 'dc1', 'rack': f'rack{i}'} for i in range(2)])
    server, other = servers
    cql, _ = await manager.get_ready_cql(servers)

    async def verify_view_on_node():
        # The other node holds a complete view replica, and a CL=ONE read
        # coordinated by `server` may still be served by it. Stop it, so that
        # the read can only see the view replica on `server`.
        await manager.server_stop_gracefully(other.server_id)
        cql, hosts = await manager.get_ready_cql([server])
        rows = await cql.run_async(SimpleStatement(f"SELECT pk FROM {ks}.mv", consistency_level=ConsistencyLevel.ONE), host=hosts[0])
        assert len(rows) == num_keys, f"Expected {num_keys} rows in the view, got {len(rows)}"
        await manager.server_start(other.server_id)
        await manager.servers_see_each_other(servers)
        await reconnect_driver(manager)
        return (await manager.get_ready_cql(servers))[0]

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, c int)")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT pk, c FROM {ks}.t "
                            "WHERE pk IS NOT NULL AND c IS NOT NULL PRIMARY KEY (pk, c)")
        await wait_for_view(cql, 'mv', 2)

        staging_glob = await create_pending_staging_sstables(manager, cql, server, ks, num_keys)

        logger.info("Starting the migration and upgrading both nodes")
        await manager.api.create_vnode_tablet_migration(other.ip_addr, ks)
        await manager.server_update_config(server.server_id, "error_injections_at_startup", [FAIL_STAGING_INJECTION])
        for s in servers:
            await manager.api.upgrade_node_to_tablets(s.ip_addr)
            await manager.server_restart(s.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)
        assert glob.glob(staging_glob), "Expected the staging sstables to survive the upgrade"

        logger.info("Letting staging processing succeed")
        await manager.server_remove_config_option(server.server_id, "error_injections_at_startup")
        await manager.api.disable_injection(server.ip_addr, FAIL_STAGING_INJECTION)

        async def staging_processed():
            return True if not glob.glob(staging_glob) else None
        await wait_for(staging_processed, time.time() + 60)

        logger.info("Verifying that the view on the node has all the rows")
        cql = await verify_view_on_node()

        logger.info("Finalizing the migration")
        await manager.api.finalize_vnode_tablet_migration(other.ip_addr, ks)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_migration_rollback_with_pending_staging_sstables(manager: ScyllaClusterManager):
    """Verify that staging sstables pending on an upgraded node are handled
    correctly when the migration is rolled back.

    Staging sstables written by a repair before the migration can still be
    pending when a node restarts for its storage upgrade. While the keyspace
    uses vnodes, the node must keep handling them with the node-local view
    update generator, so that rolling back the migration leaves no view
    building tasks that reference a deleted tablet map.

    Steps:
    1. Write rows that one node fails to apply, then repair the table so that the
       node gets them as staging sstables, and keep their processing failing.
    2. Start the migration, and upgrade and restart that node.
    3. Roll back the migration and let staging processing succeed.
       - Verify that the staging sstables are processed and the view on that
         node has all the rows.
       - Verify that no view building tasks exist and view building still
         works, by building a view in a tablet keyspace.
    """
    num_keys = 100

    cfg = {'num_tokens': 16, 'hinted_handoff_enabled': False}
    servers = await manager.servers_add(2, cmdline=['--smp', '2'], config=cfg,
                                        property_file=[{'dc': 'dc1', 'rack': f'rack{i}'} for i in range(2)])
    server, other = servers
    cql, _ = await manager.get_ready_cql(servers)

    async def view_building_tasks():
        return await cql.run_async("SELECT id, base_id FROM system.view_building_tasks")

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, c int)")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT pk, c FROM {ks}.t "
                            "WHERE pk IS NOT NULL AND c IS NOT NULL PRIMARY KEY (pk, c)")
        await wait_for_view(cql, 'mv', 2)

        staging_glob = await create_pending_staging_sstables(manager, cql, server, ks, num_keys)

        logger.info("Starting the migration and upgrading the node")
        await manager.api.create_vnode_tablet_migration(other.ip_addr, ks)
        await manager.server_update_config(server.server_id, "error_injections_at_startup", [FAIL_STAGING_INJECTION])
        await manager.api.upgrade_node_to_tablets(server.ip_addr)
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        assert glob.glob(staging_glob), "Expected the staging sstables to survive the upgrade"

        logger.info("Rolling back the migration")
        await manager.api.downgrade_node_to_vnodes(server.ip_addr)
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        await manager.api.finalize_vnode_tablet_migration(other.ip_addr, ks)

        logger.info("Letting staging processing succeed")
        await manager.server_remove_config_option(server.server_id, "error_injections_at_startup")
        await manager.api.disable_injection(server.ip_addr, FAIL_STAGING_INJECTION)

        async def staging_processed():
            return True if not glob.glob(staging_glob) else None
        await wait_for(staging_processed, time.time() + 60)

        logger.info("Verifying that the view on the node has all the rows")
        await manager.server_stop_gracefully(other.server_id)
        cql, hosts = await manager.get_ready_cql([server])
        rows = await cql.run_async(SimpleStatement(f"SELECT pk FROM {ks}.mv", consistency_level=ConsistencyLevel.ONE), host=hosts[0])
        assert len(rows) == num_keys, f"Expected {num_keys} rows in the view, got {len(rows)}"
        await manager.server_start(other.server_id)
        await manager.servers_see_each_other(servers)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Verifying that no view building tasks are left and view building still works")
        tasks = await view_building_tasks()
        assert len(tasks) == 0, f"Expected no view building tasks after the rollback, got {len(tasks)}"
        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}") as tablets_ks:
            await cql.run_async(f"CREATE TABLE {tablets_ks}.t (pk int PRIMARY KEY, c int)")
            await cql.run_async(f"CREATE MATERIALIZED VIEW {tablets_ks}.mv_tablets AS SELECT pk, c FROM {tablets_ks}.t "
                                "WHERE pk IS NOT NULL AND c IS NOT NULL PRIMARY KEY (pk, c)")
            await wait_for_view(cql, 'mv_tablets', 2, timeout=60)


async def verify_view_rows_on_rf_nodes(cql, hosts, ks: str, expected: dict[int, int], rf: int, timeout: float = 60):
    """Verify that each row of the views keyed by c is eventually stored on
    exactly `rf` nodes.

    Reads the local data of each node with SELECT FROM MUTATION_FRAGMENTS():
    QUORUM reads would merge the replicas and repair a row missing on one of
    them, and a CL=ONE read may still be served by another replica. If two
    base replicas paired with the same view replica, a view row would be
    stored on fewer than `rf` nodes.
    """
    want = {(c, pk) for pk, c in expected.items()}
    deadline = time.time() + timeout
    for view in NON_COLOCATED_VIEWS:
        while True:
            per_node = await asyncio.gather(*(cql.run_async(
                    f"SELECT c, pk, mutation_fragment_kind FROM MUTATION_FRAGMENTS({ks}.{view})", host=h) for h in hosts))
            counts = Counter(row for rows in per_node
                             for row in {(r.c, r.pk) for r in rows if r.mutation_fragment_kind == 'clustering row'})
            wrong = sorted(row for row in want if counts[row] != rf)
            if not wrong:
                break
            assert time.time() < deadline, \
                f"{view}: {len(wrong)} rows not stored on {rf} nodes, e.g. {[(row, counts[row]) for row in wrong[:5]]}"
            await asyncio.sleep(1)


async def test_migration_with_views_under_writes(manager: ScyllaClusterManager):
    """Verify base-view pairing while a keyspace with views migrates from
    vnodes to tablets, i.e. while some nodes use tablets and others vnodes.

    There are two pairing schemes: vnode-based pairing, which pairs base and
    view replicas by their position in the replica lists, and tablet-based
    pairing, which pairs them by rack. All nodes are expected to stick with
    vnode-based pairing until finalization, including the nodes whose tables
    already use tablets. Otherwise, a node pairing by rack and a node pairing
    by position could pick the same view replica, which would get the update
    twice while the other view replica never gets it.

    The test has been designed so that the two schemes pick different view
    replicas for some rows, and so that it can tell when that happens:
    - The views mv_by_c and idx_c are partitioned by c, so the replicas of a
      view row are determined by the token of c, while the replicas of its
      base row are determined by the token of pk. The test writes rows with
      c = pk + 1000000, so that the two tokens differ, and so may their
      replicas. With c = pk, every view row would live on the same nodes as
      its base row.
    - RF must be greater than 1, so that a row has several base and view
      replicas to pair, and lower than the number of nodes, so that the
      base and view replicas of a row can be disjoint: a base
      replica that is also a view replica pairs with itself (self-pairing) in
      both schemes. The test uses RF=2 on 4 nodes, in 2 racks so that each rack
      holds one replica of every row, as tablet keyspaces require. It
      checks that some base rows and their view rows indeed have disjoint
      replicas.
    - A wrong pairing causes a view row to appear on fewer than RF nodes.
      To detect that, the test reads the local mutation fragments of each node
      and counts on how many nodes each view row is stored.
    Co-located views always use self-pairing but they are included in this test
    for completeness.

    The test stops writing before finalizing the migration: nodes switch
    from vnode-based to tablet-based pairing one by one but not atomically, so
    any view may miss view replicas while the nodes disagree. The user is
    expected to reconcile those inconsistencies with a post-migration repair.

    Steps:
    1. Create a vnode keyspace (RF=2, 2 nodes in each of 2 racks) with a
       table and views of both kinds; insert data at CL=ALL.
    2. Start the migration.
       - Precondition: Verify that some base rows and their view rows have
         disjoint replicas.
    3. Upgrade and restart each node in turn, and write new rows at
       CL=QUORUM after each restart.
       - Verify that each row of the views keyed by c is stored on RF
         nodes, and that the views match the base table.
    4. Finalize the migration.
       - Verify the views match the base table.
    """
    num_racks = 2
    nodes_per_rack = 2
    rf = num_racks
    num_keys = 500
    # Gives each row a view key c that differs from its base key pk.
    c_offset = 1_000_000

    cfg = {'num_tokens': 16}
    racks = [{'dc': 'dc1', 'rack': f'rack{i % num_racks}'} for i in range(num_racks * nodes_per_rack)]
    servers = await manager.servers_add(len(racks), cmdline=['--smp', '2'], config=cfg, property_file=racks)
    cql, _ = await manager.get_ready_cql(servers)

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} AND tablets = {{'enabled': false}}") as ks:
        await create_table_with_views(cql, ks)

        logger.info("Populating the base table")
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert_stmt, [k, k + c_offset]) for k in range(num_keys)))
        expected = {k: k + c_offset for k in range(num_keys)}

        for view_name in ALL_VIEWS:
            await wait_for_view(cql, view_name, len(servers))
        await verify_views_match_base(cql, ks, expected)

        logger.info("Starting vnodes-to-tablets migration (creating tablet maps)")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)

        # Look up the replicas in the tablet maps.
        # The migration copies the tablet maps from vnodes, so the tablet
        # replicas are also the replicas the vnodes use.
        logger.info("Checking the test's precondition: some base rows and their view rows have disjoint replicas")
        disjoint = 0
        for k in range(0, num_keys, 10):
            base_token = (await cql.run_async(f"SELECT token(pk) FROM {ks}.test WHERE pk = {k}"))[0][0]
            view_token = (await cql.run_async(f"SELECT token(c) FROM {ks}.mv_by_c WHERE c = {expected[k]}"))[0][0]
            base_hosts = {h for h, _ in await get_tablet_replicas(manager, servers[0], ks, 'test', base_token)}
            view_hosts = {h for h, _ in await get_tablet_replicas(manager, servers[0], ks, 'mv_by_c', view_token)}
            disjoint += base_hosts.isdisjoint(view_hosts)
        assert disjoint > 0, \
            "Test setup error: every sampled view row shares a replica with its base row, " \
            "so the pairing schemes can't disagree; fix the test"

        for s in servers:
            logger.info(f"Upgrading node {s.server_id} to tablets and restarting it")
            await manager.api.upgrade_node_to_tablets(s.ip_addr)
            await manager.server_restart(s.server_id)
            cql = await reconnect_driver(manager)
            cql, hosts = await manager.get_ready_cql(servers)

            # Write while some nodes use tablets and others still use vnodes.
            logger.info(f"Writing {num_keys} new rows after restarting node {s.server_id}")
            insert_stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.QUORUM
            new_keys = range(len(expected), len(expected) + num_keys)
            await asyncio.gather(*(cql.run_async(insert_stmt, [k, k + c_offset]) for k in new_keys))
            expected.update({k: k + c_offset for k in new_keys})

            logger.info(f"Verifying that the views match the base table after restarting node {s.server_id}")
            # Check the replicas first: the QUORUM reads of
            # verify_views_match_base() may repair them.
            await verify_view_rows_on_rf_nodes(cql, hosts, ks, expected, rf)
            await verify_views_match_base(cql, ks, expected)

        logger.info("Finalizing the migration")
        await manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks)
        # Any node may coordinate the queries below, so wait for all of them
        # to apply the finalization.
        for s in servers:
            await read_barrier(manager.api, s.ip_addr)

        res = await cql.run_async(f"SELECT * FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
        assert len(res) == 1 and res[0].initial_tablets is not None, \
            "keyspace is still using vnodes after migration finalization"
        await verify_views_match_base(cql, ks, expected)


async def test_replace_during_migration_with_a_tablets_keyspace(manager: ScyllaClusterManager):
    """Replace a node mid-migration while a regular tablets keyspace has replicas on it.

    The replacement waits until the replaced node's tablet replicas are rebuilt
    elsewhere. The nodes which still keep the migrating table in vnodes storage
    report no tablet sizes for it, and the load balancer must not count that
    against them when it drains the replaced node.
    """
    num_shards = 2
    cfg = {'num_tokens': 16}
    cmdline = ['--smp', str(num_shards)]
    property_file = [{"dc": "dc1", "rack": f"rack{i}"} for i in range(1, 4)]
    servers = await manager.servers_add(3, cmdline=cmdline, config=cfg, property_file=property_file)
    cql, _ = await manager.get_ready_cql(servers)

    async with new_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} "
            "AND tablets = {'enabled': true}") as tablets_ks, \
               new_migrating_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} "
            "AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {tablets_ks}.t (pk int PRIMARY KEY, c int)")
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        await asyncio.gather(*(cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})") for k in range(100)))

        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)
        for s in servers[:2]:
            await manager.api.upgrade_node_to_tablets(s.ip_addr)
            await manager.server_restart(s.server_id)

        replaced_server = servers[0]
        replaced_host_id = await manager.get_host_id(replaced_server.server_id)
        await manager.server_stop(replaced_server.server_id, convict=True)

        logger.info("Replacing a node which holds replicas of the tablets keyspace")
        replace_cfg = ReplaceConfig(replaced_id=replaced_server.server_id, reuse_ip_addr=False, use_host_id=True)
        new_server = await manager.server_add(replace_cfg, cmdline=cmdline,
                                              property_file=replaced_server.property_file(), config=cfg)

        await reconnect_driver(manager)
        await manager.get_ready_cql(servers[1:] + [new_server])
        # The replacement only completes once the replaced node's tablet replicas are rebuilt.
        replicas = await get_all_tablet_replicas(manager, new_server, tablets_ks, "t")
        assert replicas and all(host != replaced_host_id for r in replicas for host, _ in r.replicas), \
            f"tablets of {tablets_ks}.t still have replicas on the replaced node: {replicas}"


async def assert_no_tablet_map(cql, server: ServerInfo, table_id, what: str):
    host = cql.cluster.metadata.get_host(server.ip_addr)
    rows = await cql.run_async(f"SELECT table_id FROM system.tablets WHERE table_id = {table_id}", host=host)
    assert not rows, f"The tablet map of {what} outlived it"


@pytest.mark.parametrize("rollback", [
    pytest.param(False, id="forward"),
    pytest.param(True, id="rollback"),
])
async def test_drop_table_during_migration(manager: ScyllaClusterManager, rollback: bool):
    """SCYLLADB-1098: a table dropped mid-migration takes its tablet map along.

    One table is dropped while the node still runs the keyspace on vnodes, the other
    once it runs it on tablets. Neither map may survive in system.tablets, where it
    would outlive the migration, and the keyspace must still finalize either way. The
    snapshots DROP takes must outlive it too: each dropped table is restored from its
    snapshot once the keyspace has switched.

    Steps:
    1. Start a single node, create a vnode keyspace with three tables, populate them.
    2. Start the migration; drop `early`.
    3. Upgrade the node and restart it onto tablets; drop `late`.
    4. Check that neither map is left, and that the last table cannot be dropped.
    5. Finalize forward, or downgrade and restart the node and roll back; check the
       data survived.
    6. Restore both dropped tables from the snapshots DROP took, with load-and-stream,
       and check their data.
    """
    num_keys = 100

    # auto_snapshot is off in the test config: on, a DROP snapshots the table first.
    servers = await manager.servers_add(1, cmdline=['--smp', '2'], config={'num_tokens': 8, 'auto_snapshot': True})
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
        for table in ("test", "early", "late"):
            await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int PRIMARY KEY, c int)")
            stmt = cql.prepare(f"INSERT INTO {ks}.{table} (pk, c) VALUES (?, ?)")
            await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))
        dropped = {table: await manager.get_table_id(ks, table) for table in ("early", "late")}

        logger.info("Starting the migration and dropping a table while the node is on vnodes")
        await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)
        await cql.run_async(f"DROP TABLE {ks}.early")

        logger.info("Upgrading the node and dropping a table once it is on tablets")
        await manager.api.upgrade_node_to_tablets(server.ip_addr)
        await manager.server_restart(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        await cql.run_async(f"DROP TABLE {ks}.late")
        await read_barrier(manager.api, server.ip_addr)

        for table, table_id in dropped.items():
            await assert_no_tablet_map(cql, server, table_id, f"{ks}.{table}")

        logger.info("Verifying the last table cannot be dropped")
        with pytest.raises(InvalidRequest, match="last table"):
            await cql.run_async(f"DROP TABLE {ks}.test")

        if rollback:
            logger.info("Downgrading the node and restarting it back onto vnodes")
            await manager.api.downgrade_node_to_vnodes(server.ip_addr)
            await manager.server_restart(server.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)

        logger.info("Finalizing the migration")
        await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)
        await read_barrier(manager.api, server.ip_addr)
        await verify_migration_status(manager, server, ks,
            expected_status='vnodes' if rollback else 'tablets',
            expected_node_statuses={})
        await verify_data_integrity(cql, ks, "test", num_keys)

        logger.info("Restoring the dropped tables from the snapshots DROP took")
        workdir = await manager.server_get_workdir(server.server_id)
        for table, table_id in dropped.items():
            old_dir = os.path.join(workdir, "data", ks, f"{table}-{table_id.hex}")
            snapshots = glob.glob(os.path.join(old_dir, "snapshots", "pre-drop-*"))
            assert len(snapshots) == 1, f"expected one pre-drop snapshot of {ks}.{table}, found {snapshots}"
            await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int PRIMARY KEY, c int)")
            new_dirs = [d for d in glob.glob(os.path.join(workdir, "data", ks, f"{table}-*")) if d != old_dir]
            assert len(new_dirs) == 1, f"expected one directory of the recreated {ks}.{table}, found {new_dirs}"
            upload_dir = os.path.join(new_dirs[0], "upload")
            os.makedirs(upload_dir, exist_ok=True)
            for item in os.listdir(snapshots[0]):
                if item not in ("manifest.json", "schema.cql"):
                    shutil.copy2(os.path.join(snapshots[0], item), os.path.join(upload_dir, item))
            await manager.api.load_new_sstables(server.ip_addr, ks, table, load_and_stream=True)
            await verify_data_integrity(cql, ks, table, num_keys)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_truncate_during_migration(manager: ScyllaClusterManager):
    """SCYLLADB-1098: TRUNCATE mid-migration empties the table on nodes of both flavours.

    A migrating table is truncated as a topology operation, on every replica,
    whichever ERM flavour each node holds the table on, and in order with the
    migration's finalization. The truncation has to survive
    each node's next restart - a reshard onto tablets for the one still on vnodes -
    which replays the commitlog against the truncation record. The nodes are killed
    rather than stopped: a clean shutdown discards the commitlog, which would leave
    the record untested. A second table is dropped in the same mixed state, so that a
    drop is applied by a node on vnodes and one on tablets together.

    Steps:
    1. Start 2 nodes, create a vnode keyspace with RF=2, populate two tables and flush.
    2. Start the migration; upgrade and restart node 1 onto tablets.
    3. Drop the second table; its tablet map must be gone.
    4. Write more rows, left unflushed, and TRUNCATE the table.
    5. The table must read empty through both nodes.
    6. Upgrade node 2, kill and start both nodes; the table must still be empty.
    7. TRUNCATE again, held on node 2, and finalize meanwhile: the finalization must
       wait for the truncate. The table must still be empty, and take new writes.
    """
    num_keys = 100

    # One node per rack: the migration requires the keyspace (RF=2) to be RF-rack-valid.
    # auto_snapshot is off in the test config: on, TRUNCATE and DROP snapshot the table first.
    servers = [await manager.server_add(cmdline=['--smp', '2'], config={'num_tokens': 8, 'auto_snapshot': True},
                                        property_file={"dc": "dc1", "rack": f"rack{i}"})
               for i in range(1, 3)]
    cql, _ = await manager.get_ready_cql(servers)

    async def assert_empty(ks):
        for server in servers:
            host = cql.cluster.metadata.get_host(server.ip_addr)
            stmt = SimpleStatement(f"SELECT pk FROM {ks}.test", consistency_level=ConsistencyLevel.ALL)
            rows = list(await cql.run_async(stmt, host=host))
            assert not rows, f"{ks}.test read {len(rows)} row(s) through {server.server_id} after TRUNCATE"

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'enabled': false}") as ks:
        for table in ("test", "dropped"):
            await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int PRIMARY KEY, c int)")
            stmt = cql.prepare(f"INSERT INTO {ks}.{table} (pk, c) VALUES (?, ?)")
            await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))
            for server in servers:
                await manager.api.keyspace_flush(server.ip_addr, ks, table)
        dropped_id = await manager.get_table_id(ks, "dropped")

        logger.info("Starting the migration; moving only node 1 onto tablets")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, ks)
        await manager.api.upgrade_node_to_tablets(servers[0].ip_addr)
        await manager.server_restart(servers[0].server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)

        logger.info("Dropping a table while the nodes disagree on the flavour")
        await cql.run_async(f"DROP TABLE {ks}.dropped")
        await read_barrier(manager.api, servers[1].ip_addr)
        await assert_no_tablet_map(cql, servers[1], dropped_id, f"{ks}.dropped")

        logger.info("Writing unflushed rows, then truncating while the nodes disagree on the flavour")
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys, 2 * num_keys)))
        await cql.run_async(f"TRUNCATE {ks}.test")
        await assert_empty(ks)

        logger.info("Upgrading node 2, then killing and starting both nodes")
        await manager.api.upgrade_node_to_tablets(servers[1].ip_addr)
        for server in servers:
            await manager.server_stop(server.server_id, convict=True)
            await manager.server_start(server.server_id)
            await reconnect_driver(manager)
            cql, _ = await manager.get_ready_cql(servers)
        await assert_empty(ks)

        logger.info("Holding a TRUNCATE on node 2 and finalizing meanwhile: the finalization has to wait")
        coordinator = await get_coordinator_host(manager)
        log = await manager.server_open_log(coordinator.server_id)
        mark = await log.mark()
        pause = "truncate_compaction_disabled_wait"
        await manager.api.enable_injection(servers[1].ip_addr, pause, one_shot=True)
        truncate = cql.run_async(f"TRUNCATE {ks}.test")
        await manager.api.wait_for_injection_enter(servers[1].ip_addr, pause)
        finalize = asyncio.create_task(manager.api.finalize_vnode_tablet_migration(servers[0].ip_addr, ks))
        await asyncio.sleep(2)
        assert not finalize.done(), "the finalization completed while a TRUNCATE was still running"
        status = await manager.api.get_vnode_tablet_migration_status(servers[0].ip_addr, ks)
        assert status['status'] == 'migrating_to_tablets', \
            f"the keyspace switched while a TRUNCATE was still running: '{status['status']}'"
        await manager.api.message_injection(servers[1].ip_addr, pause)
        await truncate
        await finalize
        truncated, _ = await log.wait_for("updating topology state: Clear truncate session", from_mark=mark)
        await log.wait_for("Finalizing migration for keyspace", from_mark=truncated)
        for server in servers:
            await read_barrier(manager.api, server.ip_addr)
        await assert_empty(ks)

        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c) VALUES (?, ?)")
        await asyncio.gather(*(cql.run_async(stmt, [k, k]) for k in range(num_keys)))
        await verify_data_integrity(cql, ks, "test", num_keys)


#####################################
# Tests for Backup and Restore
#####################################

# RF must equal the number of racks for the migrated keyspace to be RF-rack-valid.
# RF-rack-validity is a requirement for the migration.
BACKUP_TOPOLOGY = topo(rf=2, nodes=2, racks=2, dcs=1)
BACKUP_NUM_KEYS = 50


async def create_backup_cluster(manager: ScyllaClusterManager, object_storage: Storage, extra_cmdline: list[str] = []):
    """Start a vnode-based cluster suitable for a migration followed by backup and restore."""
    servers, _ = await create_cluster(BACKUP_TOPOLOGY, manager, logger, object_storage,
                                      extra_config={'num_tokens': 16, 'tablet_load_stats_refresh_interval_in_seconds': 1},
                                      # More than one shard so that the storage upgrade reshards for real
                                      extra_cmdline=['--smp', '2'] + extra_cmdline)
    return servers


async def create_vnode_table(cql, ks: str, table: str, num_keys: int):
    await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int PRIMARY KEY, c int)")
    insert_stmt = cql.prepare(f"INSERT INTO {ks}.{table} (pk, c) VALUES (?, ?)")
    insert_stmt.consistency_level = ConsistencyLevel.ALL
    await asyncio.gather(*(cql.run_async(insert_stmt, [k, k]) for k in range(num_keys)))


async def truncate_table(cql, ks: str, table: str):
    logger.info(f"Truncating {ks}.{table}")
    await cql.run_async(f"TRUNCATE {ks}.{table}")
    assert not await cql.run_async(f"SELECT pk FROM {ks}.{table}"), f"{ks}.{table} is not empty after truncation"


async def check_table_replicas(cql, servers: list[ServerInfo], ks: str, table: str, num_keys: int):
    """Check that every node holds every row of the table locally.

    Assumes that the replication factor equals the number of nodes. A regular
    SELECT would not do: the coordinator may serve it from any replica, so it
    says nothing about the data on the node it was sent to.
    """
    expected = set(range(num_keys))
    for s in servers:
        host = await wait_for_cql_and_get_hosts(cql, [s], time.time() + 30)
        rows = await cql.run_async(f"SELECT pk FROM MUTATION_FRAGMENTS({ks}.{table})", host=host[0])
        actual = {r.pk for r in rows}
        assert actual == expected, \
            f"Node {s.server_id} does not hold every row of {ks}.{table} locally: missing {sorted(expected - actual)}, extra {sorted(actual - expected)}"


async def check_snapshot_manifests(manager: ScyllaClusterManager, servers: list[ServerInfo],
                                   ks: str, snap_name: str, expected_tablets_type: str, expected_tablet_count: int):
    """Check the manifest every node wrote for a snapshot.

    `tablets_type` is the only field telling vnodes from tablets: it is "none"
    for a vnode table and the tablet layout ("arbitrary" or "powof2") otherwise.
    `tablet_count` is the tablet count of the table, or 0 for a vnode table.
    """
    for s in servers:
        workdir = await manager.server_get_workdir(s.server_id)
        cf_dir = os.listdir(f'{workdir}/data/{ks}')[0]
        with open(f'{workdir}/data/{ks}/{cf_dir}/snapshots/{snap_name}/manifest.json') as f:
            manifest = json.load(f)['table']
        assert manifest['tablets_type'] == expected_tablets_type, \
            f"Node {s.server_id}: expected tablets_type '{expected_tablets_type}' in the manifest of snapshot {snap_name}, got '{manifest['tablets_type']}'"
        assert manifest['tablet_count'] == expected_tablet_count, \
            f"Node {s.server_id}: expected tablet_count {expected_tablet_count} in the manifest of snapshot {snap_name}, got {manifest['tablet_count']}"


async def test_backup_restore_after_migration(manager: ScyllaClusterManager, object_storage: Storage):
    """Verify that a keyspace migrated to tablets can be backed up and restored.

    Once the migration has been finalized and the tablet layout has converged
    to a power of two, the keyspace should be indistinguishable from a
    natively-created tablets keyspace as far as backup and restore are concerned.
    This test checks this against both backup and restore APIs:

    * per-node snapshot + per-node backup from every node, then restored back
      into the truncated table twice: with the tablet-aware restore API and
      with the load-and-stream API;
    * cluster snapshot + cluster backup (requires a power-of-two tablet layout),
      then restored back into the truncated table with the tablet-aware
      restore API.

    The table is restored in place, so that the restore target is the migrated
    table itself; restoring into a natively-created tablets table is already
    covered by test_restore_tablets and test_restore_with_streaming_scopes in
    test/cluster/object_store/test_backup.py.

    Each restore is checked for contents and replica placement.
    """
    servers = await create_backup_cluster(manager, object_storage)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {BACKUP_TOPOLOGY.rf}}} AND tablets = {{'enabled': false}}") as src_ks:
        await create_vnode_table(cql, src_ks, 'test', BACKUP_NUM_KEYS)

        cql = await migrate_keyspace_to_tablets(manager, servers, src_ks, ['test'])
        await verify_data_integrity(cql, src_ks, 'test', BACKUP_NUM_KEYS)
        tablet_count = await get_tablet_count(manager, servers[0], src_ks, 'test')

        logger.info("Taking a per-node snapshot")
        snap_name, sstables = await take_snapshot(src_ks, servers, manager, logger)
        await check_snapshot_manifests(manager, servers, src_ks, snap_name, 'powof2', tablet_count)

        logger.info("Backing up per-node snapshots to object storage")
        prefix = f'restore-prefix/{snap_name}'
        await asyncio.gather(*(do_backup(server, snap_name, f'{prefix}/{server.server_id}', src_ks, 'test', object_storage, manager, logger) for server in servers))

        logger.info("Taking a cluster snapshot")
        cluster_snap_name = unique_name('csnap_')
        await manager.api.take_cluster_snapshot(servers[0].ip_addr, src_ks, tag=cluster_snap_name, tables=['test'])
        await check_snapshot_manifests(manager, servers, src_ks, cluster_snap_name, 'powof2', tablet_count)
        # The cluster snapshot also records the tablet layout in its catalog in
        # system_distributed, under the committed attempt's name, "{tag}/{attempt}".
        attempts = await cql.run_async(f"SELECT attempt, committed FROM system_distributed.snapshot_attempts WHERE tag = '{cluster_snap_name}'")
        committed = [r.attempt for r in attempts if r.committed]
        assert len(committed) == 1, f"Expected one committed attempt for {cluster_snap_name}, got {committed}"
        rows_name = f'{cluster_snap_name}/{committed[0]}'
        rows = await cql.run_async(f"SELECT tablet_layout FROM system_distributed.snapshot_tables WHERE snapshot_name = '{rows_name}' AND keyspace_name = '{src_ks}' AND table_name = 'test'")
        assert len(rows) == 1, f"Expected one snapshot_tables row for {rows_name}, got {len(rows)}"
        assert rows[0].tablet_layout == 'powof2', f"Expected tablet_layout 'powof2' in system_distributed.snapshot_tables, got '{rows[0].tablet_layout}'"

        logger.info("Running a cluster backup of the cluster snapshot")
        manifest = await run_cluster_backup(object_storage, f'cluster/{cluster_snap_name}', manager, cluster_snap_name, src_ks, 'test', servers)
        tablets_type = manifest['table']['tablets_type']
        assert tablets_type == 'powof2', f"Expected tablets_type 'powof2' in the cluster backup manifest, got '{tablets_type}'"

        await truncate_table(cql, src_ks, 'test')

        logger.info(f"Restoring the per-node backup into {src_ks}.test with the tablet-aware API")
        # The table already has the tablet count recorded in the manifests, so the
        # tablet count the restore pins it to changes nothing and no resize follows.
        locations = [{
            "datacenter": servers[0].datacenter,
            "endpoint": object_storage.address,
            "bucket": object_storage.bucket_name,
            "prefix": prefix,
            "manifests": [f'{s.server_id}/manifest.json' for s in servers],
        }]
        tid = await manager.api.restore_tablets_multidc(servers[0].ip_addr, src_ks, 'test', snap_name, locations)
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert status is not None and status['state'] == 'done', f"Tablet-aware restore failed: {status}"
        assert status['progress_total'] > 0
        assert status['progress_completed'] == status['progress_total']
        await verify_data_integrity(cql, src_ks, 'test', BACKUP_NUM_KEYS)
        await check_table_replicas(cql, servers, src_ks, 'test', BACKUP_NUM_KEYS)

        await truncate_table(cql, src_ks, 'test')

        logger.info(f"Restoring the per-node backup into {src_ks}.test with the load-and-stream API")
        await asyncio.gather(*(do_restore_server(manager, logger, src_ks, 'test', s, sstables[s], None, False, f'{prefix}/{s.server_id}', object_storage) for s in servers))
        await verify_data_integrity(cql, src_ks, 'test', BACKUP_NUM_KEYS)
        await check_table_replicas(cql, servers, src_ks, 'test', BACKUP_NUM_KEYS)

        await truncate_table(cql, src_ks, 'test')

        logger.info(f"Restoring the cluster backup into {src_ks}.test with the tablet-aware API")
        cluster_manifest = f'cluster/{cluster_snap_name}/snapshots/{src_ks}/test/{cluster_snap_name}/manifest.json'
        tid = await manager.api.restore_tablets(servers[0].ip_addr, src_ks, 'test', cluster_snap_name, servers[0].datacenter,
                                                object_storage.address, object_storage.bucket_name, [cluster_manifest])
        status = await manager.api.wait_task(servers[0].ip_addr, tid)
        assert status is not None and status['state'] == 'done', f"Tablet-aware restore of the cluster backup failed: {status}"
        assert status['progress_total'] > 0
        assert status['progress_completed'] == status['progress_total']
        await verify_data_integrity(cql, src_ks, 'test', BACKUP_NUM_KEYS)
        await check_table_replicas(cql, servers, src_ks, 'test', BACKUP_NUM_KEYS)


async def test_restore_pre_migration_backup_after_migration(manager: ScyllaClusterManager, object_storage: Storage):
    """Verify that a backup taken before the migration can be restored into the
    migrated keyspace with the load-and-stream API.

    The backup is restored into the migrated table itself; restoring a
    vnodes-based backup into a natively-created tablets table is already covered
    by test_restore_into_renamed_target[vnodes_to_tablets] in
    test/cluster/object_store/test_backup.py.
    """
    servers = await create_backup_cluster(manager, object_storage)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {BACKUP_TOPOLOGY.rf}}} AND tablets = {{'enabled': false}}") as ks:
        await create_vnode_table(cql, ks, 'test', BACKUP_NUM_KEYS)

        logger.info("Taking a per-node snapshot and backing it up from every node before the migration")
        snap_name, sstables = await take_snapshot(ks, servers, manager, logger)
        prefix = f'pre-migration/{snap_name}'
        await asyncio.gather(*(do_backup(s, snap_name, f'{prefix}/{s.server_id}', ks, 'test', object_storage, manager, logger) for s in servers))

        cql = await migrate_keyspace_to_tablets(manager, servers, ks, ['test'])
        await verify_data_integrity(cql, ks, 'test', BACKUP_NUM_KEYS)

        await truncate_table(cql, ks, 'test')

        logger.info("Restoring the pre-migration backup into the migrated table with the load-and-stream API")
        await asyncio.gather(*(do_restore_server(manager, logger, ks, 'test', s, sstables[s], None, False, f'{prefix}/{s.server_id}', object_storage) for s in servers))
        await verify_data_integrity(cql, ks, 'test', BACKUP_NUM_KEYS)
        await check_table_replicas(cql, servers, ks, 'test', BACKUP_NUM_KEYS)


# The tablet-aware restore rejects a manifest whose tablet count is not a power of
# two with on_internal_error(), although the manifest is user input. The test
# harness starts nodes with --abort-on-internal-error, which would crash the
# coordinator; production defaults to throwing instead, and that is the behavior
# the tests below pin, so they turn the abort off.
NO_ABORT_ON_INTERNAL_ERROR = ['--abort-on-internal-error', '0']


async def test_backup_during_migration(manager: ScyllaClusterManager, object_storage: Storage):
    """Take a backup mid-migration and restore it after the migration.

    Backups during a migration are not officially supported, but nothing in the
    code prevents them. This test captures what happens if they are taken anyway.

    With one node upgraded to tablets and one still on vnodes:

    * a per-node snapshot succeeds on every node, but the manifests disagree:
      the upgraded node describes a tablets table with the not yet converged
      layout, the other node a vnodes table;
    * a cluster snapshot is rejected, because the keyspace schema still says
      vnodes until the migration is finalized.

    Once the migration is over, restoring the mid-migration backup:

    * fails with the tablet-aware API while parsing the manifests: neither
      tablet count is a power of two (the tablets one is not converged, the
      vnodes one is 0), and they disagree with each other; which check fails
      first depends on the parsing order;
    * succeeds with the load-and-stream API, since it does not read the
      manifests.
    """
    servers = await create_backup_cluster(manager, object_storage, NO_ABORT_ON_INTERNAL_ERROR)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {BACKUP_TOPOLOGY.rf}}} AND tablets = {{'enabled': false}}") as src_ks:
        await create_vnode_table(cql, src_ks, 'test', BACKUP_NUM_KEYS)

        logger.info(f"Starting vnodes-to-tablets migration of keyspace '{src_ks}'")
        await manager.api.create_vnode_tablet_migration(servers[0].ip_addr, src_ks)
        upgraded, not_upgraded = servers[0], servers[1]
        cql = await upgrade_node_storage_to_tablets(manager, servers, upgraded)
        tablet_count = await get_tablet_count(manager, servers[0], src_ks, 'test')

        logger.info("Taking a per-node snapshot with one node upgraded to tablets")
        snap_name, sstables = await take_snapshot(src_ks, servers, manager, logger)
        await check_snapshot_manifests(manager, [upgraded], src_ks, snap_name, 'arbitrary', tablet_count)
        await check_snapshot_manifests(manager, [not_upgraded], src_ks, snap_name, 'none', 0)

        logger.info("Backing up the per-node snapshots to object storage")
        prefix = f'mid-migration/{snap_name}'
        await asyncio.gather(*(do_backup(s, snap_name, f'{prefix}/{s.server_id}', src_ks, 'test', object_storage, manager, logger) for s in servers))

        logger.info("Checking that a cluster snapshot is rejected during the migration")
        # storage_proxy::snapshot_keyspace() checks the keyspace schema, which switches
        # to tablets only at migration finalization.
        for s in servers:
            with pytest.raises(HTTPError, match=f"Keyspace {src_ks} does not use tablets"):
                await manager.api.take_cluster_snapshot(s.ip_addr, src_ks, tag=unique_name('csnap_'), tables=['test'])

        cql = await upgrade_node_storage_to_tablets(manager, servers, not_upgraded)
        await finalize_keyspace_migration(manager, servers[0], src_ks, ['test'])
        await verify_data_integrity(cql, src_ks, 'test', BACKUP_NUM_KEYS)

        async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {BACKUP_TOPOLOGY.rf}}}") as dst_ks:
            await cql.run_async(f"CREATE TABLE {dst_ks}.test_ta (pk int PRIMARY KEY, c int)")
            await cql.run_async(f"CREATE TABLE {dst_ks}.test_ls (pk int PRIMARY KEY, c int)")

            logger.info(f"Checking that the tablet-aware API rejects the mid-migration backup")
            locations = [{
                "datacenter": servers[0].datacenter,
                "endpoint": object_storage.address,
                "bucket": object_storage.bucket_name,
                "prefix": prefix,
                "manifests": [f'{s.server_id}/manifest.json' for s in servers],
            }]
            # The manifests are parsed concurrently, so either of the two may fail the
            # power-of-two check first, or the second one may fail the consistency check.
            with pytest.raises(HTTPError, match=r"Invalid tablet_count \d+ in manifest .* expected a power of 2"
                                                "|Inconsistent tablet_count values in manifest") as excinfo:
                await manager.api.restore_tablets_multidc(servers[0].ip_addr, dst_ks, 'test_ta', snap_name, locations)
            logger.info(f"Tablet-aware restore of the mid-migration backup failed with: {excinfo.value}")
            assert not await cql.run_async(f"SELECT pk FROM {dst_ks}.test_ta"), f"{dst_ks}.test_ta is not empty after the rejected restore"

            logger.info(f"Restoring the mid-migration backup into {dst_ks}.test_ls with the load-and-stream API")
            await asyncio.gather(*(do_restore_server(manager, logger, dst_ks, 'test_ls', s, sstables[s], None, False, f'{prefix}/{s.server_id}', object_storage) for s in servers))
            await verify_data_integrity(cql, dst_ks, 'test_ls', BACKUP_NUM_KEYS)
            await check_table_replicas(cql, servers, dst_ks, 'test_ls', BACKUP_NUM_KEYS)


async def test_backup_during_pow2_convergence(manager: ScyllaClusterManager, object_storage: Storage):
    """Take a backup while converging to pow2, check that it cannot be restored
    with the tablet-aware API, but it can with the load-and-stream API.

    Tablet-aware restore requires that the tablet count in the manifest is a
    power of two, which is not true for backups taken during the convergence.
    The per-node and the cluster backup both record the not yet converged
    layout, so the tablet-aware API rejects both.
    """
    servers = await create_backup_cluster(manager, object_storage, NO_ABORT_ON_INTERNAL_ERROR)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {BACKUP_TOPOLOGY.rf}}} AND tablets = {{'enabled': false}}") as src_ks:
        await create_vnode_table(cql, src_ks, 'test', BACKUP_NUM_KEYS)

        await manager.disable_tablet_balancing()
        cql = await migrate_keyspace_to_tablets(manager, servers, src_ks, ['test'], wait_for_convergence=False)
        await verify_data_integrity(cql, src_ks, 'test', BACKUP_NUM_KEYS)
        target_pow2 = await get_target_pow2_tablet_count(manager, servers[0], src_ks, 'test')
        assert target_pow2 > 0, "Expected the tablet layout to still be converging"
        tablet_count = await get_tablet_count(manager, servers[0], src_ks, 'test')
        assert tablet_count & (tablet_count - 1) != 0, \
            f"Expected a non power-of-two tablet count before the convergence, got {tablet_count}"

        logger.info("Taking a per-node snapshot during the pow2 convergence")
        snap_name, sstables = await take_snapshot(src_ks, servers, manager, logger)
        await check_snapshot_manifests(manager, servers, src_ks, snap_name, 'arbitrary', tablet_count)

        logger.info("Backing up the per-node snapshots to object storage")
        prefix = f'mid-convergence/{snap_name}'
        await asyncio.gather(*(do_backup(s, snap_name, f'{prefix}/{s.server_id}', src_ks, 'test', object_storage, manager, logger) for s in servers))

        logger.info("Taking a cluster snapshot and running a cluster backup of it during the pow2 convergence")
        cluster_snap_name = unique_name('csnap_')
        await manager.api.take_cluster_snapshot(servers[0].ip_addr, src_ks, tag=cluster_snap_name, tables=['test'])
        await check_snapshot_manifests(manager, servers, src_ks, cluster_snap_name, 'arbitrary', tablet_count)
        manifest = await run_cluster_backup(object_storage, f'cluster/{cluster_snap_name}', manager, cluster_snap_name, src_ks, 'test', servers)
        tablets_type = manifest['table']['tablets_type']
        assert tablets_type == 'arbitrary', f"Expected tablets_type 'arbitrary' in the cluster backup manifest, got '{tablets_type}'"

        await manager.enable_tablet_balancing()
        logger.info(f"Waiting for pow2 convergence of {src_ks}.test")
        await wait_for_pow2_convergence(manager, servers[0], src_ks, 'test')

        async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {BACKUP_TOPOLOGY.rf}}}") as dst_ks:
            await cql.run_async(f"CREATE TABLE {dst_ks}.test_ta (pk int PRIMARY KEY, c int)")
            await cql.run_async(f"CREATE TABLE {dst_ks}.test_ls (pk int PRIMARY KEY, c int)")

            logger.info(f"Checking that the tablet-aware API rejects the mid-convergence backup")
            locations = [{
                "datacenter": servers[0].datacenter,
                "endpoint": object_storage.address,
                "bucket": object_storage.bucket_name,
                "prefix": prefix,
                "manifests": [f'{s.server_id}/manifest.json' for s in servers],
            }]
            with pytest.raises(HTTPError, match=f"Invalid tablet_count {tablet_count} in manifest .* expected a power of 2") as excinfo:
                await manager.api.restore_tablets_multidc(servers[0].ip_addr, dst_ks, 'test_ta', snap_name, locations)
            logger.info(f"Tablet-aware restore of the mid-convergence backup failed with: {excinfo.value}")
            assert not await cql.run_async(f"SELECT pk FROM {dst_ks}.test_ta"), f"{dst_ks}.test_ta is not empty after the rejected restore"

            logger.info(f"Checking that the tablet-aware API rejects the mid-convergence cluster backup")
            cluster_manifest = f'cluster/{cluster_snap_name}/snapshots/{src_ks}/test/{cluster_snap_name}/manifest.json'
            with pytest.raises(HTTPError, match=f"Invalid tablet_count {tablet_count} in manifest .* expected a power of 2") as excinfo:
                await manager.api.restore_tablets(servers[0].ip_addr, dst_ks, 'test_ta', cluster_snap_name, servers[0].datacenter,
                                                  object_storage.address, object_storage.bucket_name, [cluster_manifest])
            logger.info(f"Tablet-aware restore of the mid-convergence cluster backup failed with: {excinfo.value}")
            assert not await cql.run_async(f"SELECT pk FROM {dst_ks}.test_ta"), f"{dst_ks}.test_ta is not empty after the rejected restore"

            logger.info(f"Restoring the mid-convergence backup into {dst_ks}.test_ls with the load-and-stream API")
            await asyncio.gather(*(do_restore_server(manager, logger, dst_ks, 'test_ls', s, sstables[s], None, False, f'{prefix}/{s.server_id}', object_storage) for s in servers))
            await verify_data_integrity(cql, dst_ks, 'test_ls', BACKUP_NUM_KEYS)
            await check_table_replicas(cql, servers, dst_ks, 'test_ls', BACKUP_NUM_KEYS)
