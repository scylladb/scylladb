#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import logging
import time

import pytest
from cassandra import ConsistencyLevel, WriteFailure
from cassandra.cluster import Session
from cassandra.pool import Host
from cassandra.query import SimpleStatement

from test.pylib.rest_client import inject_error, read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.internal_types import ServerInfo
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts
from test.cluster.util import get_topology_coordinator, new_test_keyspace

logger = logging.getLogger(__name__)

GROUP0_STATUS_ABORTED = 2


async def wait_for_group0_aborted(manager: ScyllaClusterManager, server: ServerInfo) -> None:
    async def aborted():
        try:
            metrics = await manager.metrics.query(server.ip_addr)
        except Exception:
            return None
        return True if metrics.get("scylla_raft_group0_status") == GROUP0_STATUS_ABORTED else None
    await wait_for(aborted, time.time() + 60)


async def get_system_distributed_state(cql: Session, host: Host) -> tuple:
    replication = (await cql.run_async(
        "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = 'system_distributed'",
        host=host))[0].replication
    versions = {r.table_name: r.version for r in await cql.run_async(
        "SELECT table_name, version FROM system_schema.scylla_tables WHERE keyspace_name = 'system_distributed'",
        host=host)}
    return replication, versions


async def start_cluster_with_nts_system_distributed(manager: ScyllaClusterManager) -> tuple[list[ServerInfo], list[Host], list[tuple]]:
    """Start two nodes, switch system_distributed to NetworkTopologyStrategy and
    return the servers, their hosts and the system_distributed state on each host."""
    servers = await manager.servers_add(2)
    cql = manager.get_cql()

    dc = (await cql.run_async("SELECT data_center FROM system.local"))[0].data_center
    await cql.run_async("ALTER KEYSPACE system_distributed WITH replication = "
                        f"{{'class': 'NetworkTopologyStrategy', '{dc}': 2}}")
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    for s in servers:
        await read_barrier(manager.api, s.ip_addr)
    states = [await get_system_distributed_state(cql, host) for host in hosts]
    logger.info("system_distributed state before join: %s", states)
    return servers, hosts, states


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_joining_node_stops_group0_on_schema_merge_failure(manager: ScyllaClusterManager) -> None:
    """Verify that a failure in schema_applier::update() after the schema
    mutations are persisted stops group 0 on a joining node.

    Reproducer for SCYLLADB-5770:
    1. A joining node applies the group0 snapshot; the schema is persisted,
       but building the in-memory schema fails.
    2. Raft resends the snapshot. The second merge diffs persisted state against
       persisted state, finds nothing to do and succeeds, so the node continues
       with an in-memory schema that lacks system_distributed.
    3. The node announces creation of system_distributed with default
       replication, which overwrites the replication of the existing keyspace
       on the whole cluster.

    With the fix the joining node stops its group 0 raft server on the first
    failure and fails to start, and the replication and table schema versions
    of system_distributed on the existing nodes are left intact.
    """
    servers, hosts, states = await start_cluster_with_nts_system_distributed(manager)
    cql = manager.get_cql()

    await manager.server_add(config={'error_injections_at_startup': [{'name': 'schema_applier_update_fail', 'one_shot': True}]},
                             expected_error="schema mutations were persisted, but the in-memory schema was not updated")

    for host, state in zip(hosts, states):
        assert await get_system_distributed_state(cql, host) == state


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_node_with_stopped_group0_fails_new_schema_requests_fast(manager: ScyllaClusterManager) -> None:
    """Verify that a node that failed to update its in-memory schema while
    applying a group 0 command stops group 0 and fails requests that use the
    newer schema version immediately.

    Such a request makes the replica sync its schema through a group 0 read
    barrier. With group 0 stopped the barrier fails right away instead of
    waiting for the request to time out, while gossip still reports the node
    as UP.

    The test also verifies that restarting the node brings it back.
    """
    servers = await manager.servers_add(3, auto_rack_dc="dc1")
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")

        failed = servers[2]
        await manager.api.enable_injection(failed.ip_addr, "schema_applier_update_fail", one_shot=True)
        await cql.run_async(f"ALTER TABLE {ks}.t ADD w int", host=hosts[0])
        await wait_for_group0_aborted(manager, failed)
        for s in servers[:2]:
            await read_barrier(manager.api, s.ip_addr)

        def insert(pk: int, cl: ConsistencyLevel) -> SimpleStatement:
            return SimpleStatement(f"INSERT INTO {ks}.t (pk, v, w) VALUES ({pk}, {pk}, {pk})", consistency_level=cl)

        await cql.run_async(insert(1, ConsistencyLevel.QUORUM), host=hosts[0])

        start = time.time()
        with pytest.raises(WriteFailure):
            await cql.run_async(insert(2, ConsistencyLevel.ALL), host=hosts[0])
        elapsed = time.time() - start
        logger.info("CL=ALL write failed after %.2fs", elapsed)
        assert elapsed < 10

        await manager.server_stop_gracefully(failed.server_id)
        await manager.server_start(failed.server_id)
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        await cql.run_async(insert(3, ConsistencyLevel.ALL), host=hosts[0])


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_failed_state_machine_rejects_snapshot_transfer(manager: ScyllaClusterManager) -> None:
    """Verify that after a snapshot transfer fails to update the in-memory schema,
    no other snapshot transfer is applied on the node, even before its group 0
    server is stopped.

    The group 0 server is stopped in the background. Before that, the leader
    retries the failed transfer. If the retry could take the read_apply mutex,
    its merge would find the schema already persisted and succeed, and the
    node would continue joining with an in-memory schema that lacks
    system_distributed, re-creating it with default replication.

    The test delays stopping the group 0 server on the joining node until the
    leader reports that a retried transfer failed, and checks that the
    system_distributed keyspace on the existing nodes is not changed.
    """
    servers, hosts, states = await start_cluster_with_nts_system_distributed(manager)
    cql = manager.get_cql()

    leader_id = await get_topology_coordinator(manager)
    leader = None
    for s in servers:
        if await manager.get_host_id(s.server_id) == leader_id:
            leader = s
    assert leader is not None
    leader_log = await manager.server_open_log(leader.server_id)
    mark = await leader_log.mark()

    joiner = await manager.server_add(start=False, config={'error_injections_at_startup': [
        {'name': 'schema_applier_update_fail', 'one_shot': True},
        'delay_group0_abort_on_error',
    ]})
    start_task = asyncio.create_task(manager.server_start(
        joiner.server_id, expected_error="schema mutations were persisted, but the in-memory schema was not updated"))

    # Wait until the leader's retry is rejected, or until system_distributed is changed.
    async def retry_rejected_or_state_changed():
        if await leader_log.grep("Transferring snapshot to .* failed with: .*group 0 state machine failed to apply a change",
                                 from_mark=mark):
            return True
        for host, state in zip(hosts, states):
            if await get_system_distributed_state(cql, host) != state:
                return True
        return None
    await wait_for(retry_rejected_or_state_changed, time.time() + 60)

    for host, state in zip(hosts, states):
        assert await get_system_distributed_state(cql, host) == state

    await manager.api.message_injection(joiner.ip_addr, "delay_group0_abort_on_error")
    await start_task


# setup statements, statements applied in one merge, a value of the table's column v and what reading it returns
MERGED_TYPE_CHANGES = {
    # Control: the new definition only adds a field, like ALTER TYPE does.
    "recreate_compatible": (
        ["CREATE TYPE {ks}.t (a int)"],
        ["DROP TYPE {ks}.t", "CREATE TYPE {ks}.t (a int, b int)", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v frozen<t>)"],
        "{a: 1, b: 2}", ((1, 2),)),
    "recreate_other_field_type": (
        ["CREATE TYPE {ks}.t (a int)"],
        ["DROP TYPE {ks}.t", "CREATE TYPE {ks}.t (a text)", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v frozen<t>)"],
        "{a: 'x'}", (("x",),)),
    "recreate_with_table": (
        ["CREATE TYPE {ks}.t (a int, b int)", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v frozen<t>)"],
        ["DROP TABLE {ks}.tbl", "DROP TYPE {ks}.t", "CREATE TYPE {ks}.t (a int)", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v frozen<t>)"],
        "{a: 1}", ((1,),)),
    # The type which used the dropped one must not be dropped with it.
    "recreate_user_of_dropped_type": (
        ["CREATE TYPE {ks}.inner (x int)", "CREATE TYPE {ks}.t (f frozen<inner>)"],
        ["DROP TYPE {ks}.t", "DROP TYPE {ks}.inner", "CREATE TYPE {ks}.t (a int)", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v frozen<t>)"],
        "{a: 1}", ((1,),)),
    "alter_to_use_created_type": (
        ["CREATE TYPE {ks}.t (a int)"],
        ["CREATE TYPE {ks}.inner (x int)", "ALTER TYPE {ks}.t ADD f frozen<inner>", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v frozen<t>)"],
        "{a: 1, f: {x: 2}}", ((1, (2,)),)),
    "create_using_altered_type": (
        ["CREATE TYPE {ks}.inner (x int)"],
        ["ALTER TYPE {ks}.inner ADD y int", "CREATE TYPE {ks}.t (f frozen<inner>)", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v frozen<t>)"],
        "{f: {x: 1, y: 2}}", (((1, 2),),)),
    # The type which uses both of the altered ones must be rebuilt once.
    "alter_two_types_used_by_third": (
        ["CREATE TYPE {ks}.a (x int)", "CREATE TYPE {ks}.b (x int)", "CREATE TYPE {ks}.t (f frozen<a>, g frozen<b>)"],
        ["ALTER TYPE {ks}.a ADD y int", "ALTER TYPE {ks}.b ADD y int", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v frozen<t>)"],
        "{f: {x: 1, y: 2}, g: {x: 3, y: 4}}", (((1, 2), (3, 4)),)),
    # The dropped type is a user of the altered one.
    "alter_type_used_by_dropped": (
        ["CREATE TYPE {ks}.t (x int)", "CREATE TYPE {ks}.outer (f frozen<t>)"],
        ["ALTER TYPE {ks}.t ADD y int", "DROP TYPE {ks}.outer", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v frozen<t>)"],
        "{x: 1, y: 2}", ((1, 2),)),
    "alter_two_types_of_nested_chain": (
        ["CREATE TYPE {ks}.inner (x int)", "CREATE TYPE {ks}.mid (f frozen<inner>)", "CREATE TYPE {ks}.t (g frozen<mid>)"],
        ["ALTER TYPE {ks}.inner ADD y int", "ALTER TYPE {ks}.mid ADD z int", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v frozen<t>)"],
        "{g: {f: {x: 1, y: 2}, z: 3}}", ((((1, 2), 3),),)),
    "drop_column_and_its_type": (
        ["CREATE TYPE {ks}.t (a int)", "CREATE TABLE {ks}.tbl (p int PRIMARY KEY, v int, w frozen<t>) WITH cdc = {{'enabled': true}}"],
        ["ALTER TABLE {ks}.tbl DROP w", "DROP TYPE {ks}.t"],
        "1", (1,)),
}


@pytest.mark.parametrize("case", MERGED_TYPE_CHANGES)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_user_type_changes_applied_in_one_merge(manager: ScyllaClusterManager, case: str) -> None:
    """Verify that a node which lags behind and applies several user type changes in one
    schema merge ends up with the same types as the other nodes. Reproduces SCYLLADB-7757.
    """
    setup, merged, value, expected = MERGED_TYPE_CHANGES[case]
    servers = await manager.servers_add(2, auto_rack_dc="dc1")
    lagging = servers[1]
    cql = manager.get_cql()
    # The lagging node doesn't reach schema agreement until it is released.
    cql.cluster.max_schema_agreement_wait = 0
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}", host=hosts[0]) as ks:
        for stmt in setup:
            await cql.run_async(stmt.format(ks=ks), host=hosts[0])
        await read_barrier(manager.api, lagging.ip_addr)

        await manager.api.set_logger_level(lagging.ip_addr, "group0_raft_sm", "trace")
        log = await manager.server_open_log(lagging.server_id)
        mark = await log.mark()
        injection = "group0_state_machine::block_apply"
        async with inject_error(manager.api, lagging.ip_addr, injection):
            # The applier blocks on the first change, and the next ones queue up behind it.
            await cql.run_async(f"CREATE TABLE {ks}.first (p int PRIMARY KEY)", host=hosts[0])
            await manager.api.wait_for_injection_enter(lagging.ip_addr, injection)
            for stmt in merged:
                await cql.run_async(stmt.format(ks=ks), host=hosts[0])
            # By acknowledging one more change the node learns that all of the above are committed.
            await cql.run_async(f"CREATE TABLE {ks}.last (p int PRIMARY KEY)", host=hosts[0])
        await read_barrier(manager.api, lagging.ip_addr)
        batches = [int(m[1]) for _, m in await log.grep(r"apply\(\) is called with (\d+) commands", from_mark=mark)]
        assert max(batches) >= len(merged), "the changes were not applied in one merge"

        for i, host in enumerate(hosts):
            await cql.run_async(f"INSERT INTO {ks}.tbl (p, v) VALUES ({i}, {value})", host=host)
        for host in hosts:
            for i in range(len(hosts)):
                assert [tuple(r) for r in await cql.run_async(f"SELECT v FROM {ks}.tbl WHERE p = {i}", host=host)] == [expected]
