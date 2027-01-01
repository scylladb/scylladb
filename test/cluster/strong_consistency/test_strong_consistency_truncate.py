#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""TRUNCATE of strongly consistent tables under failures (SCYLLADB-7213).

A TRUNCATE of a tablet table is a global topology request. The topology
coordinator takes it once no other transition runs, passes a barrier on every
node that is not ignored, adds a truncate entry to the raft log of each tablet
(asking the tablet's live replicas until the group's leader commits it), and
passes a second barrier before it marks the request done. The client only
waits for that: its timeout does not cancel the request. A truncate entry
carries the request id, so a request that ends up with two entries in a group
is applied once, and its truncated_at seeds the timestamps of the group's next
leader.

The tests below check these guarantees when the client gives up, a tablet
migrates, the group's leader changes or dies, and a replica or another node is
down. Nodes that may hold a truncate RPC are killed, never stopped gracefully:
a graceful stop can hang on such an RPC (SCYLLADB-7621).
"""

import asyncio
import logging
import time
from collections.abc import Callable, Iterable
from typing import Any
from uuid import UUID

import pytest
from cassandra import WriteFailure, WriteTimeout
from cassandra.cluster import ConsistencyLevel, Session, TruncateError
from cassandra.policies import FallthroughRetryPolicy
from cassandra.pool import Host
from cassandra.query import SimpleStatement

from test.cluster.strong_consistency.config import SC_CMDLINE, sc_keyspace_opts
from test.cluster.test_strong_consistency import (
    count_rows_by_key,
    create_sc_tablet_to_migrate,
    get_table_raft_group_id,
    get_topology_coordinator_server,
)
from test.cluster.test_strong_consistency_leader_timestamps import (
    CLOCK_OFFSET,
    CLOCK_OFFSET_US,
    DROP_APPEND_ENTRIES,
    PERSISTED_LOG_ENTRIES,
    check_old_leader_clock_ahead,
)
from test.cluster.util import ensure_group0_leader_on, ensure_raft_group_leader_on, new_test_keyspace
from test.pylib.internal_types import ServerInfo
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_tablet_info, get_tablet_replicas
from test.pylib.util import wait_for

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')

# Of one wait, before scaling by the build mode.
WAIT_TIMEOUT_S = 60

# The topology coordinator parks here once it took the request and passed the first barrier, with the
# group0 guard released, before it asks the replicas to add the truncate entries.
TRUNCATE_WAIT = 'truncate_table_wait'
SNAPSHOT_TRANSFER_WAIT = 'sc_wait_for_snapshot_transfer'

# A TRUNCATE that waits for a migration or a dead node must not end on the server's default timeout.
# The driver's own timeout has to be as long.
LONG_TRUNCATE_TIMEOUT_S = 300
LONG_TRUNCATE_CONFIG = {'truncate_request_timeout_in_ms': LONG_TRUNCATE_TIMEOUT_S * 1000}
# Rack 1 holds one node, rack 2 two: with RF=2 every tablet has one replica in each rack, so one node
# of rack 2 is not a replica.
TWO_RACKS = [{'dc': 'dc1', 'rack': 'rack1'}, {'dc': 'dc1', 'rack': 'rack2'}, {'dc': 'dc1', 'rack': 'rack2'}]

OLD_KEYS = range(50)
LATE_KEYS = range(1000, 1010)
NEW_KEYS = range(2000, 2010)
UNACKED_KEY = 3000

# The server's timeout, not a lost connection or another failure of the request.
TRUNCATE_TIMEOUT = "Timeout during TRUNCATE TABLE"


def truncate_statement(ks: str, timeout: str | None = None) -> SimpleStatement:
    """TRUNCATE of `ks`.test which the driver does not retry: a retry would queue a request of its own."""
    using = f" USING TIMEOUT {timeout}" if timeout else ""
    return SimpleStatement(f"TRUNCATE TABLE {ks}.test{using}", retry_policy=FallthroughRetryPolicy())


async def insert_rows(cql: Session, ks: str, keys: Iterable[int], host: Host | None = None) -> None:
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})", host=host) for k in keys])


async def check_truncated(cql: Session, ks: str, *dropped: range) -> None:
    """The rows of `dropped` are gone, and the table keeps the rows written now."""
    for keys in dropped:
        assert await count_rows_by_key(cql, ks, 'test', keys) == 0, f"rows of {keys} survived the TRUNCATE"
    await insert_rows(cql, ks, NEW_KEYS)
    assert await count_rows_by_key(cql, ks, 'test', NEW_KEYS) == len(NEW_KEYS), "rows written after the TRUNCATE completed are lost"


async def truncate_request(manager: ScyllaClusterManager, cql: Session, host: Host, table_id: UUID) -> Any | None:
    """The only TRUNCATE request of the table in system.topology_requests, as `host` sees it after a group0
    read barrier, or None."""
    await read_barrier(manager.api, host.address)
    rows = await cql.run_async(
        f"SELECT id, done, error FROM system.topology_requests WHERE truncate_table_id = {table_id} ALLOW FILTERING",
        host=host)
    assert len(rows) <= 1, f"expected one TRUNCATE request of table {table_id}, found {rows}"
    return rows[0] if rows else None


async def assert_truncate_pending(manager: ScyllaClusterManager, cql: Session, host: Host, table_id: UUID, context: str) -> None:
    request = await truncate_request(manager, cql, host, table_id)
    assert request and not request.done, f"{context}: the TRUNCATE request is not pending ({request})"


async def wait_for_truncate_done(manager: ScyllaClusterManager, cql: Session, host: Host, table_id: UUID, timeout: float) -> None:
    async def done():
        request = await truncate_request(manager, cql, host, table_id)
        return request if request and request.done else None
    request = await wait_for(done, time.time() + timeout, label=f"the TRUNCATE request of table {table_id} to be done")
    assert not request.error, f"the TRUNCATE request failed: {request.error}"


async def truncate_record(cql: Session, host: Host, group_id: str) -> Any | None:
    """The truncate record of the group in system.raft_groups on `host`, None before the first truncate."""
    rows = await cql.run_async("SELECT group_id, truncated_at, last_truncate_request_id, truncate_index "
                               "FROM system.raft_groups", host=host)
    return next((r for r in rows if str(r.group_id) == group_id and r.truncate_index), None)


async def wait_for_truncate_record(cql: Session, host: Host, group_id: str, timeout: float) -> Any:
    """Waits until `host` applied a truncate entry of the group and returns its record: the state machine
    writes it a moment after the entry commits."""
    return await wait_for(lambda: truncate_record(cql, host, group_id), time.time() + timeout,
                          label=f"the truncate record of group {group_id} on {host}")


async def tablet_replica_servers(manager: ScyllaClusterManager, server: ServerInfo, ks: str) -> list[ServerInfo]:
    """The servers with a replica of the only tablet of `ks`.test, as `server` sees it."""
    by_host_id = await manager.all_servers_by_host_id()
    return [by_host_id[host_id] for host_id, _ in await get_tablet_replicas(manager, server, ks, 'test', 0)]


async def ready_cql(manager: ScyllaClusterManager, servers: list[ServerInfo], timeout: float) -> tuple[Session, dict[ServerInfo, Host]]:
    """A session connected to all `servers`, and the driver's host of each."""
    cql, hosts = await manager.get_ready_cql(servers, timeout=timeout)
    return cql, dict(zip(servers, hosts))


async def test_truncate_completes_after_client_timeout(manager: ScyllaClusterManager, scale_timeout: Callable[[int | float], int | float]):
    """
    A TRUNCATE whose client timed out is not cancelled: the request stays pending, completes later and
    covers the writes acked after the client gave up, as they reached the raft logs before the truncate
    entries. The topology coordinator is held at truncate_table_wait, after it took the request and
    before the entries are added, so the client times out while the request is pending. One node is
    enough: the client timeout and the coordinator do not need a second one.
    """
    timeout = scale_timeout(WAIT_TIMEOUT_S)
    server = await manager.server_add(cmdline=SC_CMDLINE)
    cql, host_of = await ready_cql(manager, [server], timeout)
    host = host_of[server]

    async with new_test_keyspace(manager, sc_keyspace_opts(replication_factor=1, initial_tablets=4)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        table_id = await manager.get_table_id(ks, 'test')
        await insert_rows(cql, ks, OLD_KEYS)

        await manager.api.enable_injection(server.ip_addr, TRUNCATE_WAIT, one_shot=True)
        with pytest.raises(TruncateError, match=TRUNCATE_TIMEOUT):
            await cql.run_async(truncate_statement(ks, '100ms'))
        await manager.api.wait_for_injection_enter(server.ip_addr, TRUNCATE_WAIT, deadline=time.time() + timeout)

        logger.info("The client timed out and the coordinator holds the request: writing rows it has to drop")
        await insert_rows(cql, ks, LATE_KEYS)
        assert await count_rows_by_key(cql, ks, 'test', LATE_KEYS) == len(LATE_KEYS)
        await assert_truncate_pending(manager, cql, host, table_id,
                                      "precondition: the coordinator was not held before the truncate entries")
        await manager.api.message_injection(server.ip_addr, TRUNCATE_WAIT)

        await wait_for_truncate_done(manager, cql, host, table_id, timeout)
        await check_truncated(cql, ks, OLD_KEYS, LATE_KEYS)


async def test_truncate_waits_for_sc_tablet_migration(manager: ScyllaClusterManager, scale_timeout: Callable[[int | float], int | float]):
    """
    A TRUNCATE requested while a tablet of a strongly consistent table migrates is queued until the
    migration finishes, and then truncates the tablet on its new replica: the rows written before it,
    also those written to the moving tablet while it was queued, are gone, and a later write stays.
    The migration is held in its snapshot transfer stage by sc_wait_for_snapshot_transfer on the
    pending replica. Two nodes with RF=1: the tablet moves from one to the other.
    """
    timeout = scale_timeout(WAIT_TIMEOUT_S)
    servers = await manager.servers_add(2, cmdline=SC_CMDLINE, config=LONG_TRUNCATE_CONFIG)
    cql, host_of = await ready_cql(manager, servers, timeout)
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, sc_keyspace_opts(replication_factor=1, initial_tablets=1)) as ks:
        _, src_host_id, src_shard, _, dst_server = await create_sc_tablet_to_migrate(manager, cql, servers, ks)
        dst_host_id = await manager.get_host_id(dst_server.server_id)
        table_id = await manager.get_table_id(ks, 'test')
        await insert_rows(cql, ks, OLD_KEYS)

        coordinator = await get_topology_coordinator_server(manager, servers)
        coordinator_log = await manager.server_open_log(coordinator.server_id)
        dst_log = await manager.server_open_log(dst_server.server_id)
        mark = await dst_log.mark()
        await manager.api.enable_injection(dst_server.ip_addr, SNAPSHOT_TRANSFER_WAIT, one_shot=True)

        logger.info(f"Moving the tablet from {src_host_id} to {dst_host_id}")
        migration = asyncio.create_task(manager.api.move_tablet(
            dst_server.ip_addr, ks, 'test', src_host_id, src_shard, dst_host_id, 0, 0))
        await dst_log.wait_for(f"{SNAPSHOT_TRANSFER_WAIT}: waiting for message", from_mark=mark, timeout=timeout)

        coordinator_mark = await coordinator_log.mark()
        truncate = cql.run_async(truncate_statement(ks), host=host_of[coordinator], timeout=LONG_TRUNCATE_TIMEOUT_S)

        async def queued():
            return await truncate_request(manager, cql, host_of[coordinator], table_id)
        await wait_for(queued, time.time() + timeout, label="the TRUNCATE request to be queued")

        logger.info("Writing to the moving tablet while the TRUNCATE is queued")
        await insert_rows(cql, ks, LATE_KEYS)
        assert await count_rows_by_key(cql, ks, 'test', LATE_KEYS) == len(LATE_KEYS)

        tablet = await get_tablet_info(manager, coordinator, ks, 'test', 0)
        assert tablet.stage == 'streaming', f"precondition: the migration was not held at snapshot transfer, stage {tablet.stage}"
        await assert_truncate_pending(manager, cql, host_of[coordinator], table_id,
                                      "the TRUNCATE did not wait for the migration")
        assert not truncate.done(), f"the TRUNCATE returned while the tablet was migrating: {truncate}"

        logger.info("Releasing the migration")
        await manager.api.message_injection(dst_server.ip_addr, SNAPSHOT_TRANSFER_WAIT)
        await migration
        await truncate

        _, [(first, _)] = await coordinator_log.wait_for("Finished tablet migration|TRUNCATE TABLE requested",
                                                         from_mark=coordinator_mark, timeout=timeout)
        assert "Finished tablet migration" in first, f"the TRUNCATE started while the tablet was migrating: {first}"
        await wait_for_truncate_done(manager, cql, host_of[coordinator], table_id, timeout)
        replicas = await get_tablet_replicas(manager, coordinator, ks, 'test', 0)
        assert [host_id for host_id, _ in replicas] == [dst_host_id], f"the tablet did not move to {dst_host_id}: {replicas}"

        await check_truncated(cql, ks, OLD_KEYS, LATE_KEYS)


@pytest.mark.parametrize("handover", ["stepdown", "restart"])
async def test_leader_timestamps_after_truncate(manager: ScyllaClusterManager, scale_timeout: Callable[[int | float], int | float], handover: str):
    """
    A new leader whose clock is behind issues write timestamps above the truncated_at of a TRUNCATE
    committed by the old leader, though the TRUNCATE left nothing in the tablet that carries the old
    leader's timestamps: the seed of its timestamps has to take truncated_at from the group's truncate
    record. The old leader's clock is an hour ahead (sc_leader_timestamp_offset_us). With "restart" the
    new leader is killed and restarted first, so its record comes from the replay of the truncate entry.
    Two nodes with RF=2: the other replica is the only one that can take over.
    """
    timeout = scale_timeout(WAIT_TIMEOUT_S)
    servers = await manager.servers_add(2, cmdline=SC_CMDLINE, auto_rack_dc='dc1')
    old_leader, new_leader = servers
    cql, host_of = await ready_cql(manager, servers, timeout)
    new_leader_id = await manager.get_host_id(new_leader.server_id)

    async with new_test_keyspace(manager, sc_keyspace_opts(replication_factor=2, initial_tablets=1)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        group_id = await get_table_raft_group_id(manager, ks, 'test')
        await ensure_raft_group_leader_on(manager, old_leader, group_id, timeout_seconds=timeout)
        await manager.api.enable_injection(old_leader.ip_addr, CLOCK_OFFSET, one_shot=False,
                                           parameters={'value': str(CLOCK_OFFSET_US)})

        await insert_rows(cql, ks, OLD_KEYS, host=host_of[old_leader])
        await cql.run_async(truncate_statement(ks), host=host_of[old_leader])
        records = [await wait_for_truncate_record(cql, host_of[s], group_id, timeout) for s in servers]
        truncated_at = records[0].truncated_at
        assert records[1].truncated_at == truncated_at, f"the replicas recorded different truncates: {records}"
        check_old_leader_clock_ahead(truncated_at)

        if handover == "restart":
            logger.info("Restarting the future leader")
            await manager.server_stop(new_leader.server_id, convict=False)
            await manager.server_start(new_leader.server_id)
            cql, host_of = await ready_cql(manager, servers, timeout)

        logger.info(f"Handing the leadership of group {group_id} over to {new_leader_id}")
        await ensure_raft_group_leader_on(manager, new_leader, group_id, timeout_seconds=timeout)

        key = NEW_KEYS[0]
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({key}, {key})", host=host_of[new_leader])
        leader = await manager.api.get_raft_leader(new_leader.ip_addr, group_id)
        assert leader == new_leader_id, (
            f"precondition: the leadership moved to {leader} during the write, so the new leader may not have issued it")
        [row] = await cql.run_async(SimpleStatement(f"SELECT c, writetime(c) AS wt FROM {ks}.test WHERE pk = {key}",
                                                    consistency_level=ConsistencyLevel.QUORUM), host=host_of[new_leader])
        assert row.c == key
        assert row.wt > truncated_at, (
            f"the new leader issued timestamp {row.wt}, not above truncated_at {truncated_at}: its seed ignores the truncate")
        assert await count_rows_by_key(cql, ks, 'test', OLD_KEYS) == 0


async def test_truncate_without_tablet_quorum_completes_after_restart(manager: ScyllaClusterManager, scale_timeout: Callable[[int | float], int | float]):
    """
    A TRUNCATE whose tablet loses its raft quorum after the coordinator took the request stays pending,
    with the tablet refusing writes, and completes once the dead replica is back: no write acked after
    it is lost, and the rows written before it are gone. The coordinator is held at truncate_table_wait
    while a replica of the tablet that is not the coordinator is killed. Three nodes in two racks with
    RF=2, so that the tablet has two replicas and group0 keeps a quorum without the dead one.
    """
    timeout = scale_timeout(WAIT_TIMEOUT_S)
    servers = await manager.servers_add(3, cmdline=SC_CMDLINE, property_file=TWO_RACKS)
    cql, host_of = await ready_cql(manager, servers, timeout)

    async with new_test_keyspace(manager, sc_keyspace_opts(replication_factor=2, initial_tablets=1)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        table_id = await manager.get_table_id(ks, 'test')
        group_id = await get_table_raft_group_id(manager, ks, 'test')
        await insert_rows(cql, ks, OLD_KEYS)

        replicas = await tablet_replica_servers(manager, servers[0], ks)
        assert len(replicas) == 2, f"expected two replicas of the tablet, got {replicas}"
        coordinator = await get_topology_coordinator_server(manager, servers)
        victim = next(s for s in replicas if s != coordinator)
        survivor = next(s for s in replicas if s != victim)

        await manager.api.enable_injection(coordinator.ip_addr, TRUNCATE_WAIT, one_shot=True)
        with pytest.raises(TruncateError, match=TRUNCATE_TIMEOUT):
            await cql.run_async(truncate_statement(ks, '100ms'), host=host_of[coordinator])
        await manager.api.wait_for_injection_enter(coordinator.ip_addr, TRUNCATE_WAIT, deadline=time.time() + timeout)

        logger.info(f"Killing the tablet replica {victim}, the coordinator holds the TRUNCATE")
        await manager.server_stop(victim.server_id, convict=True, seen_by=[s for s in servers if s != victim])

        async def no_leader():
            return (await manager.api.get_raft_leader(survivor.ip_addr, group_id)) is None or None
        await wait_for(no_leader, time.time() + timeout, label=f"{survivor} to report no leader of group {group_id}")

        await manager.api.message_injection(coordinator.ip_addr, TRUNCATE_WAIT)
        # The write's timeout is also the time in which the released coordinator could get a truncate entry
        # applied without a quorum, which the checks below would see.
        write = SimpleStatement(f"INSERT INTO {ks}.test (pk, c) VALUES ({UNACKED_KEY}, 0) USING TIMEOUT 1s",
                                retry_policy=FallthroughRetryPolicy())
        with pytest.raises((WriteTimeout, WriteFailure)):
            await cql.run_async(write, host=host_of[survivor])
        await assert_truncate_pending(manager, cql, host_of[coordinator], table_id,
                                      "the TRUNCATE completed while a tablet had no raft quorum")
        # The final barrier alone keeps the request pending while the victim is dead: the tablet must not
        # have applied the truncate entry either.
        assert await truncate_record(cql, host_of[survivor], group_id) is None, (
            "the surviving replica applied a truncate entry while its group had no raft quorum")

        logger.info(f"Restarting {victim}")
        await manager.server_start(victim.server_id)
        cql, host_of = await ready_cql(manager, servers, timeout)

        await wait_for_truncate_done(manager, cql, host_of[coordinator], table_id, timeout)
        records = [await wait_for_truncate_record(cql, host_of[s], group_id, timeout) for s in (survivor, victim)]
        assert records[0].truncate_index == records[1].truncate_index, f"the replicas applied different truncate entries: {records}"
        await check_truncated(cql, ks, OLD_KEYS)


async def test_removenode_unblocks_truncate_waiting_for_dead_node(manager: ScyllaClusterManager, scale_timeout: Callable[[int | float], int | float]):
    """
    A TRUNCATE waits for every node that is not ignored, also one without a replica of the table, and
    removenode of that node lets it complete: removenode puts the node into the ignored nodes before the
    coordinator processes it, so the TRUNCATE completes and then the node is removed. Three nodes in two
    racks with RF=2: the dead node is the one in rack 2 without a replica of the tablet. A frozen rather
    than dead node is SCYLLADB-6701.
    """
    timeout = scale_timeout(WAIT_TIMEOUT_S)
    servers = await manager.servers_add(3, cmdline=SC_CMDLINE, property_file=TWO_RACKS)
    cql, host_of = await ready_cql(manager, servers, timeout)
    rack1 = servers[0]

    async with new_test_keyspace(manager, sc_keyspace_opts(replication_factor=2, initial_tablets=1)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        table_id = await manager.get_table_id(ks, 'test')
        await insert_rows(cql, ks, OLD_KEYS)

        replicas = await tablet_replica_servers(manager, servers[0], ks)
        [dead] = [s for s in servers if s not in replicas]
        assert dead != rack1, f"the only node of rack1 is not a replica of the RF=2 tablet: {replicas}"
        coordinator = await get_topology_coordinator_server(manager, servers)
        if coordinator == dead:
            await ensure_group0_leader_on(manager, rack1, timeout_seconds=timeout)
            coordinator = rack1
        coordinator_log = await manager.server_open_log(coordinator.server_id)

        logger.info(f"Killing {dead}, which has no replica of the tablet")
        await manager.server_stop(dead.server_id, convict=True, seen_by=replicas)
        mark = await coordinator_log.mark()
        with pytest.raises(TruncateError, match=TRUNCATE_TIMEOUT):
            await cql.run_async(truncate_statement(ks, '100ms'), host=host_of[rack1])
        # The coordinator took the request, and its barrier fails on the dead node.
        await coordinator_log.wait_for("TRUNCATE TABLE requested", "drain rpc failed", from_mark=mark, timeout=timeout)
        await assert_truncate_pending(manager, cql, host_of[rack1], table_id,
                                      "the TRUNCATE completed while a node that is not ignored was dead")

        logger.info(f"Removing {dead}")
        await manager.remove_node(rack1.server_id, dead.server_id, timeout=timeout)
        # Checked at once, not waited for: the node must not be removed before the TRUNCATE completes.
        request = await truncate_request(manager, cql, host_of[rack1], table_id)
        assert request and request.done and not request.error, f"{dead} was removed before the TRUNCATE completed: {request}"
        await check_truncated(cql, ks, OLD_KEYS)


async def test_truncate_entry_lost_with_leader_is_retried_and_applied_once(manager: ScyllaClusterManager, scale_timeout: Callable[[int | float], int | float]):
    """
    The leader of a tablet's group dies with the truncate entry it added on its own disk only: the followers
    drop the group's appends. The coordinator's RPC to it fails, the coordinator asks again (the retry loop of
    truncate_strongly_consistent_table), and the new leader adds an entry of its own with the same request id.
    The TRUNCATE takes effect once: the old leader, restarted, replays its entry but never applies it, so it
    does not drop the rows written after the new leader's entry. A retry of an entry which did commit is
    test_truncate_coordinator_crash_dedup.

    Three nodes with RF=3: without the old leader, the two followers are still a quorum.
    """
    timeout = scale_timeout(WAIT_TIMEOUT_S)
    servers = await manager.servers_add(3, cmdline=SC_CMDLINE, config=LONG_TRUNCATE_CONFIG, auto_rack_dc='dc1')
    cql, host_of = await ready_cql(manager, servers, timeout)

    async with new_test_keyspace(manager, sc_keyspace_opts(replication_factor=3, initial_tablets=1)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        table_id = await manager.get_table_id(ks, 'test')
        group_id = await get_table_raft_group_id(manager, ks, 'test')
        await insert_rows(cql, ks, OLD_KEYS)

        coordinator = await get_topology_coordinator_server(manager, servers)
        leader = next(s for s in servers if s != coordinator)
        followers = [s for s in servers if s != leader]
        await ensure_raft_group_leader_on(manager, leader, group_id, timeout_seconds=timeout)
        logs = {s: await manager.server_open_log(s.server_id) for s in servers}
        marks = {s: await logs[s].mark() for s in servers}

        await manager.api.enable_injection(coordinator.ip_addr, TRUNCATE_WAIT, one_shot=True)
        truncate = cql.run_async(truncate_statement(ks), host=host_of[coordinator], timeout=LONG_TRUNCATE_TIMEOUT_S)
        await manager.api.wait_for_injection_enter(coordinator.ip_addr, TRUNCATE_WAIT, deadline=time.time() + timeout)

        async def persisted_on_leader() -> float:
            metrics = await manager.metrics.query(leader.ip_addr)
            return metrics.get(PERSISTED_LOG_ENTRIES, {'ks': ks, 'cf': 'test'}) or 0
        persisted_before = await persisted_on_leader()

        for f in followers:
            await manager.api.enable_injection(f.ip_addr, DROP_APPEND_ENTRIES, one_shot=False,
                                               parameters={'value': group_id})
        await manager.api.message_injection(coordinator.ip_addr, TRUNCATE_WAIT)
        added = "adding a truncate at"
        applied = "truncating tablet"
        await logs[leader].wait_for(added, from_mark=marks[leader], timeout=timeout)

        # The log line comes before the append: the entry must be on the leader's disk before the kill,
        # or the restarted leader has nothing of its own to overwrite.
        async def persisted():
            return (await persisted_on_leader()) > persisted_before or None
        await wait_for(persisted, time.time() + timeout, label=f"the truncate entry to be persisted on {leader}")

        logger.info(f"Killing the group's leader {leader}, the only replica with the entry")
        await manager.server_stop(leader.server_id, convict=True, seen_by=followers)
        for f in followers:
            await manager.api.disable_injection(f.ip_addr, DROP_APPEND_ENTRIES)
        for f in followers:
            await logs[f].wait_for(applied, from_mark=marks[f], timeout=timeout)

        logger.info("The retry is applied: writing rows the old leader's entry must not drop")
        await insert_rows(cql, ks, LATE_KEYS, host=host_of[followers[0]])
        assert await count_rows_by_key(cql, ks, 'test', LATE_KEYS) == len(LATE_KEYS)

        assert any([await logs[f].grep(added, from_mark=marks[f]) for f in followers]), (
            "precondition: no other replica added a truncate entry")

        logger.info(f"Restarting {leader}")
        await manager.server_start(leader.server_id)
        cql, host_of = await ready_cql(manager, servers, timeout)
        await asyncio.wait_for(truncate, timeout=timeout)

        await wait_for_truncate_done(manager, cql, host_of[coordinator], table_id, timeout)
        records = [await wait_for_truncate_record(cql, host_of[s], group_id, timeout) for s in servers]
        assert len({r.truncate_index for r in records}) == 1, f"the replicas recorded different truncate entries: {records}"
        # Also on the old leader: after the restart it applied the new leader's entry, and never its own.
        for s in servers:
            lines = [line for line, _ in await logs[s].grep(applied, from_mark=marks[s])]
            assert len(lines) == 1, f"{s} applied the TRUNCATE {len(lines)} times: {lines}"

        assert await count_rows_by_key(cql, ks, 'test', OLD_KEYS) == 0, "rows written before the TRUNCATE came back"
        assert await count_rows_by_key(cql, ks, 'test', LATE_KEYS) == len(LATE_KEYS), (
            "rows acked after a truncate entry of the request was applied were dropped by another entry of it")
        await read_barrier(manager.api, leader.ip_addr, group_id)
        local = SimpleStatement(f"SELECT pk FROM {ks}.test WHERE pk = %s", consistency_level=ConsistencyLevel.ONE)
        held = [k for k in [*OLD_KEYS, *LATE_KEYS] if await cql.run_async(local, (k,), host=host_of[leader])]
        assert held == list(LATE_KEYS), (
            f"the restarted old leader holds other rows than the ones acked after the TRUNCATE: {held}")
