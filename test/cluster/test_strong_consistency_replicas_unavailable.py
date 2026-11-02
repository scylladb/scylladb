#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from typing import AsyncIterator

import pytest
from cassandra import ConsistencyLevel, ReadTimeout, Unavailable, WriteTimeout
from cassandra.cluster import Session
from cassandra.policies import FallthroughRetryPolicy
from cassandra.pool import Host
from cassandra.query import SimpleStatement

from test.cluster.test_strong_consistency import DEFAULT_CMDLINE, expect_retry_before_timeout, \
    get_table_raft_group_id, wait_for_leader
from test.cluster.util import ensure_raft_group_leader_on, new_test_keyspace, new_test_table
from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_tablet_info, get_tablet_replicas
from test.pylib.util import gather_safely, wait_for

logger = logging.getLogger(__name__)

KEYSPACE_OPTS = ("WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
                 " AND tablets = {'initial': 1} AND consistency = 'global'")
NO_QUORUM_CONFIG = {'write_request_timeout_in_ms': 3000, 'read_request_timeout_in_ms': 3000}
WRITE_ERRORS = 'scylla_strong_consistency_coordinator_write_errors'
READ_ERRORS = 'scylla_strong_consistency_coordinator_read_errors'
TABLE_WRITE_ERRORS = 'scylla_strong_consistency_table_write_errors'
TABLE_READ_ERRORS = 'scylla_strong_consistency_table_read_errors'
READ_COUNT = 'scylla_strong_consistency_coordinator_read_latency_count'
WRITE_RETRIES = 'scylla_strong_consistency_coordinator_write_retries'
READ_RETRIES = 'scylla_strong_consistency_coordinator_read_retries'


async def get_roles(manager: ScyllaClusterManager, servers: list[ServerInfo], ks: str, table_name: str) \
        -> tuple[str, ServerInfo, list[ServerInfo], ServerInfo]:
    """Split `servers` by their role for the table's single tablet: (raft group id, leader, followers, non-replica).
    The leader is moved onto the first replica, so the roles do not depend on who won the first election."""
    group_id = await get_table_raft_group_id(manager, ks, table_name)
    replica_host_ids = [str(r[0]) for r in await get_tablet_replicas(manager, servers[0], ks, table_name, 0)]
    by_host_id = {str(await manager.get_host_id(s.server_id)): s for s in servers}
    leader, *followers = [by_host_id[hid] for hid in replica_host_ids]
    await ensure_raft_group_leader_on(manager, leader, group_id)
    [non_replica] = [s for hid, s in by_host_id.items() if hid not in replica_host_ids]
    return group_id, leader, followers, non_replica


async def get_metric(manager: ScyllaClusterManager, server: ServerInfo, name: str, labels: dict[str, str] = {}) -> float:
    """The metric summed over shards, 0 while the server has not exposed it yet."""
    return (await manager.metrics.query(server.ip_addr)).get(name, labels) or 0


async def attempt(cql: Session, query: str | SimpleStatement, host: Host) -> tuple[list[int] | Exception, float]:
    """Run `query` pinned to `host`; return the `c` values it read, or the error it failed with, and how long it took."""
    start = time.monotonic()
    try:
        rows = await cql.run_async(query, host=host)
        outcome = [] if rows is None else [r.c for r in rows]
    except Exception as e:
        outcome = e
    return outcome, time.monotonic() - start


async def expect_error(cql: Session, query: str | SimpleStatement, host: Host, exc_type: type[Exception]) -> tuple[Exception, float]:
    """Run `query` pinned to `host`, expecting `exc_type`; return the exception and how long the request took."""
    outcome, elapsed = await attempt(cql, query, host)
    assert isinstance(outcome, exc_type), f"expected {exc_type.__name__} via {host}, got {outcome!r} after {elapsed:.3f}s"
    return outcome, elapsed


async def expect_all_replicas_down(cql: Session, query: SimpleStatement, host: Host, required_replicas: int) -> float:
    """Run `query` pinned to `host` while every replica of its tablet is down, and expect an Unavailable at the
    query's consistency level, with `required_replicas` and no live replica. Return how long the request took."""
    e, elapsed = await expect_error(cql, query, host, Unavailable)
    assert "All replicas" in str(e)
    assert (e.consistency, e.required_replicas, e.alive_replicas) == (query.consistency_level, required_replicas, 0)
    return elapsed


@asynccontextmanager
async def sc_table(manager: ScyllaClusterManager, config: dict = NO_QUORUM_CONFIG, no_leader_timeout_in_seconds: int = 3600) \
        -> AsyncIterator[tuple[Session, dict[ServerInfo, Host], str, tuple[str, ServerInfo, list[ServerInfo], ServerInfo]]]:
    """A 4-node cluster with a strongly consistent single-tablet table of RF=3: (cql, host by server, table, get_roles()).

    The default no-leader timeout is an hour, for the tests that check the wait for a leader: their requests must
    not fail fast."""
    servers = await manager.servers_add(4, config=config, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)
    await cql.run_async(f"ALTER CLUSTER WITH strongly_consistent_tables_no_leader_timeout_in_seconds = {no_leader_timeout_in_seconds}")
    async with new_test_keyspace(manager, KEYSPACE_OPTS) as ks, new_test_table(manager, ks, "pk int PRIMARY KEY, c int") as table:
        yield cql, dict(zip(servers, hosts)), table, await get_roles(manager, servers, ks, table.split('.')[-1])


@asynccontextmanager
async def down(manager: ScyllaClusterManager, servers: list[ServerInfo], kill: list[ServerInfo]) -> AsyncIterator[None]:
    """SIGKILL `kill` one after another, each seen as down by every live node before the next goes, and on exit
    start them again and wait for all `servers` - also when the body or a kill fails, as dropping the test table
    needs them back."""
    try:
        for s in kill:
            await manager.server_stop(s.server_id, convict=True)
            # convict is best-effort (errors swallowed) and the tests depend on gossip liveness: wait for every live node.
            await manager.others_not_see_server(s.ip_addr)
        yield
    finally:
        running = {s.server_id for s in await manager.running_servers()}
        await gather_safely(*(manager.server_start(s.server_id) for s in kill if s.server_id not in running))
        await manager.get_ready_cql(servers)


@pytest.mark.asyncio
async def test_all_replicas_down_fails_fast(manager: ScyllaClusterManager):
    """
    Verify that a request against a strongly consistent table, coordinated by a node that
    is not a replica of the tablet, fails immediately with Unavailable when every replica
    is down, rather than waiting out the request timeout: with nobody to forward to the
    outcome cannot change, so the client should learn it at once. That holds for a write,
    a QUORUM (linearizable) read and a CL=ONE (relaxed) read alike.

    The error carries the request's consistency level and how many replicas the request
    needs: a majority of the three for the write and the QUORUM read, which need a raft
    leader, and one for the CL=ONE read. Reproduces SCYLLADB-5513: the error always
    reported CL=ONE with one replica required.

    The request timeouts are raised to 10s so that "fast" and "timed out" cannot be
    confused, and the coordinator's error counters are checked to count the refusal only
    as unavailable: it happens before the coordinator starts waiting for anything. Once the replicas
    are back, the acknowledged write is still there and the refused one left nothing.
    """
    config = {'write_request_timeout_in_ms': 10000, 'read_request_timeout_in_ms': 10000}
    async with sc_table(manager, config) as (cql, host_of, table, (group_id, leader, followers, non_replica)):
        coordinator = host_of[non_replica]
        # Observe the server's Unavailable directly, without a retry exhausting the host-pinned query plan.
        no_retry = FallthroughRetryPolicy()
        write = SimpleStatement(f"INSERT INTO {table} (pk, c) VALUES (0, 2)", consistency_level=ConsistencyLevel.LOCAL_QUORUM,
                                retry_policy=no_retry)
        quorum_read = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0", consistency_level=ConsistencyLevel.QUORUM,
                                      retry_policy=no_retry)
        one_read = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0", consistency_level=ConsistencyLevel.ONE,
                                   retry_policy=no_retry)

        # Going through the non-replica also fills its leader cache, so the refusal below
        # has to see past a cached leader that is dead by then.
        await cql.run_async(f"INSERT INTO {table} (pk, c) VALUES (0, 1)", host=coordinator)

        async with down(manager, list(host_of), [leader] + followers):
            elapsed = await expect_all_replicas_down(cql, write, coordinator, required_replicas=2)
            assert elapsed < 5.0
            elapsed = await expect_all_replicas_down(cql, quorum_read, coordinator, required_replicas=2)
            assert elapsed < 5.0
            elapsed = await expect_all_replicas_down(cql, one_read, coordinator, required_replicas=1)
            assert elapsed < 5.0

            metrics = await manager.metrics.query(non_replica.ip_addr)
            assert metrics.get(WRITE_ERRORS, {'reason': 'unavailable'}) == 1  # 1 write
            assert metrics.get(READ_ERRORS, {'reason': 'unavailable'}) == 2   # 2 reads
            # No refusal is counted under another reason.
            assert metrics.get(WRITE_ERRORS) == 1
            assert metrics.get(READ_ERRORS) == 2

        await wait_for_leader(manager, leader, group_id)
        assert [r.c for r in await cql.run_async(quorum_read, host=coordinator)] == [1]


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_all_replicas_down_mid_rf_change_counts_raft_voters(manager: ScyllaClusterManager):
    """
    Verify the number of required replicas in an Unavailable during an RF increase from 1 to 2.
    The change is held where the new replica is already a raft voter, but the tablet still lists
    only the old one as a replica. With both replicas down, a non-replica refuses a write and a
    QUORUM read with 2 required, a majority of the 2 voters, and a CL=ONE read with 1.
    Reproduces SCYLLADB-5513.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)
    replica, pending, non_replica = servers
    coordinator = hosts[2]
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1']}"
                                          " AND tablets = {'initial': 1} AND consistency = 'global'") as ks, \
            new_test_table(manager, ks, "pk int PRIMARY KEY, c int") as table:
        no_retry = FallthroughRetryPolicy()
        write = SimpleStatement(f"INSERT INTO {table} (pk, c) VALUES (0, 1)", consistency_level=ConsistencyLevel.LOCAL_QUORUM,
                                retry_policy=no_retry)
        quorum_read = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0", consistency_level=ConsistencyLevel.QUORUM,
                                      retry_policy=no_retry)
        one_read = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0", consistency_level=ConsistencyLevel.ONE,
                                   retry_policy=no_retry)

        logger.info("Increasing RF from 1 to 2, parked at the snapshot transfer to the new replica")
        await manager.api.enable_injection(pending.ip_addr, "sc_wait_for_snapshot_transfer", one_shot=True)
        alter = cql.run_async(
            f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2']}}",
            host=coordinator)
        await manager.api.wait_for_injection_enter(pending.ip_addr, "sc_wait_for_snapshot_transfer")
        logger.info("Holding the RF change at sc_become_voter")
        await manager.api.enable_injection(replica.ip_addr, "sc_pause_after_config_sync", one_shot=True)
        await manager.api.message_injection(pending.ip_addr, "sc_wait_for_snapshot_transfer")
        await manager.api.wait_for_injection_enter(replica.ip_addr, "sc_pause_after_config_sync")
        table_name = table.split('.')[-1]
        tablet = await get_tablet_info(manager, non_replica, ks, table_name, 0)
        assert tablet.stage == "write_both_read_new"

        logger.info("Killing both replicas")
        async with down(manager, servers, [replica, pending]):
            await expect_all_replicas_down(cql, write, coordinator, required_replicas=2)
            await expect_all_replicas_down(cql, quorum_read, coordinator, required_replicas=2)
            await expect_all_replicas_down(cql, one_read, coordinator, required_replicas=1)
        await manager.api.message_injection(pending.ip_addr, "sc_wait_for_snapshot_transfer")
        await manager.api.message_injection(replica.ip_addr, "sc_pause_after_config_sync")
        await alter


@pytest.mark.asyncio
@pytest.mark.parametrize("survivor, no_leader_timeout_in_seconds", [
    pytest.param("leader", 3600, id="leader"),
    pytest.param("follower", 3600, id="follower"),
    pytest.param("follower", 0, id="follower-fail_fast_disabled"),
])
async def test_no_quorum_times_out_and_relaxed_read_answers(manager: ScyllaClusterManager, survivor: str,
                                                            no_leader_timeout_in_seconds: int):
    """
    Verify what a strongly consistent table does with one replica alive and no quorum:
    a write and a QUORUM (linearizable) read wait for a leader for the whole request
    timeout and fail with WriteTimeout/ReadTimeout, while a CL=ONE read answers at once
    from the survivor's local state - the documented weaker guarantee of the relaxed
    read. Both the survivor and a non-replica coordinate the requests, so the forwarding
    to the only live replica is covered too. The survivor is either the former leader or
    a follower, since the two reach "no leader" along different raft paths (a stepdown
    for lack of a heartbeat quorum vs. the failure detector giving up on the leader).
    Once the majority is back, the only value is the one acknowledged before the outage:
    with no leader to append it, a timed-out write leaves nothing behind.

    Both timeouts require 2 replicas, a majority of the 3 voters, also when the non-replica
    forwards the request and either node may time it out first (SCYLLADB-6612).

    This is the steady state. With a follower as the survivor, the first seconds after
    the leader's death look different: the survivor still names it, the coordinator
    redirects there, and the redirect fails at once with WriteFailure/ReadFailure
    "failed while forwarding" (SCYLLADB-4758, not a bug). That window is an artefact of
    raft's election timeout, so it is waited out below rather than asserted on. The
    driver-facing Scylla bug that a forwarded timeout triggers is kept out of the way
    here (driver retries off) and pinned by its own test.

    Today "replicas alive but no quorum" surfaces as a timeout after the full wait rather
    than as an immediate Unavailable; failing fast once the quorum is lost is tracked as
    SCYLLADB-2574. Should the product go that way, the timeout assertions below flip.
    """
    async with sc_table(manager, no_leader_timeout_in_seconds=no_leader_timeout_in_seconds) as (cql, host_of, table, (group_id, leader, followers, non_replica)):
        alive = leader if survivor == "leader" else followers[0]
        # Retries off: SCYLLADB-4756 (see test_forwarded_read_timeout_does_not_downgrade_quorum_read).
        no_retry = FallthroughRetryPolicy()
        write = SimpleStatement(f"INSERT INTO {table} (pk, c) VALUES (0, 2)", retry_policy=no_retry)
        quorum_read = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0", consistency_level=ConsistencyLevel.QUORUM,
                                      retry_policy=no_retry)
        relaxed_read = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0", consistency_level=ConsistencyLevel.ONE)

        await cql.run_async(f"INSERT INTO {table} (pk, c) VALUES (0, 1)", host=host_of[leader])
        assert [r.c for r in await cql.run_async(quorum_read, host=host_of[leader])] == [1]
        # The write and the QUORUM read need only a majority of the replicas, so a surviving
        # follower may not have applied the row yet - and once the other replicas die, it never
        # will, as nobody is left to replicate the row to it. Its CL=ONE read below expects the
        # row, so wait until it has it (a CL=ONE read on a replica reads its local state). The
        # leader already has the row, as it answered the QUORUM read.
        if alive != leader:
            async def survivor_has_row() -> bool | None:
                return [r.c for r in await cql.run_async(relaxed_read, host=host_of[alive])] == [1] or None
            await wait_for(survivor_has_row, time.time() + 60, label=f"{alive} to apply the row")
        relaxed_reads_before = await get_metric(manager, alive, READ_COUNT, {'read_type': 'non_linearizable'})
        write_timeouts_before = await get_metric(manager, alive, WRITE_ERRORS, {'reason': 'timeout'})
        read_timeouts_before = await get_metric(manager, alive, READ_ERRORS, {'reason': 'timeout'})

        # The leader dies last: killed first, it would leave the two followers a quorum to elect
        # one of them - possibly the survivor, turning the follower case into the leader case.
        async with down(manager, list(host_of), [s for s in followers + [leader] if s != alive]):
            # A surviving follower keeps naming the dead leader until its election timeout fires, and
            # requests fail fast meanwhile (see the docstring); without a quorum nobody gets elected,
            # so "no leader" is the lasting state.
            async def no_leader() -> bool | None:
                return await manager.api.get_raft_leader(alive.ip_addr, group_id) is None or None
            await wait_for(no_leader, time.time() + 60, label=f"{alive} to report no leader of group {group_id}")

            for coordinator in (host_of[alive], host_of[non_replica]):
                e, elapsed = await expect_error(cql, write, coordinator, WriteTimeout)
                assert elapsed >= 2.5, f"the write via {coordinator} failed after {elapsed:.1f}s, before its timeout"
                assert (e.required_responses, e.received_responses) == (2, 0)
                e, elapsed = await expect_error(cql, quorum_read, coordinator, ReadTimeout)
                assert elapsed >= 2.5, f"the QUORUM read via {coordinator} failed after {elapsed:.1f}s, before its timeout"
                assert (e.consistency, e.required_responses, e.received_responses) == (ConsistencyLevel.QUORUM, 2, 0)
                # Returning the row at all shows that the read didn't wait for a leader: there is
                # none, so such a read could only time out. Its latency isn't checked, as an
                # overloaded node (e.g., in debug mode) can take over a second even for this read.
                rows, _ = await attempt(cql, relaxed_read, coordinator)
                assert rows == [1], f"the CL=ONE read via {coordinator} returned {rows!r}"

            # Both relaxed reads and all four timeouts land on the survivor: the non-replica only
            # forwards the requests, and a forwarding timeout is not a coordinator error of its own.
            # The survivor times a forwarded request out at about the time the forwarder
            # answers the client, and may count it a moment later, hence the short wait.
            async def counted() -> bool | None:
                m = await manager.metrics.query(alive.ip_addr)
                return ((m.get(READ_COUNT, {'read_type': 'non_linearizable'}) or 0) >= relaxed_reads_before + 2
                        and (m.get(WRITE_ERRORS, {'reason': 'timeout'}) or 0) >= write_timeouts_before + 2
                        and (m.get(READ_ERRORS, {'reason': 'timeout'}) or 0) >= read_timeouts_before + 2) or None
            await wait_for(counted, time.time() + 10, label=f"{alive} to count both relaxed reads and all four timeouts")

        await wait_for_leader(manager, alive, group_id)
        assert [r.c for r in await cql.run_async(quorum_read, host=host_of[alive])] == [1]


@pytest.mark.asyncio
async def test_no_quorum_counts_leader_waits(manager: ScyllaClusterManager, scale_timeout):
    """
    Verify that a write and a QUORUM read on the only live replica of three are counted
    as retries with reason "wait_for_leader": without a quorum no leader is elected, so
    each request waits for one until its timeout.
    """
    async with sc_table(manager) as (cql, host_of, table, (group_id, leader, followers, non_replica)):
        alive = followers[0]
        write = f"INSERT INTO {table} (pk, c) VALUES (0, 1)"
        read = f"SELECT c FROM {table} WHERE pk = 0"

        # The leader dies last, so that the two followers never have a quorum to elect one of them.
        async with down(manager, list(host_of), [followers[1], leader]):
            async def no_leader() -> bool | None:
                return await manager.api.get_raft_leader(alive.ip_addr, group_id) is None or None
            await wait_for(no_leader, time.time() + 60, label=f"{alive} to report no leader of group {group_id}")

            await expect_retry_before_timeout(manager, alive, write, WriteTimeout, WRITE_RETRIES, 'wait_for_leader',
                                              scale_timeout, host=host_of[alive])
            await expect_retry_before_timeout(manager, alive, read, ReadTimeout, READ_RETRIES, 'wait_for_leader',
                                              scale_timeout, host=host_of[alive], consistency_level=ConsistencyLevel.QUORUM)


@pytest.mark.asyncio
@pytest.mark.xfail(reason="SCYLLADB-2574: with no leader, a request waits for one until its timeout")
async def test_no_quorum_fails_fast_after_no_leader_timeout(manager: ScyllaClusterManager):
    """
    Verify that once the only live replica of three, a follower, has had no raft leader
    for longer than strongly_consistent_tables_no_leader_timeout_in_seconds, a write
    and a QUORUM read fail at once with Unavailable instead of waiting out their 10s
    timeout, both via the survivor and via a non-replica. A CL=ONE read needs no leader
    and still answers. Once the other replicas are back and a leader is elected, the
    survivor accepts writes again.
    """
    config = {'write_request_timeout_in_ms': 10000, 'read_request_timeout_in_ms': 10000}
    async with sc_table(manager, config, no_leader_timeout_in_seconds=1) as (cql, host_of, table, (group_id, leader, followers, non_replica)):
        alive, other_follower = followers
        no_retry = FallthroughRetryPolicy()
        # The write and the read use different levels, to show the error reports the request's own.
        write = SimpleStatement(f"INSERT INTO {table} (pk, c) VALUES (0, 2)", consistency_level=ConsistencyLevel.LOCAL_QUORUM,
                                retry_policy=no_retry)
        quorum_read = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0", consistency_level=ConsistencyLevel.QUORUM,
                                      retry_policy=no_retry)
        relaxed_read = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0", consistency_level=ConsistencyLevel.ONE)
        await cql.run_async(f"INSERT INTO {table} (pk, c) VALUES (0, 1)", host=host_of[leader])
        # The write commits on 2 of the 3 replicas. The CL=ONE reads below read the survivor's
        # own data, so wait until it has the row.
        async def survivor_has_row() -> bool | None:
            rows, _ = await attempt(cql, relaxed_read, host_of[alive])
            return rows == [1] or None
        await wait_for(survivor_has_row, time.time() + 60, label=f"{alive} to apply the row")

        async def expect_refused(query: SimpleStatement, coordinator: Host, consistency: int) -> None:
            e, elapsed = await expect_error(cql, query, coordinator, Unavailable)
            assert elapsed < 5.0, f"{query} via {coordinator} took {elapsed:.1f}s to be refused"
            assert f'message="Tablet 0 of {table} has had no raft leader for more than 1s"' in str(e), str(e)
            assert e.consistency == consistency, str(e)
            # A raft quorum of 3 voters is 2. The error reports no live replica, though the survivor
            # is alive, so that a downgrading retry policy doesn't retry the request at ONE.
            assert e.required_replicas == 2, str(e)
            assert e.alive_replicas == 0, str(e)

        # The leader dies last: killed first, it would leave the two followers a quorum to elect one of them.
        async with down(manager, list(host_of), [other_follower, leader]):
            # Until the survivor has had no leader for 1s, a request waits for one and times out.
            probe = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0 USING TIMEOUT 500ms",
                                    consistency_level=ConsistencyLevel.QUORUM, retry_policy=no_retry)
            async def probe_refused() -> bool | None:
                outcome, _ = await attempt(cql, probe, host_of[alive])
                return isinstance(outcome, Unavailable) or None
            await wait_for(probe_refused, time.time() + 30, label=f"{alive} to refuse a QUORUM read with Unavailable")

            # From then on, requests that need the leader are refused at once, also when forwarded.
            write_refusals_before = await get_metric(manager, alive, TABLE_WRITE_ERRORS, {'reason': 'unavailable'})
            read_refusals_before = await get_metric(manager, alive, TABLE_READ_ERRORS, {'reason': 'unavailable'})
            for coordinator in (host_of[alive], host_of[non_replica]):
                await expect_refused(write, coordinator, ConsistencyLevel.LOCAL_QUORUM)
                await expect_refused(quorum_read, coordinator, ConsistencyLevel.QUORUM)
                rows, _ = await attempt(cql, relaxed_read, coordinator)
                assert rows == [1], f"the CL=ONE read via {coordinator} returned {rows!r}"

            # The survivor counts the refusals in the table's error counters, also the ones
            # the non-replica forwarded to it.
            write_refusals_after = await get_metric(manager, alive, TABLE_WRITE_ERRORS, {'reason': 'unavailable'})
            read_refusals_after = await get_metric(manager, alive, TABLE_READ_ERRORS, {'reason': 'unavailable'})
            assert write_refusals_after - write_refusals_before == 2  # 1 via the survivor, 1 via the non-replica
            assert read_refusals_after - read_refusals_before == 2    # 1 via the survivor, 1 via the non-replica

        # With a leader again, the survivor serves writes. The refused writes left nothing.
        await wait_for_leader(manager, alive, group_id)
        rows = await cql.run_async(quorum_read, host=host_of[alive])
        assert [r.c for r in rows] == [1]
        await cql.run_async(f"INSERT INTO {table} (pk, c) VALUES (0, 3)", host=host_of[alive])
        rows = await cql.run_async(quorum_read, host=host_of[alive])
        assert [r.c for r in rows] == [3]


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
@pytest.mark.xfail(reason="SCYLLADB-2574: with no leader, a request waits for one until its timeout")
async def test_no_quorum_of_old_voters_mid_migration_fails_fast(manager: ScyllaClusterManager):
    """
    Verify that a QUORUM read fails at once with Unavailable while the tablet's raft group
    is in a joint configuration whose new voters have a live quorum but whose old voters
    don't: electing a leader takes a quorum of both.

    A migration moves the leader's replica to the non-replica. The leader is held right
    after it commits the joint configuration, before it sends the final one, so the group
    stays joint: the old voters are the leader and both followers, the new voters are both
    followers and the non-replica. With the other follower and the leader killed, 2 of the
    3 new voters are alive, but only 1 of the 3 old ones.
    """
    async with sc_table(manager, config={}, no_leader_timeout_in_seconds=1) as (cql, host_of, table, (group_id, leader, followers, non_replica)):
        alive, other_follower = followers
        ks, table_name = table.split('.')

        # Find the leader's replica, to move it to the non-replica.
        await manager.disable_tablet_balancing()
        leader_host_id = await manager.get_host_id(leader.server_id)
        non_replica_host_id = await manager.get_host_id(non_replica.server_id)
        replicas = await get_tablet_replicas(manager, alive, ks, table_name, 0)
        shard_of = {str(host_id): shard for host_id, shard in replicas}

        # Hold the migration before the stage that promotes the non-replica and demotes the leader.
        await manager.api.enable_injection(non_replica.ip_addr, "sc_wait_for_snapshot_transfer", one_shot=True)
        migration = asyncio.create_task(manager.api.move_tablet(
            alive.ip_addr, ks, table_name, src_host=leader_host_id, src_shard=shard_of[leader_host_id],
            dst_host=non_replica_host_id, dst_shard=0, token=0))
        await manager.api.wait_for_injection_enter(non_replica.ip_addr, "sc_wait_for_snapshot_transfer")

        # Let that stage run, and hold the leader once the joint configuration is committed.
        await manager.api.enable_injection(leader.ip_addr, "block_raft_io_fiber_at_non_joint_conf", one_shot=True)
        await manager.api.message_injection(non_replica.ip_addr, "sc_wait_for_snapshot_transfer")
        await manager.api.wait_for_injection_enter(leader.ip_addr, "block_raft_io_fiber_at_non_joint_conf")

        # The followers keep the held leader as their leader until it dies. The other follower
        # dies first: while it is alive, the two followers are a quorum of both voter sets, and
        # could elect a leader that ends the joint configuration.
        async with down(manager, list(host_of), [other_follower, leader]):
            # Once the survivor has had no leader for 1s, it refuses a request that needs one.
            probe = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0 USING TIMEOUT 500ms",
                                    consistency_level=ConsistencyLevel.QUORUM, retry_policy=FallthroughRetryPolicy())
            async def probe_refused() -> Unavailable | None:
                outcome, _ = await attempt(cql, probe, host_of[alive])
                return outcome if isinstance(outcome, Unavailable) else None
            e = await wait_for(probe_refused, time.time() + 30, label=f"{alive} to refuse a QUORUM read with Unavailable")
            # The error reports the old voters: a quorum of 3 is 2. It reports no live replica.
            assert e.required_replicas == 2, str(e)
            assert e.alive_replicas == 0, str(e)

        # The migration finishes once the killed replicas are back.
        await migration


@pytest.mark.asyncio
async def test_forwarded_read_timeout_does_not_downgrade_quorum_read(manager: ScyllaClusterManager):
    """
    Verify that a QUORUM (linearizable) read which a non-replica forwards to the only live
    replica, and which times out there for lack of a quorum, fails with ReadTimeout for a
    client with the driver's default settings instead of returning rows: the client asked
    for a linearizable read, and the lone replica can only offer possibly stale local state.

    The root cause is checked on the error the same read gets with driver retries off:
    it has to report fewer responses than required - that is what keeps the default
    retry policy from re-sending the read, and it is how a timeout of the same read sent
    straight to the replica is reported.

    The survivor is the former leader: it times out a request instead of forwarding it
    elsewhere from the moment the other replicas die, so no settling wait is needed.

    Regression test for SCYLLADB-4756: a forwarded request that timed out was answered with
    ReadTimeout(consistency=ONE, required_responses=0, received_responses=0,
    data_retrieved=False) (transport/server.cc), so the driver's default
    RetryPolicy.on_read_timeout re-sent the QUORUM read at CL=ONE and the only live
    replica served it as a relaxed read.
    """
    async with sc_table(manager) as (cql, host_of, table, (_, leader, followers, non_replica)):
        query = f"SELECT c FROM {table} WHERE pk = 0"
        await cql.run_async(f"INSERT INTO {table} (pk, c) VALUES (0, 1)", host=host_of[leader])

        async with down(manager, list(host_of), followers):
            rows, elapsed = await attempt(cql, SimpleStatement(query, consistency_level=ConsistencyLevel.QUORUM),
                                          host_of[non_replica])
            error, _ = await attempt(cql, SimpleStatement(query, consistency_level=ConsistencyLevel.QUORUM,
                                                          retry_policy=FallthroughRetryPolicy()), host_of[non_replica])

        if not isinstance(error, ReadTimeout):
            pytest.fail(f"expected ReadTimeout with driver retries off, got {error!r}")
        assert isinstance(rows, ReadTimeout), f"the QUORUM read without a quorum got {rows!r} after {elapsed:.1f}s"
        assert error.required_responses > error.received_responses, \
            f"the timeout of a QUORUM read is reported as {error}, which the default retry policy re-sends at {error.consistency}"
