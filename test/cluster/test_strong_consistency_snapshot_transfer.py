#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import re
import time
from collections.abc import Iterable
from datetime import datetime

import pytest
from cassandra.pool import Host

from test.cluster.test_strong_consistency import DEFAULT_CMDLINE, get_table_raft_group_id
from test.cluster.util import ensure_raft_group_leader_on, get_topology_coordinator, new_test_keyspace, new_test_table
from test.pylib.internal_types import HostID, ServerInfo
from test.pylib.log_browsing import ScyllaLogFile
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts


TRANSFERRED = r"group (\S+): transferred snapshot"
TRANSFERRING = r"group \S+: transferring snapshot"
ADOPTED_TRUNCATE = r"dropping the data of tablet .* for the truncate"

FAIL_AFTER_STREAM = "sc_snapshot_transfer_after_stream_fail"
PAUSE_BEFORE_STREAM = "sc_snapshot_transfer_before_stream"
NO_FREE_SLOT = "sc_snapshot_transfer_no_free_slot"
DROP_APPENDS = "raft_drop_incoming_append_entries_for_specified_group"
BLOCK_GROUP0 = "group0_state_machine::block_apply"
# The delay of a failed snapshot reply reads this value on every reply. The raft ticker reads it only
# at group start, so a change while the group runs changes the delay and not the tick period.
TICK_INTERVAL = "strongly-consistent-raft-group-tick-interval-in-ms"

REFUSED_BUSY = r"group \S+: snapshot transfer of .* refused: .*every snapshot transfer slot"
REFUSED_WITHOUT_FILE_STREAM = r"snapshot transfer of tablet .* failed: .*copies the tablet with file streaming"

skip_without_injections = pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")


def keyspace_options(tablets: int = 1) -> str:
    return ("WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
            f" AND tablets = {{'initial': {tablets}}} AND consistency = 'global'")


async def leader_host(manager: ScyllaClusterManager, server: ServerInfo, group_ids: Iterable[str]) -> Host:
    """Make `server` the leader of every group in `group_ids` and return its driver host.

    A strongly consistent read is served by the leader from its own data, so the rows
    read through the host come from `server`'s replicas."""
    for group_id in group_ids:
        await ensure_raft_group_leader_on(manager, server, group_id)
    return (await wait_for_cql_and_get_hosts(manager.get_cql(), [server], time.time() + 60))[0]


async def check_rows_on(manager: ScyllaClusterManager, server: ServerInfo, group_ids: Iterable[str], table: str,
                        pks: Iterable[int], absent: Iterable[int] = ()) -> None:
    """Read every row of `pks` and `absent` from `server`'s replicas of the tablets of
    `group_ids`: a row of `pks` must have v = pk, a row of `absent` must not exist."""
    cql = manager.get_cql()
    host = await leader_host(manager, server, group_ids)
    for pk in pks:
        rows = await cql.run_async(f"SELECT v FROM {table} WHERE pk = {pk}", host=host)
        assert [row.v for row in rows] == [pk], f"pk={pk}: got {rows}"
    for pk in absent:
        rows = await cql.run_async(f"SELECT v FROM {table} WHERE pk = {pk}", host=host)
        assert not rows, f"pk={pk} must be gone, got {rows}"


async def insert_rows(manager: ScyllaClusterManager, table: str, pks: Iterable[int]) -> None:
    cql = manager.get_cql()
    for pk in pks:
        await cql.run_async(f"INSERT INTO {table} (pk, v) VALUES ({pk}, {pk})")


async def trigger_snapshot(manager: ScyllaClusterManager, server: ServerInfo, group_id: str) -> None:
    """Take a snapshot with no trailing log entries: a replica behind it needs a transfer."""
    await manager.api.client.post(f"/raft/trigger_snapshot/{group_id}", host=server.ip_addr, params={"timeout": "60"})


async def lag_behind_snapshot(manager: ScyllaClusterManager, snapshotters: Iterable[ServerInfo], follower: ServerInfo,
                              group_id: str, table: str, pks: Iterable[int]) -> None:
    """Stop `follower`, write `pks` and take a snapshot on every server of `snapshotters`.

    The follower's log ends below every snapshot, so whichever of them leads must send
    it a snapshot."""
    await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)
    await manager.server_stop_gracefully(follower.server_id, seen_by=snapshotters)
    await insert_rows(manager, table, pks)
    for server in snapshotters:
        await read_barrier(manager.api, server.ip_addr, group_id, timeout=60)
        await trigger_snapshot(manager, server, group_id)


async def start_paused_at(manager: ScyllaClusterManager, server: ServerInfo,
                          injection: str) -> tuple[ScyllaLogFile, int]:
    """Start `server` with the one-shot `injection` enabled, and wait until a transfer
    pauses at it. Enabled at startup: the transfer starts as soon as the group does.

    Returns the server's log and the mark taken before the start."""
    await manager.server_update_config(server.server_id, "error_injections_at_startup",
                                       [{"name": injection, "one_shot": True}])
    log = await manager.server_open_log(server.server_id)
    mark = await log.mark()
    await manager.server_start(server.server_id)
    await log.wait_for(f"{injection}: waiting for message", from_mark=mark, timeout=60)
    return log, mark


async def kill_and_start(manager: ScyllaClusterManager, server: ServerInfo) -> int:
    """Kill `server`, then start it with no startup injections. Returns its log mark from
    before the start."""
    await manager.server_stop(server.server_id, convict=False)
    await manager.server_remove_config_option(server.server_id, "error_injections_at_startup")
    mark = await (await manager.server_open_log(server.server_id)).mark()
    await manager.server_start(server.server_id)
    return mark


def log_time(line: str) -> datetime:
    """Return the timestamp at the start of a Scylla log line."""
    return datetime.strptime(re.search(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}", line).group(0), "%Y-%m-%d %H:%M:%S,%f")


async def three_rack_cluster(manager: ScyllaClusterManager) -> tuple[list[dict], list[ServerInfo]]:
    """Start 3 nodes in racks rack1, rack2 and rack3 of dc1, with tablet balancing disabled.

    Returns the racks' properties and the servers, in rack order."""
    racks = [{'dc': 'dc1', 'rack': rack} for rack in ('rack1', 'rack2', 'rack3')]
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, property_file=racks)
    await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()
    return racks, servers


async def move_tablet_args(manager: ScyllaClusterManager, leader: ServerInfo, ks: str, table_name: str,
                           leaving: ServerInfo, new_server: ServerInfo) -> tuple[HostID, int, HostID, int, int]:
    """Return the arguments of move_tablet() after the table name, which move the only tablet's
    replica from `leaving` to shard 0 of `new_server`."""
    leaving_host_id = await manager.get_host_id(leaving.server_id)
    new_host_id = await manager.get_host_id(new_server.server_id)
    [tablet] = await get_all_tablet_replicas(manager, leader, ks, table_name)
    leaving_shard = next(shard for host, shard in tablet.replicas if host == leaving_host_id)
    return leaving_host_id, leaving_shard, new_host_id, 0, tablet.last_token


async def test_replica_behind_leader_snapshot_catches_up(manager: ScyllaClusterManager):
    """Check that a replica that missed entries the leader has since dropped from its log
    catches up once it is back.

    Idea: a leader keeps only the log above its last snapshot (plus a trailing part), so a
    follower that is down while the leader snapshots can only be brought up to date by a
    snapshot transfer. Nothing here overloads the cluster: one follower is stopped, a few
    rows are written, and the leader is asked for a snapshot, which it takes with no
    trailing entries.

    Setup: 3 nodes, RF=3, one tablet, the tablet's raft group led by the first node.

    The third node is stopped once a read barrier shows it is up to date, ten rows are
    written, the leader takes a snapshot through the REST API, and the third node is
    restarted. A read barrier on it must then complete, and the ten rows must be readable
    through it as the leader. They must still be there after a second restart, so the
    received snapshot is durable.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    await manager.get_ready_cql(servers)
    leader, _, lagging = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            group_id = await get_table_raft_group_id(manager, ks, table.split('.')[-1])
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await read_barrier(manager.api, lagging.ip_addr, group_id, timeout=60)

            # The lagging replica misses these writes, and the snapshot drops them from the leader's log.
            await manager.server_stop_gracefully(lagging.server_id)
            await insert_rows(manager, table, range(10))
            await trigger_snapshot(manager, leader, group_id)

            # Back and caught up.
            await manager.server_start(lagging.server_id)
            await read_barrier(manager.api, lagging.ip_addr, group_id, timeout=60)
            await check_rows_on(manager, lagging, [group_id], table, range(10))

            # The received snapshot is durable: the replica boots and still has the rows.
            await manager.server_restart(lagging.server_id)
            await read_barrier(manager.api, lagging.ip_addr, group_id, timeout=60)
            await check_rows_on(manager, lagging, [group_id], table, range(10))


async def test_migration_after_leader_snapshot(manager: ScyllaClusterManager):
    """Check that a tablet migrates to a new node after the leader dropped its log.

    Idea: the pending replica of a migration starts with an empty log. Once the leader
    has taken a snapshot, only a snapshot transfer brings the pending replica up to date,
    and the migration waits for that at its sc_snapshot_transfer stage.

    Setup: 3 nodes in 3 racks, RF=3, one tablet, the tablet's raft group led by the
    node in rack2. Ten rows are written and the leader takes a snapshot. A fourth node
    joins rack1, and the replica of the node in rack1 is moved to it. The new node must
    receive a snapshot, and every row must be readable through it as the leader.
    """
    racks, servers = await three_rack_cluster(manager)
    leaving, leader, _ = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            table_name = table.split('.')[-1]
            group_id = await get_table_raft_group_id(manager, ks, table_name)
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await insert_rows(manager, table, range(10))
            await trigger_snapshot(manager, leader, group_id)

            new_server = await manager.server_add(cmdline=DEFAULT_CMDLINE, property_file=racks[0])
            args = await move_tablet_args(manager, leader, ks, table_name, leaving, new_server)
            await manager.api.move_tablet(leader.ip_addr, ks, table_name, *args)
            await manager.api.quiesce_topology(leader.ip_addr)

            log = await manager.server_open_log(new_server.server_id)
            assert await log.grep(TRANSFERRED), "the new replica caught up without a snapshot transfer"
            await check_rows_on(manager, new_server, [group_id], table, range(10))


@skip_without_injections
async def test_migration_fails_fast_on_failed_transfer(manager: ScyllaClusterManager):
    """Check that a failed snapshot transfer to the pending replica of a migration fails
    the migration's sc_snapshot_transfer stage at once, and that the migration completes
    once the transfers succeed.

    Idea: one attempt of the stage may take up to tablet_snapshot_transfer_timeout (1 h),
    to outlast the copy of a large tablet. groups_manager::wait_for_snapshot_transfer()
    fails as soon as a transfer to the replica fails, so the coordinator retries the stage
    without waiting out that deadline.

    Setup: as in test_migration_after_leader_snapshot, with every transfer to the new node
    failing after the stream. The topology coordinator must report the failed stage within
    120 s. Once the transfers stop failing, the migration must complete with every row on
    the new node.
    """
    racks, servers = await three_rack_cluster(manager)
    leaving, leader, _ = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            table_name = table.split('.')[-1]
            group_id = await get_table_raft_group_id(manager, ks, table_name)
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await insert_rows(manager, table, range(10))
            await trigger_snapshot(manager, leader, group_id)

            new_server = await manager.server_add(cmdline=DEFAULT_CMDLINE, property_file=racks[0])
            await manager.api.enable_injection(new_server.ip_addr, FAIL_AFTER_STREAM, one_shot=False)
            coordinator_host_id = await get_topology_coordinator(manager)
            [coordinator] = [server for server in await manager.running_servers()
                             if await manager.get_host_id(server.server_id) == coordinator_host_id]
            coordinator_log = await manager.server_open_log(coordinator.server_id)
            coordinator_mark = await coordinator_log.mark()

            args = await move_tablet_args(manager, leader, ks, table_name, leaving, new_server)
            move = asyncio.ensure_future(manager.api.move_tablet(leader.ip_addr, ks, table_name, *args))
            try:
                await coordinator_log.wait_for(rf"a snapshot transfer to this replica failed: .*{FAIL_AFTER_STREAM}",
                                               from_mark=coordinator_mark, timeout=120)
            finally:
                # The leader's backoff grows with every failure, so disable the injection as soon as possible.
                await manager.api.disable_injection(new_server.ip_addr, FAIL_AFTER_STREAM)
                await move
            await manager.api.quiesce_topology(leader.ip_addr)

            log = await manager.server_open_log(new_server.server_id)
            assert await log.grep(TRANSFERRED), "the new replica caught up without a snapshot transfer"
            await check_rows_on(manager, new_server, [group_id], table, range(10))


async def test_decommission_after_restart(manager: ScyllaClusterManager):
    """Check that a node holding a strongly consistent tablet can be decommissioned after
    a restart of the cluster (SCYLLADB-4753).

    Idea: a restart replays the raft log from the persisted snapshot descriptor, which a
    graceful shutdown moves up to the commit index once the commitlog segments are
    released. The leader then has no log entries for a new replica, and the pending
    replica of the drain can only catch up by a snapshot transfer. Before snapshot
    transfer was implemented the migration timed out and the decommission failed.

    Setup: 4 nodes, two of them in rack1, RF=3, one tablet led by the node in rack2.
    Ten rows are written, every node is restarted, and the node of rack1 that holds the
    tablet is decommissioned, so the tablet moves to the other node of rack1.
    """
    racks = [{'dc': 'dc1', 'rack': rack} for rack in ('rack1', 'rack1', 'rack2', 'rack3')]
    servers = await manager.servers_add(4, cmdline=DEFAULT_CMDLINE, property_file=racks)
    await manager.get_ready_cql(servers)
    await manager.disable_tablet_balancing()
    leader = servers[2]

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            table_name = table.split('.')[-1]
            group_id = await get_table_raft_group_id(manager, ks, table_name)
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await insert_rows(manager, table, range(10))

            await manager.rolling_restart(servers)
            await manager.get_ready_cql(servers)

            host_ids = {await manager.get_host_id(server.server_id): server for server in servers[:2]}
            [tablet] = await get_all_tablet_replicas(manager, leader, ks, table_name)
            [leaving] = [host_ids[host] for host, _ in tablet.replicas if host in host_ids]
            [pending] = [server for server in servers[:2] if server != leaving]

            await ensure_raft_group_leader_on(manager, leader, group_id)
            pending_log = await manager.server_open_log(pending.server_id)
            pending_mark = await pending_log.mark()
            await manager.decommission_node(leaving.server_id)

            assert await pending_log.grep(TRANSFERRED, from_mark=pending_mark), \
                "the pending replica caught up without a snapshot transfer"
            await check_rows_on(manager, pending, [group_id], table, range(10))


@skip_without_injections
async def test_snapshot_transfer_retries_after_failure(manager: ScyllaClusterManager):
    """Check that a failing snapshot transfer is retried with a backoff, and that the
    receiver catches up once the transfers stop failing.

    Idea: raft retries a failed transfer on its next tick and logs each failure as an
    error. Without a backoff, a transfer that keeps failing floods the leader's log
    (SCYLLADB-4753 saw about 4,700 lines a second). The leader waits 1 s, 2 s, 4 s ...
    before it reports a failure, so its first and third reports are about 6 s apart, and
    without the backoff they come within a second. A one-shot failure would give one error
    line with or without the backoff, so the copy keeps failing until three failures are
    reported.

    Setup: 3 nodes, RF=3, one tablet led by the first node. The third node is stopped,
    ten rows are written, and the leader takes a snapshot. The third node starts with
    every transfer failing after the stream.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    await manager.get_ready_cql(servers)
    leader, _, follower = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            group_id = await get_table_raft_group_id(manager, ks, table.split('.')[-1])
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await lag_behind_snapshot(manager, [leader], follower, group_id, table, range(10))

            leader_log = await manager.server_open_log(leader.server_id)
            leader_mark = await leader_log.mark()
            await manager.server_update_config(follower.server_id, "error_injections_at_startup", [FAIL_AFTER_STREAM])
            await manager.server_start(follower.server_id)

            failure_times = []
            for _ in range(3):
                leader_mark, [(line, _)] = await leader_log.wait_for(
                        rf"Transferring snapshot to .* failed with: .*{FAIL_AFTER_STREAM}",
                        from_mark=leader_mark, timeout=60)
                failure_times.append(log_time(line))
            await manager.api.disable_injection(follower.ip_addr, FAIL_AFTER_STREAM)
            await manager.server_remove_config_option(follower.server_id, "error_injections_at_startup")

            span = (failure_times[-1] - failure_times[0]).total_seconds()
            assert span >= 2, f"three transfer failures reported within {span} s: no backoff between the retries"

            await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)
            follower_log = await manager.server_open_log(follower.server_id)
            assert await follower_log.grep(TRANSFERRED), "the follower caught up without a snapshot transfer"
            await check_rows_on(manager, follower, [group_id], table, range(10))


@skip_without_injections
async def test_busy_receiver_refuses_and_leader_retries_without_backoff(manager: ScyllaClusterManager):
    """Check that a receiver with no free transfer slot refuses a transfer at once, and that
    the leader sends the snapshot again on a later heartbeat, without the backoff of a failure.

    Idea: the leader picks the snapshot when it sends it, and keeps taking new ones. A
    transfer that waits for a slot uses up the log entries the follower needs after the copy.
    A refusal sends the leader back to probing, so its next request carries its latest
    snapshot. With the backoff of a failed transfer, five requests would take at least 15 s
    (1 + 2 + 4 + 8 s). A refusal is a reply, not an error, so the leader logs no failure.
    While writes flow, each new entry would make the leader probe the follower and send the
    snapshot again. The leader holds a refused follower for one tick, so the refusals stay
    at about one a tick rather than one per write.

    Setup: 3 nodes, RF=3, one tablet led by the first node. The third node is stopped, ten
    rows are written, and the leader takes a snapshot. The third node starts with no free
    transfer slot. After five refusals, the leader's delay of a failed snapshot reply is
    raised to 1 s, so a slow build still writes much faster than one row per delay. Rows
    are written for 3 s. Only the refusals logged after the change are counted: the
    follower may refuse one transfer a second, plus two. The test needs two writes per
    allowed refusal, so a retry per write would exceed the bound. Then the injections are
    disabled, and the follower must catch up through a snapshot transfer, with the leader
    logging no failed transfer.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    cql, _ = await manager.get_ready_cql(servers)
    leader, _, follower = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            group_id = await get_table_raft_group_id(manager, ks, table.split('.')[-1])
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await lag_behind_snapshot(manager, [leader], follower, group_id, table, range(10))

            leader_log = await manager.server_open_log(leader.server_id)
            leader_mark = await leader_log.mark()
            follower_log = await manager.server_open_log(follower.server_id)
            follower_mark = await follower_log.mark()
            await manager.server_update_config(follower.server_id, "error_injections_at_startup", [NO_FREE_SLOT])
            await manager.server_start(follower.server_id)

            refusal_times = []
            for _ in range(5):
                follower_mark, [(line, _)] = await follower_log.wait_for(REFUSED_BUSY, from_mark=follower_mark,
                                                                          timeout=60)
                refusal_times.append(log_time(line))
            await manager.api.enable_injection(leader.ip_addr, TICK_INTERVAL, one_shot=False,
                                               parameters={"value": 1000})
            # The leader delays the reply to every refusal logged after this mark by 1 s. Earlier
            # refusals can still come a 100 ms tick apart, so they are not counted.
            follower_mark = await follower_log.mark()
            window_start = time.time()
            written = 0
            while time.time() - window_start < 3:
                await cql.run_async(f"INSERT INTO {table} (pk, v) VALUES ({100 + written}, 0)")
                written += 1
            refused = await follower_log.grep(REFUSED_BUSY, from_mark=follower_mark)
            await manager.api.disable_injection(leader.ip_addr, TICK_INTERVAL)
            await manager.api.disable_injection(follower.ip_addr, NO_FREE_SLOT)
            await manager.server_remove_config_option(follower.server_id, "error_injections_at_startup")

            # After the first counted refusal, each one comes at least 1 s after the one before it, so
            # the time from the first to the last one allows one refusal a second plus one. One more is
            # slack. The bound follows the log times, because a slow write stretches the 3 s.
            assert refused, "the follower refused no transfer while the leader wrote"
            refusal_window = (log_time(refused[-1][0]) - log_time(refused[0][0])).total_seconds()
            max_refusals = refusal_window + 2
            assert written >= 2 * max_refusals, \
                f"{written} writes in {refusal_window} s: too few to tell a retry per write from one per tick"
            assert len(refused) <= max_refusals, \
                f"{len(refused)} refused transfers in {refusal_window} s during {written} writes: a retry per write"
            span = (refusal_times[-1] - refusal_times[0]).total_seconds()
            assert span < 10, f"five refused transfers took {span} s: the leader retried with a backoff"

            await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)
            assert await follower_log.grep(TRANSFERRED), "the follower caught up without a snapshot transfer"
            assert not await leader_log.grep(r"Transferring snapshot to .* failed with: .*every snapshot transfer slot",
                                             from_mark=leader_mark), \
                "the leader saw a refused transfer as a failure"
            await check_rows_on(manager, follower, [group_id], table, range(10))


async def test_transfer_refused_without_file_streaming(manager: ScyllaClusterManager):
    """Check that a replica with enable_file_stream off refuses a snapshot transfer, and
    catches up once the option is turned on again.

    Idea: the transfer copies the tablet with file streaming, so the receiver refuses the
    transfer before it asks the sender for anything. The option is live updatable, and
    the leader retries a refused transfer with a backoff, so turning it on is enough.

    Setup: 3 nodes, RF=3, one tablet led by the first node. The third node is stopped,
    ten rows are written, the leader takes a snapshot, and the third node starts with
    enable_file_stream off. Its log must show the refusal and no started transfer. Once
    the option is on, a read barrier on the third node must complete and the rows must
    be readable through it as the leader.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    await manager.get_ready_cql(servers)
    leader, _, follower = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            group_id = await get_table_raft_group_id(manager, ks, table.split('.')[-1])
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await lag_behind_snapshot(manager, [leader], follower, group_id, table, range(10))

            await manager.server_update_config(follower.server_id, "enable_file_stream", False)
            log = await manager.server_open_log(follower.server_id)
            mark = await log.mark()
            await manager.server_start(follower.server_id)
            await log.wait_for(REFUSED_WITHOUT_FILE_STREAM, from_mark=mark, timeout=60)
            assert not await log.grep(TRANSFERRING, from_mark=mark), "a transfer started without file streaming"

            # server_update_config() reloads the config with a SIGHUP, so the node keeps running.
            await manager.server_update_config(follower.server_id, "enable_file_stream", True)
            # Above the leader's 60 s backoff cap, so a retry that the refusals delayed still runs
            # before the timeout.
            await read_barrier(manager.api, follower.ip_addr, group_id, timeout=120)
            assert await log.grep(TRANSFERRED, from_mark=mark), "the follower caught up without a snapshot transfer"
            await check_rows_on(manager, follower, [group_id], table, range(10))


@skip_without_injections
async def test_receiver_killed_during_transfer(manager: ScyllaClusterManager):
    """Check that a receiver killed in the middle of a snapshot transfer catches up after
    it is started again.

    Idea: the receiver holds the group's apply mutex and a transfer slot while it copies.
    A crash at that point leaves its old floor, log and data (the "During the copy" row of
    the crash table in docs/dev/strong_consistency.md), and the leader must transfer the
    snapshot again.

    Setup: 3 nodes, RF=3, one tablet led by the first node. Five rows are written, the
    third node is stopped, five more are written, and the leader takes a snapshot. The
    third node starts and is killed while its transfer waits before the stream, then
    started again.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    await manager.get_ready_cql(servers)
    leader, _, follower = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            group_id = await get_table_raft_group_id(manager, ks, table.split('.')[-1])
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await insert_rows(manager, table, range(5))
            await lag_behind_snapshot(manager, [leader], follower, group_id, table, range(5, 10))

            log, _ = await start_paused_at(manager, follower, PAUSE_BEFORE_STREAM)
            mark = await kill_and_start(manager, follower)

            await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)
            assert await log.grep(TRANSFERRED, from_mark=mark), "the follower caught up without a snapshot transfer"
            await check_rows_on(manager, follower, [group_id], table, range(10))


@skip_without_injections
async def test_receiver_killed_after_snapshot_stored(manager: ScyllaClusterManager):
    """Check that a receiver killed right after it stored a received snapshot's
    descriptor boots from that snapshot.

    Idea: the descriptor is synced before raft writes any entry above the snapshot, so a
    crash there leaves the new floor with no entries above it (the "After the descriptor,
    before any entry above S" row of the crash table in docs/dev/strong_consistency.md).
    The node must boot, start from the snapshot without a second transfer, and have all rows.

    Setup: 3 nodes, RF=3, one tablet led by the first node. The third node is stopped,
    ten rows are written, and the leader takes a snapshot. The third node starts, is
    killed once the descriptor is stored, and is started again.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    await manager.get_ready_cql(servers)
    leader, _, follower = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            group_id = await get_table_raft_group_id(manager, ks, table.split('.')[-1])
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await lag_behind_snapshot(manager, [leader], follower, group_id, table, range(10))

            log, start_mark = await start_paused_at(manager, follower, "sc_store_received_snapshot_after_descriptor")
            assert await log.grep(r"stored snapshot \S+ received from the leader", from_mark=start_mark)
            mark = await kill_and_start(manager, follower)

            await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)
            assert not await log.grep(TRANSFERRING, from_mark=mark), \
                "the follower did not boot from the stored snapshot and needed another transfer"
            await check_rows_on(manager, follower, [group_id], table, range(10))


@skip_without_injections
@pytest.mark.parametrize("kill_after_drop", [False, True])
async def test_snapshot_transfer_after_truncate(manager: ScyllaClusterManager, kill_after_drop: bool):
    """Check that a replica that missed a TRUNCATE drops its old rows when it catches up
    by a snapshot transfer.

    Idea: the transfer merges the sender's sstables into the receiver's tablet, so the
    receiver's rows from before a truncate it never applied would survive the merge.
    The receiver sees that the sender applied a later truncate and drops its own data
    first (see "Truncate during a transfer" in docs/dev/strong_consistency.md). With
    `kill_after_drop` the receiver is killed after that drop, before the copy: the drop is
    not persisted, and the next transfer must drop again.

    TRUNCATE is a topology operation that needs every node up, so the receiver stays up
    and drops the group's append entries instead. Its truncate handler then waits for a
    leader, so TRUNCATE runs in the background until the drop is lifted. The leader keeps
    sending entries to a follower that never answers, and sends the snapshot only after
    the follower, its drop lifted, rejects an append.

    Setup: 3 nodes, RF=3, one tablet led by the first node. Rows 0-4 are written and
    reach the third node, which then drops the group's append entries. The table is
    truncated, rows 5-9 are written, and the leader takes a snapshot. Read through the
    third node as the leader, only rows 5-9 exist.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)
    leader, _, follower = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            group_id = await get_table_raft_group_id(manager, ks, table.split('.')[-1])
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await insert_rows(manager, table, range(5))
            await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)

            await manager.api.enable_injection(follower.ip_addr, DROP_APPENDS, one_shot=False, parameters={'value': group_id})
            if kill_after_drop:
                await manager.api.enable_injection(follower.ip_addr, PAUSE_BEFORE_STREAM, one_shot=True)
            log = await manager.server_open_log(follower.server_id)
            mark = await log.mark()
            truncate = asyncio.ensure_future(cql.run_async(f"TRUNCATE TABLE {table}", host=hosts[0]))
            try:
                # Rows 5-9 must follow the truncate in the log.
                async def leader_stored_truncate():
                    rows = await cql.run_async("SELECT group_id, truncate_index FROM system.raft_groups", host=hosts[0])
                    return any(str(row.group_id) == group_id and row.truncate_index for row in rows) or None
                await wait_for(leader_stored_truncate, time.time() + 60)
                await insert_rows(manager, table, range(5, 10))
                await trigger_snapshot(manager, leader, group_id)
            finally:
                # The follower rejects the next append, which starts the transfer.
                await manager.api.disable_injection(follower.ip_addr, DROP_APPENDS)
                await truncate

            if kill_after_drop:
                await log.wait_for(f"{PAUSE_BEFORE_STREAM}: waiting for message", from_mark=mark, timeout=60)
                assert await log.grep(ADOPTED_TRUNCATE, from_mark=mark)
                await manager.server_stop(follower.server_id, convict=False)
                mark = await log.mark()
                await manager.server_start(follower.server_id)

            await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)
            assert await log.grep(TRANSFERRED, from_mark=mark), "the follower caught up without a snapshot transfer"
            await check_rows_on(manager, follower, [group_id], table, range(5, 10), absent=range(5))
            assert await log.grep(ADOPTED_TRUNCATE, from_mark=mark), \
                "the follower did not adopt the leader's truncate"


@skip_without_injections
async def test_sender_restarted_during_transfer(manager: ScyllaClusterManager):
    """Check that a copy from a sender that restarted during the transfer is refused,
    and that a later transfer succeeds.

    Idea: a restarted sender replays its log and may hold less than the snapshot's state
    when it serves the stream, so the receiver compares the incarnation of the sender's
    group before and after the copy.

    Setup: 3 nodes, RF=3, one tablet led by the first node. The third node is stopped,
    ten rows are written, and both live nodes take a snapshot. The third node starts and
    its transfer waits before the stream. The leader is killed and started again, both
    live nodes take a snapshot again so that a later catch-up also needs a transfer, and
    the receiver continues.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    await manager.get_ready_cql(servers)
    sender, other, follower = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            group_id = await get_table_raft_group_id(manager, ks, table.split('.')[-1])
            await ensure_raft_group_leader_on(manager, sender, group_id)
            await lag_behind_snapshot(manager, [sender, other], follower, group_id, table, range(10))

            log, mark = await start_paused_at(manager, follower, PAUSE_BEFORE_STREAM)
            sender_host_id = await manager.get_host_id(sender.server_id)
            assert await log.grep(rf"{TRANSFERRING} .* from {sender_host_id}", from_mark=mark)

            await manager.server_stop(sender.server_id, convict=True)
            await manager.server_start(sender.server_id)
            await manager.server_remove_config_option(follower.server_id, "error_injections_at_startup")
            for server in (sender, other):
                await read_barrier(manager.api, server.ip_addr, group_id, timeout=60)
                await trigger_snapshot(manager, server, group_id)
            await manager.api.message_injection(follower.ip_addr, PAUSE_BEFORE_STREAM)

            mark, _ = await log.wait_for(r"restarted the group during the copy", from_mark=mark, timeout=60)
            await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)
            assert await log.grep(TRANSFERRED, from_mark=mark), "the follower caught up without a later snapshot transfer"
            await check_rows_on(manager, follower, [group_id], table, range(10))


@skip_without_injections
async def test_leader_group_stops_during_transfer(manager: ScyllaClusterManager):
    """Check that the leader's raft group can be destroyed while a snapshot transfer from
    it is in flight.

    Idea: the leader waits for the receiver's reply to its snapshot. Raft aborts that wait
    when the group stops; if the wait ignored the abort, the group's teardown would wait
    for the receiver's copy, after a table drop or a migration away. The migration's
    cleanup gives up after group_teardown_timeout (60 s). A graceful node shutdown cannot
    show this: it closes the RPC connections before it stops the groups. A migration
    cannot either: its config sync waits for the receiver too.

    Setup: 3 nodes, RF=3, one tablet led by the first node. The third node is stopped,
    ten rows are written, both live nodes take a snapshot, and the third node starts and
    pauses before its stream. With group0 blocked on the third node, so that its own
    group keeps running, the table is dropped. The groups of both live nodes, whichever
    of them sends the snapshot, must be destroyed while the receiver is still paused.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    cql, _ = await manager.get_ready_cql(servers)
    leader, other, follower = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        table = f"{ks}.test"
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v int)")
        group_id = await get_table_raft_group_id(manager, ks, "test")
        await ensure_raft_group_leader_on(manager, leader, group_id)
        await lag_behind_snapshot(manager, [leader, other], follower, group_id, table, range(10))
        follower_log, follower_mark = await start_paused_at(manager, follower, PAUSE_BEFORE_STREAM)
        await manager.server_remove_config_option(follower.server_id, "error_injections_at_startup")

        await manager.api.enable_injection(follower.ip_addr, BLOCK_GROUP0, one_shot=True)
        senders = [leader, other]
        sender_logs = [await manager.server_open_log(server.server_id) for server in senders]
        sender_marks = [await log.mark() for log in sender_logs]
        host = (await wait_for_cql_and_get_hosts(cql, [leader], time.time() + 60))[0]
        # The driver waits for schema agreement, which the blocked third node delays.
        drop = asyncio.ensure_future(cql.run_async(f"DROP TABLE {table}", host=host))
        try:
            for log, mark in zip(sender_logs, sender_marks):
                await log.wait_for(rf"raft server for group id {group_id} is destroyed", from_mark=mark, timeout=50)
            assert not await follower_log.grep(f"{PAUSE_BEFORE_STREAM}: message received", from_mark=follower_mark)
        finally:
            await manager.api.message_injection(follower.ip_addr, PAUSE_BEFORE_STREAM)
            await manager.api.message_injection(follower.ip_addr, BLOCK_GROUP0)
            await drop


async def test_many_lagging_groups(manager: ScyllaClusterManager):
    """Check that a node that was down catches up in every raft group when all of them need
    a snapshot transfer at the same time.

    Idea: a node back from downtime can need a copy for each of its tablets. A transfer
    that finds every slot of its shard taken is refused, and its leader sends its latest
    snapshot on a later heartbeat. Every group must still catch up.

    Setup: 3 nodes, RF=3, 8 tablets. The third node is stopped, 80 rows are written,
    and both live nodes take a snapshot of every group, so the leader of each group
    holds none of the entries the third node misses. The third node is started.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    cql, _ = await manager.get_ready_cql(servers)
    live, follower = servers[:2], servers[2]
    pks = range(80)

    async with new_test_keyspace(manager, keyspace_options(tablets=8)) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            table_id = await manager.get_table_id(ks, table.split('.')[-1])
            rows = await cql.run_async(f"SELECT raft_group_id FROM system.tablets WHERE table_id = {table_id}")
            group_ids = {str(row.raft_group_id) for row in rows}
            assert len(group_ids) == 8

            for group_id in group_ids:
                await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)
            await manager.server_stop_gracefully(follower.server_id, seen_by=live)
            await insert_rows(manager, table, pks)
            for group_id in group_ids:
                for server in live:
                    await read_barrier(manager.api, server.ip_addr, group_id, timeout=60)
                    await trigger_snapshot(manager, server, group_id)

            log = await manager.server_open_log(follower.server_id)
            mark = await log.mark()
            await manager.server_start(follower.server_id)
            for group_id in group_ids:
                await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)

            transferred = {match.group(1) for _, match in await log.grep(TRANSFERRED, from_mark=mark)}
            assert transferred == group_ids
            await check_rows_on(manager, follower, group_ids, table, pks)


@skip_without_injections
async def test_snapshot_transfer_after_alter(manager: ScyllaClusterManager):
    """Check that a receiver with an older schema than the sender's copies a new column
    only after it learned the column, and keeps it through a major compaction.

    Idea: a reader maps an sstable's columns to its schema by name. A receiver whose
    schema lacks a column reads the copied cells of that column as dropped, and a
    compaction would write them out without it. The receiver runs a group0 read barrier
    when the sender's schema version differs from its own, so the copy waits until the
    receiver applied the ALTER.

    Setup: 3 nodes, RF=3, one tablet led by the first node. The third node drops the
    group's append entries and does not apply group0 entries. A column is added, rows
    with the column are written, and the leader takes a snapshot. The transfer to the
    third node must wait for its group0 barrier. Once group0 applies again, the transfer
    completes, the third node is compacted, and read through it as the leader every row
    has the column's value.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)
    leader, _, follower = servers

    async with new_test_keyspace(manager, keyspace_options()) as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as table:
            table_name = table.split('.')[-1]
            group_id = await get_table_raft_group_id(manager, ks, table_name)
            await ensure_raft_group_leader_on(manager, leader, group_id)
            await insert_rows(manager, table, range(5))
            await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)

            await manager.api.enable_injection(follower.ip_addr, DROP_APPENDS, one_shot=False, parameters={'value': group_id})
            await manager.api.enable_injection(follower.ip_addr, BLOCK_GROUP0, one_shot=True)
            log = await manager.server_open_log(follower.server_id)
            mark = await log.mark()
            try:
                await cql.run_async(f"ALTER TABLE {table} ADD extra int", host=hosts[0])
                for pk in range(5, 10):
                    await cql.run_async(f"INSERT INTO {table} (pk, v, extra) VALUES ({pk}, {pk}, {pk * 10})", host=hosts[0])
                await trigger_snapshot(manager, leader, group_id)
                # The follower rejects the next append, which starts the transfer.
                await manager.api.disable_injection(follower.ip_addr, DROP_APPENDS)

                await log.wait_for(r"has schema version \S+ before the copy, running a group0 read barrier", from_mark=mark, timeout=60)
            finally:
                await manager.api.disable_injection(follower.ip_addr, DROP_APPENDS)
                await manager.api.message_injection(follower.ip_addr, BLOCK_GROUP0)

            await log.wait_for(TRANSFERRED, from_mark=mark, timeout=60)
            # group0 stays blocked until the `finally` above, so a copy that skipped the
            # barrier logs its start before the follower learns the column.
            events = await log.grep(rf"Column definitions for {ks}\.{table_name} changed|copying tablet", from_mark=mark)
            assert events and "Column definitions" in events[0][0], \
                f"the copy started before the follower applied the ALTER: {[line for line, _ in events]}"
            await read_barrier(manager.api, follower.ip_addr, group_id, timeout=60)
            await manager.api.keyspace_compaction(follower.ip_addr, ks, table_name)
            host = await leader_host(manager, follower, [group_id])
            for pk in range(10):
                rows = await cql.run_async(f"SELECT v, extra FROM {table} WHERE pk = {pk}", host=host)
                expected = [(pk, pk * 10 if pk >= 5 else None)]
                assert [(row.v, row.extra) for row in rows] == expected, f"pk={pk}: got {rows}"
