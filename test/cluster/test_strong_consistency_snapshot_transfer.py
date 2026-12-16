#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""
Snapshot transfer of strongly consistent tablets, see "Snapshot transfer" in
docs/dev/strong_consistency.md.

Every test has three nodes and a table replicated on all of them: `leader`, the only node
which may lead at first, `follower`, and `receiver`, the replica which gets the snapshot.
The receiver misses some writes, the leader drops the log which holds them, and the
receiver can then be continued only by a snapshot.

The receiver misses the writes in one of two ways. It is stopped, where the test needs it
down or the table has several tablets. Or it stays up and drops the append requests of the
group: it then keeps the injections enabled over the REST API, which a restart loses.

The leader drops its log by a snapshot the test asks for, which keeps no trailing entries.
Only the first test lets the log grow past its threshold instead.

The last tests are of the optimized transfer: a replica which has applied the log up to the
leader's promoted seal gets only the sstables above the seal, and adds them to its data. Their
groups seal only when a test asks for it.
"""

import asyncio
import contextlib
import dataclasses
import glob
import logging
import os
import time
import uuid
from dataclasses import dataclass
from typing import Any, AsyncIterator, Callable, Iterable, Mapping, Sequence

import pytest
from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement

from test.cluster.strong_consistency.config import SC_CMDLINE, SC_FEATURE, boot_sc_cluster, sc_keyspace_opts
from test.cluster.strong_consistency.outcomes import only_during, tolerate_reboot
from test.cluster.strong_consistency.register_workload import RegisterWorkload, check_linearizable, run_workload
from test.cluster.test_strong_consistency import select_rows, wait_for_leader
from test.cluster.test_strong_consistency_seals import CLOCK_OFFSET, HOUR_MS, SEAL_INTERVAL, seal, wait_applied, wait_promoted
from test.cluster.util import ensure_raft_group_leader_on, new_test_keyspace
from test.pylib.internal_types import ServerInfo
from test.pylib.log_browsing import ScyllaLogFile
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_replica, get_tablet_replicas
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts

logger = logging.getLogger(__name__)

# The leader takes a snapshot once its log holds 192K and keeps 128K of the log behind it.
MAX_LOG_SIZE = 256 * 1024
ROW_SIZE = 10 * 1024
ROWS_BEFORE = 10
# Written while a replica is down: far more than the leader keeps in its log.
ROWS_WHILE_DOWN = 150

# Written before the receiver is cut off, and while it is.
EARLIER = range(10)
LATER = range(10, 30)
ALL = {pk: pk for pk in range(30)}

WAIT_S = 120

AVOID_LEADERSHIP = "avoid_being_raft_leader"
DROP_APPENDS = "raft_drop_incoming_append_entries_for_specified_group"
# On the sender: the tablet's sstables are picked, none is sent yet.
SENDER_BEFORE_FILES = "wait_before_tablet_stream_files_after_snapshot"
# On the sender: the receiver has all the files, unsealed and not recorded yet.
SENDER_AFTER_FILES = "tablet_stream_files_end_wait"
# On the receiver, in the order a transfer passes them.
RECEIVER_FETCH = "sc_snapshot_transfer_receiver_fetch"
AFTER_FETCH = "raft_rpc_apply_snapshot_after_transfer"
FAIL_BEFORE_ROW_WRITE = "sc_snapshot_transfer_fail_before_row_write"
FAIL_ROW_FLUSH = "sc_snapshot_transfer_fail_row_flush"
AFTER_ROW_WRITE = "sc_snapshot_transfer_after_row_write"
AFTER_SWAP = "sc_snapshot_transfer_after_swap"
FAIL_SSTABLE_DELETE = "sc_snapshot_transfer_fail_sstable_delete"
# On any node: a major compaction has picked its sstables, and reads none until it is stopped or gets a message.
MAJOR_COMPACTION_WAIT = "major_compaction_wait"

REPLACED = "replaced the tablet's data with the snapshot at"
DELETING_LISTED = "which is recorded as one to delete"

SEAL_INJECTIONS = [
    {"name": "sc_seal_proposer_tick_in_ms", "value": "500"},
    {"name": SEAL_INTERVAL, "value": str(HOUR_MS)},
]
SEALS = {"error_injections_at_startup": SEAL_INJECTIONS}

# On the receiver.
OPTIMIZED = "to add to the tablet's data"
EXTENDED = "extended the tablet's data with the snapshot at"
# On the leader.
SERVED_ABOVE_SEAL = r"serving the snapshot at \S+ to \S+ with (\d+) sstables, those above the promoted seal"

BLOCKED_FOLLOWERS = "scylla_strong_consistency_raft_blocked_followers"
MAX_CONCURRENT_FETCHES = 2

RESTART = "restart"
RESTART_CYCLES = 2
WRITES_WHILE_STOPPED = 20
MIN_WRITES = 100
MIN_READS = 100


@dataclass
class Replicas:
    """A table whose tablets are replicated on the three nodes."""

    manager: ScyllaClusterManager
    ks: str
    table: str
    group_ids: list[str]
    leader: ServerInfo
    follower: ServerInfo
    receiver: ServerInfo

    @property
    def servers(self) -> list[ServerInfo]:
        return [self.leader, self.follower, self.receiver]

    @property
    def group_id(self) -> str:
        [group_id] = self.group_ids
        return group_id

    @property
    def fqtn(self) -> str:
        return f"{self.ks}.{self.table}"


@contextlib.asynccontextmanager
async def replica_group(manager: ScyllaClusterManager, *, tablets: int = 1, table: str = "test",
                        schema: str = "pk int PRIMARY KEY, v int", max_log_size: int | None = None,
                        cmdline: Sequence[str] | None = None,
                        receiver_cmdline: Sequence[str] | None = None,
                        config: Mapping[str, Any] | None = None) -> AsyncIterator[Replicas]:
    config = dict(config or {})
    if max_log_size is not None:
        # A node reads the limits once, before it starts its groups.
        config["error_injections_at_startup"] = [{"name": "sc_raft_max_log_size", "value": str(max_log_size)}]
    if receiver_cmdline is None:
        servers, cql = await boot_sc_cluster(manager, num_nodes=3, config=config, cmdline=cmdline)
    else:
        servers, cql = await boot_sc_cluster(manager, num_nodes=2, config=config, cmdline=cmdline)
        # In the rack the two don't have.
        servers.append(await manager.server_add(config=SC_FEATURE.get_cluster_cfg(config), cmdline=SC_CMDLINE + list(receiver_cmdline),
                                                property_file={"dc": "my_dc", "rack": "rack3"}))
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    leader, follower, receiver = servers

    # Before the table exists: the first election of a group must not pick another node.
    for server in (follower, receiver):
        await manager.api.enable_injection(server.ip_addr, AVOID_LEADERSHIP, one_shot=False)

    async with new_test_keyspace(manager, sc_keyspace_opts(replication_factor=3, initial_tablets=tablets)) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.{table} ({schema})")
        table_id = await manager.get_table_id(ks, table)
        rows = await cql.run_async(f"SELECT raft_group_id FROM system.tablets WHERE table_id = {table_id}")
        group_ids = [str(row.raft_group_id) for row in rows]
        assert len(group_ids) == tablets
        leader_id = await manager.get_host_id(leader.server_id)
        for group_id in group_ids:
            await wait_for_leader(manager, leader, group_id, expected_host_id=leader_id)

        yield Replicas(manager, ks, table, group_ids, leader, follower, receiver)

        # The keyspace is dropped at the end of the block, which needs the whole cluster.
        running = {server.server_id for server in await manager.running_servers()}
        for server in servers:
            if server.server_id not in running:
                await manager.server_start(server.server_id)
        await manager.get_ready_cql(servers)


def leader_host(r: Replicas):
    """Statements go there rather than to a node the driver picks, which may be the receiver."""
    host = r.manager.get_cql().cluster.metadata.get_host(r.leader.ip_addr)
    assert host is not None, f"the driver does not know {r.leader.ip_addr}"
    return host


async def write(r: Replicas, pks: Iterable[int], value: Callable[[int], Any] = lambda pk: pk) -> None:
    cql = r.manager.get_cql()
    host = leader_host(r)
    insert = cql.prepare(f"INSERT INTO {r.fqtn} (pk, v) VALUES (?, ?)")
    for pk in pks:
        await cql.run_async(insert.bind([pk, value(pk)]), host=host)


async def cut_off(r: Replicas) -> None:
    """The receiver stays up and takes no entries of the group any more."""
    await r.manager.api.enable_injection(r.receiver.ip_addr, DROP_APPENDS, one_shot=False,
                                         parameters={"value": r.group_id})


async def start_transfer(r: Replicas, snapshot_on: Sequence[ServerInfo] | None = None) -> tuple[ScyllaLogFile, int]:
    """Make the leader drop the log the receiver needs, and let the receiver hear of it:
    by starting it, or by letting the group's entries through again. Returns the
    receiver's log and a mark in it from before the transfer."""
    log = await r.manager.server_open_log(r.receiver.server_id)
    mark = await log.mark()
    for server in snapshot_on or [r.leader]:
        for group_id in r.group_ids:
            await r.manager.api.client.post(f"/raft/trigger_snapshot/{group_id}", host=server.ip_addr)
    if r.receiver.server_id in {server.server_id for server in await r.manager.running_servers()}:
        await r.manager.api.disable_injection(r.receiver.ip_addr, DROP_APPENDS)
    else:
        await r.manager.server_start(r.receiver.server_id)
    return log, mark


async def start_transfer_with(r: Replicas, injection: str, *, on: ServerInfo | None = None,
                              one_shot: bool = False) -> tuple[ScyllaLogFile, int]:
    """Write EARLIER, cut the receiver off, write LATER and start the transfer with
    `injection` enabled on the node `on`, the receiver by default."""
    await write(r, EARLIER)
    # A follower hears that an entry is committed with the leader's next message, which the cut-off would drop.
    await read_barrier(r.manager.api, r.receiver.ip_addr, r.group_id)
    await cut_off(r)
    await write(r, LATER)
    await r.manager.api.enable_injection((on or r.receiver).ip_addr, injection, one_shot=one_shot)
    return await start_transfer(r)


async def restart(r: Replicas, server: ServerInfo, *, kill: bool) -> int:
    """Returns a mark in the server's log from before the restart."""
    log = await r.manager.server_open_log(server.server_id)
    mark = await log.mark()
    if kill:
        await r.manager.server_stop(server.server_id, convict=False)
    else:
        await r.manager.server_stop_gracefully(server.server_id)
    await r.manager.server_start(server.server_id)
    return mark


async def lead_on(r: Replicas, server: ServerInfo) -> None:
    """Make `server` the leader of every group, and the only node which may lead."""
    for other in r.servers:
        if other.server_id != server.server_id:
            await r.manager.api.enable_injection(other.ip_addr, AVOID_LEADERSHIP, one_shot=False)
    await r.manager.api.disable_injection(server.ip_addr, AVOID_LEADERSHIP)
    for group_id in r.group_ids:
        await ensure_raft_group_leader_on(r.manager, server, group_id, timeout_seconds=WAIT_S)


def generation_name(generation: uuid.UUID) -> str:
    """An sstable generation as it is written in file names, see fmt::formatter<sstables::generation_type>."""
    def base36(n: int) -> str:
        digits = ""
        while n:
            n, digit = divmod(n, 36)
            digits = "0123456789abcdefghijklmnopqrstuvwxyz"[digit] + digits
        return digits

    seconds, decimicros = divmod(generation.time, 10_000_000)
    days, seconds = divmod(seconds, 24 * 3600)
    lsb = int.from_bytes(generation.bytes[8:], "big")
    return f"{base36(days):0>4}_{base36(seconds):0>4}_{base36(decimicros):0>5}{base36(lsb):0>13}"


async def sstables_on_disk(r: Replicas, server: ServerInfo, *, sealed_only: bool = False) -> set[str]:
    """The generations of the sstables in the table's directory on `server`, sealed or not."""
    workdir = await r.manager.server_get_workdir(server.server_id)
    files = glob.glob(os.path.join(workdir, "data", r.ks, f"{r.table}-*", "*-TOC.txt" if sealed_only else "*-Data.db"))
    return {os.path.basename(f).split("-")[1] for f in files}


async def sstables_to_delete(r: Replicas, server: ServerInfo) -> set[str]:
    """The generations on the lists of sstables to delete of the groups on `server`."""
    cql, [host] = await r.manager.get_ready_cql([server])
    rows = await cql.run_async("SELECT sstables_to_delete FROM system.raft_groups", host=host)
    return {generation_name(generation) for row in rows for generation in row.sstables_to_delete or ()}


async def table_sstables(r: Replicas, server: ServerInfo) -> set[str]:
    info = await r.manager.api.get_sstable_info(server.ip_addr, r.ks, r.table)
    return {str(sstable["generation"]) for entry in info for sstable in entry.get("sstables", [])}


async def check_no_stray_sstables(r: Replicas, server: ServerInfo) -> None:
    """Every sealed sstable in the table's directory on `server` is the table's or is on a
    list of sstables to delete: nothing else deletes it, and the next start would load it.
    An unsealed one, which a failed stream leaves, is removed by the next start."""
    async def none_left():
        on_disk = await sstables_on_disk(r, server, sealed_only=True)
        stray = on_disk - await table_sstables(r, server) - await sstables_to_delete(r, server)
        if stray:
            logger.info("Stray sstables on %s: %s", server.ip_addr, stray)
        return None if stray else True
    # An sstable which is deleted loses its files in the background.
    await wait_for(none_left, time.time() + 60, label=f"no stray sstables of {r.fqtn} on {server.ip_addr}")


async def wait_for_no_sstables(r: Replicas, server: ServerInfo) -> None:
    async def none_left():
        on_disk = await sstables_on_disk(r, server)
        if on_disk:
            logger.info("Sstables of %s on %s: %s", r.fqtn, server.ip_addr, on_disk)
        return None if on_disk else True
    await wait_for(none_left, time.time() + 60, label=f"no sstables of {r.fqtn} on {server.ip_addr}")


async def check_replica(r: Replicas, server: ServerInfo, expected: Mapping[int, Any]):
    """What every test checks on the replica which got a snapshot: as the leader, which
    reads its own data, it serves `expected` (None for a row which must not be there),
    and it has no stray sstables. Returns the session and the server's host."""
    await lead_on(r, server)
    cql, [host] = await r.manager.get_ready_cql([server])
    select = cql.prepare(f"SELECT v FROM {r.fqtn} WHERE pk = ?")
    for pk, value in expected.items():
        rows = await select_rows(cql, select.bind([pk]), host=host)
        if value is None:
            assert not rows, f"{server.ip_addr} serves the row {pk}, which must not be there"
        else:
            assert len(rows) == 1 and rows[0].v == value, f"wrong row for pk {pk} on {server.ip_addr}"
    await check_no_stray_sstables(r, server)
    return cql, host


async def read_own(r: Replicas, host, pk: int):
    """What the replica on `host` holds of the row, None for no row: a read at ONE is
    served from the replica's own data, whatever it has applied."""
    select = SimpleStatement(f"SELECT v FROM {r.fqtn} WHERE pk = {pk}", consistency_level=ConsistencyLevel.ONE)
    rows = await r.manager.get_cql().run_async(select, host=host)
    return rows[0].v if rows else None


async def wait_for_replaced(log: ScyllaLogFile, mark: int, tablets: int) -> None:
    async def all_replaced():
        return True if len(await log.grep(REPLACED, from_mark=mark)) >= tablets else None
    await wait_for(all_replaced, time.time() + WAIT_S, label="every tablet to get its snapshot")


async def wait_for_snapshots_sent(r: Replicas, groups: int) -> None:
    """The leader waits for a follower to take a snapshot in `groups` groups of the table."""
    labels = {"ks": r.ks, "cf": r.table}

    async def all_sent():
        metrics = await r.manager.metrics.query(r.leader.ip_addr, names=[BLOCKED_FOLLOWERS], labels=labels)
        return True if metrics.get(BLOCKED_FOLLOWERS, labels | {"reason": "snapshot"}) == groups else None
    await wait_for(all_sent, time.time() + WAIT_S, label="every group to send its snapshot")


async def seal_and_promote(r: Replicas) -> None:
    """Seal the group's data on its leader and wait until the seal is promoted, which takes
    every replica to apply it."""
    cql = r.manager.get_cql()
    host = leader_host(r)
    idx = await seal(r.manager, cql, r.servers, host, r.group_id)
    await wait_promoted(cql, host, r.group_id, idx)


async def fall_behind(r: Replicas) -> None:
    """EARLIER is written below a promoted seal. The receiver applies the seal, is cut off,
    and misses LATER."""
    await write(r, EARLIER)
    await seal_and_promote(r)
    await read_barrier(r.manager.api, r.receiver.ip_addr, r.group_id)
    await cut_off(r)
    await write(r, LATER)



@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_replica_catches_up_from_a_snapshot(manager: ScyllaClusterManager):
    """A replica which was down while the leader dropped the part of the log it needs
    gets the tablet's data by a snapshot transfer, and can then serve it as the leader."""
    def value(pk: int) -> bytes:
        return pk.to_bytes(4, "big") * (ROW_SIZE // 4)

    async with replica_group(manager, schema="pk int PRIMARY KEY, v blob", max_log_size=MAX_LOG_SIZE) as r:
        await write(r, range(ROWS_BEFORE), value)

        logger.info("Stopping %s and writing past what the leader keeps in its log", r.receiver.ip_addr)
        await manager.server_stop_gracefully(r.receiver.server_id)
        await write(r, range(ROWS_BEFORE, ROWS_BEFORE + ROWS_WHILE_DOWN), value)

        log = await manager.server_open_log(r.receiver.server_id)
        mark = await log.mark()
        await manager.server_start(r.receiver.server_id)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, {pk: value(pk) for pk in range(ROWS_BEFORE + ROWS_WHILE_DOWN)})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_deleted_rows(manager: ScyllaClusterManager):
    """Rows are deleted while a replica is down. The snapshot replaces the replica's data,
    so it must not serve them afterwards: its own sstables, which hold the rows and no
    tombstone, have to go."""
    async with replica_group(manager) as r:
        await write(r, ALL)
        await manager.server_stop_gracefully(r.receiver.server_id)
        cql = manager.get_cql()
        for pk in EARLIER:
            await cql.run_async(f"DELETE FROM {r.fqtn} WHERE pk = {pk}", host=leader_host(r))

        log, mark = await start_transfer(r)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, ALL | {pk: None for pk in EARLIER})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_truncated_table(manager: ScyllaClusterManager):
    """The table is truncated while a replica misses the group's entries. The snapshot
    carries the truncate record with the data, and no row from before the truncate comes
    back on the replica. A truncate needs every node up, so the replica is not stopped."""
    async with replica_group(manager) as r:
        await write(r, EARLIER)
        await cut_off(r)
        await write(r, LATER)
        await manager.get_cql().run_async(f"TRUNCATE TABLE {r.fqtn}", host=leader_host(r))
        after = range(100, 110)
        await write(r, after)

        log, mark = await start_transfer(r)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, {pk: None for pk in ALL} | {pk: pk for pk in after})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_refused_below_truncate(manager: ScyllaClusterManager):
    """The table is truncated after the leader offered its snapshot and before the replica
    asks for the data. The data is then past the truncate and the snapshot's index is not:
    a replica which stored it would apply the truncate again and drop what it has just
    received. The leader refuses, takes a snapshot above the truncate and the replica gets
    that one."""
    async with replica_group(manager) as r:
        log, mark = await start_transfer_with(r, RECEIVER_FETCH, one_shot=True)
        await manager.api.wait_for_injection_enter(r.receiver.ip_addr, RECEIVER_FETCH)

        leader_log = await manager.server_open_log(r.leader.server_id)
        leader_mark = await leader_log.mark()
        await manager.get_cql().run_async(f"TRUNCATE TABLE {r.fqtn}", host=leader_host(r))
        after = range(100, 110)
        await write(r, after)
        await manager.api.message_injection(r.receiver.ip_addr, RECEIVER_FETCH)

        # The refusal comes back to the leader as the failure of its transfer.
        await leader_log.wait_for("below the truncate at", from_mark=leader_mark, timeout=WAIT_S)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, {pk: None for pk in ALL} | {pk: pk for pk in after})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_writes_during_transfer(manager: ScyllaClusterManager):
    """Writes go on while the data is on its way. The sstables which are sent don't hold
    them, so the replica has to get them from the log, on top of the snapshot."""
    async with replica_group(manager) as r:
        log, mark = await start_transfer_with(r, SENDER_BEFORE_FILES, on=r.leader, one_shot=True)
        await manager.api.wait_for_injection_enter(r.leader.ip_addr, SENDER_BEFORE_FILES)

        during = range(100, 120)
        await write(r, during)
        await manager.api.message_injection(r.leader.ip_addr, SENDER_BEFORE_FILES)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, ALL | {pk: pk for pk in during})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_lets_tablets_move(manager: ScyllaClusterManager):
    """A tablet of another table moves while the leader sends a snapshot. A move waits until
    every node has dropped the old versions of the token metadata, so a leader which kept
    one for the transfer, which can take minutes, would hold up every move in the cluster."""
    async with replica_group(manager) as r:
        await manager.disable_tablet_balancing()
        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                                              " AND tablets = {'initial': 1}") as ks:
            await manager.get_cql().run_async(f"CREATE TABLE {ks}.other (pk int PRIMARY KEY)")
            host_id, shard = await get_tablet_replica(manager, r.leader, ks, "other", 0)

            log, mark = await start_transfer_with(r, SENDER_BEFORE_FILES, on=r.leader, one_shot=True)
            await manager.api.wait_for_injection_enter(r.leader.ip_addr, SENDER_BEFORE_FILES)

            # To the other shard of its node.
            await asyncio.wait_for(manager.api.move_tablet(
                r.leader.ip_addr, ks, "other", host_id, shard, host_id, 1 - shard, 0), timeout=30)

            await manager.api.message_injection(r.leader.ip_addr, SENDER_BEFORE_FILES)
            await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_added_column(manager: ScyllaClusterManager):
    """A column is added while a replica is down. The sstables it receives have the
    column, and it serves the column's values."""
    async with replica_group(manager) as r:
        await write(r, EARLIER)
        await manager.server_stop_gracefully(r.receiver.server_id)
        cql = manager.get_cql()
        await cql.run_async(f"ALTER TABLE {r.fqtn} ADD w int", host=leader_host(r))
        for pk in LATER:
            await cql.run_async(f"INSERT INTO {r.fqtn} (pk, v, w) VALUES ({pk}, {pk}, {pk + 1})", host=leader_host(r))

        log, mark = await start_transfer(r)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        cql, host = await check_replica(r, r.receiver, ALL)
        for pk in LATER:
            rows = await select_rows(cql, f"SELECT w FROM {r.fqtn} WHERE pk = {pk}", host=host)
            assert len(rows) == 1 and rows[0].w == pk + 1, f"wrong value of the new column for pk {pk}"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_several_tablets(manager: ScyllaClusterManager):
    """A node which was down needs a snapshot for each of its tablets at once. All of them
    catch up, and the node fetches no more than two snapshots at a time: nothing else
    paces the transfers. One shard per node, since the limit is a shard's."""
    tablets = 8
    async with replica_group(manager, tablets=tablets, cmdline=["--smp", "1"]) as r:
        rows = {pk: pk for pk in range(300)}
        await write(r, range(60))
        await manager.server_stop_gracefully(r.receiver.server_id)
        await write(r, range(60, 300))

        # Holds every transfer the receiver starts.
        await manager.api.enable_injection(r.leader.ip_addr, SENDER_BEFORE_FILES, one_shot=False)
        log, mark = await start_transfer(r)

        labels = {"ks": r.ks, "cf": r.table}

        async def all_groups_send_a_snapshot():
            metrics = await manager.metrics.query(r.leader.ip_addr, names=[BLOCKED_FOLLOWERS], labels=labels)
            return True if metrics.get(BLOCKED_FOLLOWERS, labels | {"reason": "snapshot"}) == tablets else None
        await wait_for(all_groups_send_a_snapshot, time.time() + WAIT_S, label="every group to send its snapshot")
        await manager.api.wait_for_injection_enter(r.leader.ip_addr, SENDER_BEFORE_FILES, threshold=MAX_CONCURRENT_FETCHES)
        fetches = await manager.api.get_injection_enter_count(r.leader.ip_addr, SENDER_BEFORE_FILES)
        assert fetches == MAX_CONCURRENT_FETCHES, f"{fetches} snapshots are fetched at once"

        await manager.api.disable_injection(r.leader.ip_addr, SENDER_BEFORE_FILES)

        async def all_replaced():
            return True if len(await log.grep(REPLACED, from_mark=mark)) == tablets else None
        await wait_for(all_replaced, time.time() + WAIT_S, label="every tablet to get its snapshot")

        await check_replica(r, r.receiver, rows)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_linearizability(manager: ScyllaClusterManager, tmp_path, scale_timeout):
    """Clients read and write registers while a follower is stopped, left behind the
    leader's log and started again, twice, so that it recovers by a snapshot each time.
    The history has to be linearizable: a snapshot must lose no acknowledged write and
    bring back none which was overwritten."""
    timeout = scale_timeout(WAIT_S)
    async with replica_group(manager, table="main", schema="pk int PRIMARY KEY, c int") as r:
        cql = manager.get_cql()
        workload = RegisterWorkload(ks=r.ks, exception_policy=only_during(RESTART, tolerate_reboot))
        workload.prepare(cql)
        cycles = 0

        async def restarter() -> None:
            nonlocal cycles
            try:
                while cycles < RESTART_CYCLES and not workload.stop_event.is_set():
                    async with workload.disruption_window(RESTART):
                        await manager.server_stop_gracefully(r.receiver.server_id)
                        stopped_ns = time.monotonic_ns()

                        async def written():
                            stats = workload.stats(within_ns=(stopped_ns, time.monotonic_ns()))
                            return True if stats.write_ok >= WRITES_WHILE_STOPPED else None
                        await wait_for(written, time.time() + timeout, label="writes while the follower is down")

                        log, mark = await start_transfer(r)
                        await log.wait_for(REPLACED, from_mark=mark, timeout=timeout)
                        # The driver reconnects to the node on its own schedule.
                        await wait_for_cql_and_get_hosts(cql, r.servers, time.time() + timeout)
                    cycles += 1
                # The run ends once the history has what is asked of it below.
                while not workload.stop_event.is_set():
                    stats = workload.stats()
                    if stats.write_ok >= MIN_WRITES and stats.reads >= MIN_READS:
                        break
                    await asyncio.sleep(0.1)
            finally:
                workload.stop_event.set()

        task_errors = await run_workload(workload, cql, scale_timeout(600), disruptors=[("restarter", restarter)])
        logger.info("Stats: %s | restart cycles=%d", workload.stats_line(), cycles)
        assert not task_errors, f"Task(s) failed with unexpected exceptions (seed={workload.seed}): {task_errors}"
        assert cycles == RESTART_CYCLES
        workload.assert_progress(min_writes=MIN_WRITES, min_reads=MIN_READS)

        await check_linearizable(workload, output_dir=tmp_path / "porcupine-checker-output")


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_receiver_crashes_during_fetch(manager: ScyllaClusterManager):
    """The receiver crashes with the files of a snapshot on disk, not sealed and not
    recorded yet. The next start must delete them, and the transfer which follows it
    gives the replica its data."""
    async with replica_group(manager) as r:
        await start_transfer_with(r, SENDER_AFTER_FILES, on=r.leader)
        await manager.api.wait_for_injection_enter(r.leader.ip_addr, SENDER_AFTER_FILES)
        unsealed = await sstables_on_disk(r, r.receiver) - await sstables_on_disk(r, r.receiver, sealed_only=True)
        assert unsealed, "the fetch left nothing unsealed on disk"

        log = await manager.server_open_log(r.receiver.server_id)
        mark = await log.mark()
        await manager.server_stop(r.receiver.server_id, convict=False)
        await manager.api.disable_injection(r.leader.ip_addr, SENDER_AFTER_FILES)
        await manager.server_start(r.receiver.server_id)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        left = unsealed & await sstables_on_disk(r, r.receiver)
        assert not left, f"the start left the unsealed sstables {left}"
        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_receiver_crashes_after_fetch(manager: ScyllaClusterManager):
    """The receiver crashes after it fetched a snapshot and before raft stored it. The
    received sstables are sealed by then, and only the group's list of sstables to delete
    keeps the next start from loading them beside the tablet's own data."""
    async with replica_group(manager) as r:
        await start_transfer_with(r, AFTER_FETCH)
        await manager.api.wait_for_injection_enter(r.receiver.ip_addr, AFTER_FETCH)
        assert await sstables_to_delete(r, r.receiver), "the received sstables are not recorded"

        log = await manager.server_open_log(r.receiver.server_id)
        mark = await restart(r, r.receiver, kill=True)
        await log.wait_for(DELETING_LISTED, from_mark=mark, timeout=WAIT_S)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("pause", [AFTER_ROW_WRITE, AFTER_SWAP], ids=["before_swap", "after_swap"])
async def test_sc_snapshot_transfer_receiver_crashes_after_row_write(manager: ScyllaClusterManager, pause: str):
    """The receiver crashes after the row of the group made the snapshot its own: before
    the tablet's sstables are swapped, or after it and before the old ones are deleted.
    Either way the next start has to delete the old sstables, which the row lists, and
    load the received ones as the tablet's data."""
    async with replica_group(manager) as r:
        await start_transfer_with(r, pause)
        await manager.api.wait_for_injection_enter(r.receiver.ip_addr, pause)

        log = await manager.server_open_log(r.receiver.server_id)
        mark = await restart(r, r.receiver, kill=True)
        await log.wait_for(DELETING_LISTED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_sender_dies(manager: ScyllaClusterManager):
    """The leader dies while it sends the data. The fetch fails on the receiver and leaves
    nothing behind, and the next leader, which dropped that part of its log too, sends
    its own snapshot."""
    async with replica_group(manager) as r:
        await write(r, EARLIER)
        await cut_off(r)
        await write(r, LATER)
        await manager.api.enable_injection(r.leader.ip_addr, SENDER_BEFORE_FILES, one_shot=False)
        log, mark = await start_transfer(r, snapshot_on=[r.follower, r.leader])
        await manager.api.wait_for_injection_enter(r.leader.ip_addr, SENDER_BEFORE_FILES)

        await manager.api.disable_injection(r.follower.ip_addr, AVOID_LEADERSHIP)
        await manager.server_stop(r.leader.server_id, convict=True)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await manager.server_start(r.leader.server_id)
        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_leader_changes(manager: ScyllaClusterManager):
    """The leadership moves while the old leader sends the data. Whether raft takes the
    old leader's snapshot or the new leader sends another one, the receiver ends with the
    data and with no sstables of a snapshot it did not use."""
    async with replica_group(manager) as r:
        await write(r, EARLIER)
        await cut_off(r)
        await write(r, LATER)
        await manager.api.enable_injection(r.leader.ip_addr, SENDER_BEFORE_FILES, one_shot=False)
        log, mark = await start_transfer(r, snapshot_on=[r.follower, r.leader])
        await manager.api.wait_for_injection_enter(r.leader.ip_addr, SENDER_BEFORE_FILES)

        await lead_on(r, r.follower)
        await manager.api.disable_injection(r.leader.ip_addr, SENDER_BEFORE_FILES)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_tablet_leaves_receiver(manager: ScyllaClusterManager):
    """The tablet is migrated away from a replica whose group still has sstables on its
    list: the ones a snapshot replaced, which could not be deleted. Nothing but the list
    knows them, so the teardown of the group has to delete them before it erases the row
    with the list. Nothing of the table is left on the node, also after a restart."""
    async with replica_group(manager) as r:
        await manager.disable_tablet_balancing()
        # In the receiver's rack, to take the replica over.
        spare = await manager.server_add(config=SC_FEATURE.get_cluster_cfg({"error_injections_at_startup": [AVOID_LEADERSHIP]}),
                                         cmdline=SC_CMDLINE, property_file={"dc": "my_dc", "rack": "rack3"})

        log, mark = await start_transfer_with(r, FAIL_SSTABLE_DELETE, one_shot=True)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)
        left = await sstables_to_delete(r, r.receiver)
        assert left and left <= await sstables_on_disk(r, r.receiver), f"the replaced sstables are not kept on the list: {left}"

        receiver_id = await manager.get_host_id(r.receiver.server_id)
        replicas = await get_tablet_replicas(manager, r.leader, r.ks, r.table, 0)
        shard = next(shard for host_id, shard in replicas if host_id == receiver_id)
        await asyncio.wait_for(manager.api.move_tablet(
            r.leader.ip_addr, r.ks, r.table, receiver_id, shard, await manager.get_host_id(spare.server_id), 0, 0), timeout=WAIT_S)

        await wait_for_no_sstables(r, r.receiver)
        cql, [host] = await manager.get_ready_cql([r.receiver])

        async def row_gone():
            rows = await cql.run_async("SELECT group_id FROM system.raft_groups", host=host)
            return True if r.group_id not in {str(row.group_id) for row in rows} else None
        await wait_for(row_gone, time.time() + 60, label=f"the row of group {r.group_id} to be erased")

        await restart(r, r.receiver, kill=False)
        await wait_for_no_sstables(r, r.receiver)

        cql, _ = await manager.get_ready_cql([*r.servers, spare])
        for pk, value in ALL.items():
            rows = await select_rows(cql, f"SELECT v FROM {r.fqtn} WHERE pk = {pk}")
            assert len(rows) == 1 and rows[0].v == value, f"wrong row for pk {pk} after the migration"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_table_dropped(manager: ScyllaClusterManager):
    """The table is dropped while the receiver holds a fetched snapshot raft has not
    stored. The drop finishes, the nodes stop cleanly afterwards, and the received
    sstables are not left behind in the directory of the dropped table."""
    async with replica_group(manager) as r:
        log, mark = await start_transfer_with(r, AFTER_FETCH)
        await manager.api.wait_for_injection_enter(r.receiver.ip_addr, AFTER_FETCH)

        drop = manager.get_cql().run_async(f"DROP TABLE {r.fqtn}", host=leader_host(r))
        # The teardown of the group waits for the transfer.
        await log.wait_for(rf"abort\(\): Aborting state machine for group {r.group_id}", from_mark=mark, timeout=WAIT_S)
        await manager.api.message_injection(r.receiver.ip_addr, AFTER_FETCH)
        await asyncio.wait_for(drop, timeout=WAIT_S)

        await wait_for_no_sstables(r, r.receiver)
        for server in (r.receiver, r.leader):
            await restart(r, server, kill=False)
        await wait_for_no_sstables(r, r.receiver)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_shutdown_during_fetch(manager: ScyllaClusterManager):
    """The receiver is shut down while a fetch of a snapshot is held where only the stop of
    its group can end it. The shutdown must abort the fetch and finish. The transfer runs
    again once the node is back."""
    async with replica_group(manager) as r:
        log, _ = await start_transfer_with(r, RECEIVER_FETCH)
        await manager.api.wait_for_injection_enter(r.receiver.ip_addr, RECEIVER_FETCH)

        mark = await restart(r, r.receiver, kill=False)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_shutdown_during_retries(manager: ScyllaClusterManager):
    """Replacing the tablet's data keeps failing before the row is written, and raft's io
    fiber retries it. A shutdown must end the retries, delete the fetched sstables and
    finish. The transfer runs again once the node is back."""
    async with replica_group(manager) as r:
        log, mark = await start_transfer_with(r, FAIL_BEFORE_ROW_WRITE)
        await log.wait_for("failed to replace the tablet's data with the snapshot at", from_mark=mark, timeout=WAIT_S)

        mark = await restart(r, r.receiver, kill=False)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_shutdown_after_row_write(manager: ScyllaClusterManager):
    """A shutdown is asked for while the replacement is between the row write and the
    swap. The replacement can't be given up there, so the stop of the group has to wait
    for it, and must not deadlock with it. The replica has the snapshot's data after
    the restart."""
    async with replica_group(manager) as r:
        log, mark = await start_transfer_with(r, AFTER_ROW_WRITE)
        await manager.api.wait_for_injection_enter(r.receiver.ip_addr, AFTER_ROW_WRITE)

        stop = asyncio.create_task(manager.server_stop_gracefully(r.receiver.server_id))
        await log.wait_for(rf"abort\(\): Aborting state machine for group {r.group_id}", from_mark=mark, timeout=WAIT_S)
        await manager.api.message_injection(r.receiver.ip_addr, AFTER_ROW_WRITE)
        await stop
        assert await log.grep(REPLACED, from_mark=mark), "the node stopped before the tablet's data was replaced"

        await manager.server_start(r.receiver.server_id)
        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("injection, failure", [
    (FAIL_BEFORE_ROW_WRITE, "failed to replace the tablet's data with the snapshot at"),
    (FAIL_ROW_FLUSH, "failed to flush the row for the snapshot at"),
], ids=["before_row_write", "row_flush"])
async def test_sc_snapshot_transfer_retries(manager: ScyllaClusterManager, injection: str, failure: str):
    """Replacing the tablet's data fails once: before the row is written, where the whole
    replacement is tried again, or in the flush of the row, which is repeated alone
    because the row may be on disk already. Raft must not go on without the data, so both
    are retried until they succeed."""
    async with replica_group(manager) as r:
        log, mark = await start_transfer_with(r, injection, one_shot=True)
        failed, _ = await log.wait_for(failure, from_mark=mark, timeout=WAIT_S)
        await log.wait_for(REPLACED, from_mark=failed, timeout=WAIT_S)

        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_sstable_delete_fails(manager: ScyllaClusterManager):
    """Deleting the sstables which the snapshot replaced fails. The replica has the new
    data all the same, the old sstables stay on the group's list, and the next start
    deletes them instead of loading them."""
    async with replica_group(manager) as r:
        log, mark = await start_transfer_with(r, FAIL_SSTABLE_DELETE, one_shot=True)
        failed, _ = await log.wait_for("failed to clean up the sstables replaced by the snapshot at", from_mark=mark, timeout=WAIT_S)
        await log.wait_for(REPLACED, from_mark=failed, timeout=WAIT_S)

        await check_replica(r, r.receiver, ALL)
        left = await sstables_to_delete(r, r.receiver)
        assert left and left <= await sstables_on_disk(r, r.receiver), f"the replaced sstables are not kept on the list: {left}"

        mark = await restart(r, r.receiver, kill=False)
        await log.wait_for(DELETING_LISTED, from_mark=mark, timeout=WAIT_S)
        await check_replica(r, r.receiver, ALL)
        assert not await sstables_to_delete(r, r.receiver)
        assert not left & await sstables_on_disk(r, r.receiver), "the replaced sstables are still on disk"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_unflushed_writes(manager: ScyllaClusterManager):
    """The receiver holds its rows only in memtables when the snapshot arrives. The swap
    replaces sstables, so the memtables have to end up in the set which is replaced: a row
    left in one would be served beside the snapshot. The leader truncates the table and
    writes some of the rows again, since a delete or an overwrite alone would hide a row
    which survived, by its tombstone or its newer timestamp."""
    async with replica_group(manager) as r:
        await write(r, EARLIER)
        await read_barrier(manager.api, r.receiver.ip_addr, r.group_id)
        await cut_off(r)
        await manager.get_cql().run_async(f"TRUNCATE TABLE {r.fqtn}", host=leader_host(r))
        again = range(5, 10)
        await write(r, again, lambda pk: pk + 1000)

        # Nothing flushed them: a seal, which would, comes a minute after the first write at the earliest.
        _, [host] = await manager.get_ready_cql([r.receiver])
        for pk in EARLIER:
            assert await read_own(r, host, pk) == pk, f"the receiver does not hold the row {pk}"
        assert not await table_sstables(r, r.receiver), "the receiver's rows are not only in memtables"

        log, mark = await start_transfer(r)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, {pk: None for pk in EARLIER} | {pk: pk + 1000 for pk in again})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_reads_during_swap(manager: ScyllaClusterManager):
    """The receiver serves reads of its own data while the snapshot replaces it. Every read
    succeeds and returns the row as it was before the transfer or as the snapshot has it:
    the old one until the swap, the new one after it, and for a row never the old one
    after the new. The order holds per row: the cache is switched over key by key."""
    deleted, overwritten = range(5), range(5, 10)
    old = {pk: pk for pk in EARLIER} | {pk: None for pk in LATER}
    new = {pk: None for pk in deleted} | {pk: pk + 1000 for pk in overwritten} | {pk: pk for pk in LATER}
    async with replica_group(manager) as r:
        await write(r, EARLIER)
        await read_barrier(manager.api, r.receiver.ip_addr, r.group_id)
        await cut_off(r)
        for pk in deleted:
            await manager.get_cql().run_async(f"DELETE FROM {r.fqtn} WHERE pk = {pk}", host=leader_host(r))
        await write(r, overwritten, lambda pk: pk + 1000)
        await write(r, LATER)

        _, [host] = await manager.get_ready_cql([r.receiver])
        seen: list[tuple[int, int | None]] = []
        stop = asyncio.Event()

        async def read() -> None:
            while not stop.is_set():
                for pk in old:
                    seen.append((pk, await read_own(r, host, pk)))
        reads = asyncio.create_task(read())

        async def read_round() -> int:
            """Wait until every row was read by reads which started after the call, and return
            the index of the first of them in `seen`."""
            first = len(seen) + 1

            async def done():
                if reads.done():
                    reads.result()
                return True if len(seen) >= first + len(old) else None
            await wait_for(done, time.time() + 60, label="a round of reads on the receiver")
            return first

        try:
            for pause in (AFTER_ROW_WRITE, AFTER_SWAP):
                await manager.api.enable_injection(r.receiver.ip_addr, pause, one_shot=False)
            log, mark = await start_transfer(r)

            await manager.api.wait_for_injection_enter(r.receiver.ip_addr, AFTER_ROW_WRITE)
            await read_round()
            before_swap = len(seen)
            await manager.api.message_injection(r.receiver.ip_addr, AFTER_ROW_WRITE)

            await manager.api.wait_for_injection_enter(r.receiver.ip_addr, AFTER_SWAP)
            after_swap = await read_round()
            await manager.api.message_injection(r.receiver.ip_addr, AFTER_SWAP)

            await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)
            await read_round()
            stop.set()
            await reads
        finally:
            reads.cancel()
            # A pause left armed would hold the table until it times out.
            for pause in (AFTER_ROW_WRITE, AFTER_SWAP):
                await manager.api.disable_injection(r.receiver.ip_addr, pause)

        swapped = set()
        for i, (pk, v) in enumerate(seen):
            assert v in (old[pk], new[pk]), f"read {i} of the row {pk} returned {v}, which the row never held"
            if v == new[pk]:
                assert i >= before_swap, f"read {i} of the row {pk} returned the snapshot's data before the swap"
                swapped.add(pk)
            else:
                assert i < after_swap, f"read {i} of the row {pk} returned the old data after the swap"
                assert pk not in swapped, f"read {i} of the row {pk} returned the old data after a read of the new"

        await check_replica(r, r.receiver, new)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_twice(manager: ScyllaClusterManager):
    """The same replica falls behind twice and gets a snapshot each time. The second one
    replaces the sstables of the first, as the first replaced the replica's own: nothing of
    the first transfer is left on the list, in the tablet or on disk. The table is truncated
    in between, so a row of the first snapshot which stayed would be served."""
    async with replica_group(manager) as r:
        await write(r, EARLIER)
        await read_barrier(manager.api, r.receiver.ip_addr, r.group_id)
        await cut_off(r)
        await write(r, LATER)
        log, mark = await start_transfer(r)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        first = await table_sstables(r, r.receiver)
        assert first, "the receiver has no sstables after the first snapshot"
        assert not await sstables_to_delete(r, r.receiver), "the first transfer left sstables on the list"
        await read_barrier(manager.api, r.receiver.ip_addr, r.group_id)
        _, [host] = await manager.get_ready_cql([r.receiver])
        for pk, value in ALL.items():
            assert await read_own(r, host, pk) == value, f"wrong row for pk {pk} after the first snapshot"

        await cut_off(r)
        await manager.get_cql().run_async(f"TRUNCATE TABLE {r.fqtn}", host=leader_host(r))
        again, after = range(5), range(100, 110)
        await write(r, again, lambda pk: pk + 1000)
        await write(r, after)
        log, mark = await start_transfer(r)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        assert not first & await table_sstables(r, r.receiver), "sstables of the first snapshot are still in the tablet"
        await check_replica(r, r.receiver, {pk: None for pk in ALL} | {pk: pk + 1000 for pk in again} | {pk: pk for pk in after})
        assert not await sstables_to_delete(r, r.receiver), "the second transfer left sstables on the list"
        assert not first & await sstables_on_disk(r, r.receiver), "sstables of the first snapshot are still on disk"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_new_replica(manager: ScyllaClusterManager):
    """The tablet is migrated to a node which never had it, after the replicas dropped
    their logs. The migration only adds the node to the group and waits for it to catch
    up, so the data can reach it by nothing but raft's snapshot. The new replica serves
    all of it as the leader."""
    async with replica_group(manager) as r:
        await manager.disable_tablet_balancing()
        # In the receiver's rack, to take the replica over.
        spare = await manager.server_add(config=SC_FEATURE.get_cluster_cfg({"error_injections_at_startup": [AVOID_LEADERSHIP]}),
                                         cmdline=SC_CMDLINE, property_file={"dc": "my_dc", "rack": "rack3"})
        await write(r, ALL)
        for server in r.servers:
            await manager.api.client.post(f"/raft/trigger_snapshot/{r.group_id}", host=server.ip_addr)

        log = await manager.server_open_log(spare.server_id)
        mark = await log.mark()
        receiver_id = await manager.get_host_id(r.receiver.server_id)
        replicas = await get_tablet_replicas(manager, r.leader, r.ks, r.table, 0)
        shard = next(shard for host_id, shard in replicas if host_id == receiver_id)
        await asyncio.wait_for(manager.api.move_tablet(
            r.leader.ip_addr, r.ks, r.table, receiver_id, shard, await manager.get_host_id(spare.server_id), 0, 0), timeout=WAIT_S)
        assert await log.grep(REPLACED, from_mark=mark), "the new replica did not get its data by a snapshot"

        await check_replica(r, spare, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("leader_smp, receiver_smp, crash", [(1, 3, False), (3, 1, False), (1, 3, True)],
                         ids=["receiver_has_more_shards", "leader_has_more_shards", "receiver_crashes_after_fetch"])
async def test_sc_snapshot_transfer_different_shard_counts(manager: ScyllaClusterManager, leader_smp: int, receiver_smp: int, crash: bool):
    """The leader and the receiver have different numbers of shards, so a tablet sits on
    one shard of the sender and on another of the receiver. All the tablets catch up, and
    no shard keeps a stray sstable. In one variant the receiver crashes with the fetched
    sstables recorded and not used: the next start has to find and delete them whichever
    shard they are on."""
    tablets = 8
    async with replica_group(manager, tablets=tablets, cmdline=["--smp", str(leader_smp)], receiver_cmdline=["--smp", str(receiver_smp)]) as r:
        # A move of a tablet to another shard would wait for the transfer.
        await manager.disable_tablet_balancing()
        many_shards = await manager.get_host_id((r.receiver if receiver_smp > leader_smp else r.leader).server_id)
        shards = {shard for tablet in await get_all_tablet_replicas(manager, r.leader, r.ks, r.table)
                  for host_id, shard in tablet.replicas if host_id == many_shards}
        assert len(shards) > 1, f"all the tablets are on one shard of {many_shards}"

        rows = {pk: pk for pk in range(300)}
        await write(r, range(60))
        await manager.server_stop_gracefully(r.receiver.server_id)
        await write(r, range(60, 300))
        if crash:
            # Over the REST API it would come too late: the transfers start with the node.
            await manager.server_update_config(r.receiver.server_id, "error_injections_at_startup", [AFTER_FETCH])
        log, mark = await start_transfer(r)

        if crash:
            await manager.api.wait_for_injection_enter(r.receiver.ip_addr, AFTER_FETCH, threshold=tablets, deadline=time.time() + WAIT_S)
            assert await sstables_to_delete(r, r.receiver), "the received sstables are not recorded"
            await manager.server_stop(r.receiver.server_id, convict=False)
            await manager.server_remove_config_option(r.receiver.server_id, "error_injections_at_startup")
            mark = await log.mark()
            await manager.server_start(r.receiver.server_id)
            await log.wait_for(DELETING_LISTED, from_mark=mark, timeout=WAIT_S)
        await wait_for_replaced(log, mark, tablets)

        await check_replica(r, r.receiver, rows)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_empty_snapshot(manager: ScyllaClusterManager):
    """The leader has no sstables to send: the table was truncated while the receiver was
    cut off, and nothing was written since. A snapshot with no files is still a snapshot,
    and it replaces the receiver's data with nothing."""
    async with replica_group(manager) as r:
        await write(r, EARLIER)
        await read_barrier(manager.api, r.receiver.ip_addr, r.group_id)
        await manager.api.keyspace_flush(r.receiver.ip_addr, r.ks, r.table)
        assert await table_sstables(r, r.receiver), "the receiver has no sstables to lose"
        await cut_off(r)
        await write(r, LATER)
        await manager.get_cql().run_async(f"TRUNCATE TABLE {r.fqtn}", host=leader_host(r))

        log, mark = await start_transfer(r)
        await log.wait_for(rf"group {r.group_id}: received the snapshot at \S+ from \S+, 0 sstables", from_mark=mark, timeout=WAIT_S)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, {pk: None for pk in ALL})
        await wait_for_no_sstables(r, r.receiver)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_compacted_tombstones(manager: ScyllaClusterManager):
    """Rows which the receiver has in an sstable are deleted on the leader, and the leader
    flushes and compacts its tablet before the transfer. The rows don't come back on the
    receiver. The compaction can't purge the tombstones: a seal is promoted only when every
    replica has applied it, and the receiver applies none while it is behind. So this covers
    the transfer of a compacted tablet, not the loss of a tombstone."""
    async with replica_group(manager) as r:
        await write(r, EARLIER)
        await read_barrier(manager.api, r.receiver.ip_addr, r.group_id)
        for server in (r.receiver, r.leader):
            await manager.api.keyspace_flush(server.ip_addr, r.ks, r.table)
        old = await table_sstables(r, r.receiver)
        assert old, "the receiver has no sstable with the rows"
        await cut_off(r)
        for pk in EARLIER:
            await manager.get_cql().run_async(f"DELETE FROM {r.fqtn} WHERE pk = {pk}", host=leader_host(r))
        await write(r, LATER)
        await manager.api.keyspace_flush(r.leader.ip_addr, r.ks, r.table)
        await manager.api.keyspace_compaction(r.leader.ip_addr, r.ks, r.table)

        log, mark = await start_transfer(r)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        assert not old & await table_sstables(r, r.receiver), "the receiver's own sstables are still in the tablet"
        await check_replica(r, r.receiver, ALL | {pk: None for pk in EARLIER})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_compaction_during_swap(manager: ScyllaClusterManager):
    """A major compaction of the receiver's tablet has picked its sstables when the swap
    starts. The swap stops it rather than wait for it, and what it would have written must
    not end up in the tablet: the tablet has exactly the received sstables afterwards."""
    async with replica_group(manager) as r:
        for pks in (range(5), range(5, 10)):
            await write(r, pks)
            await read_barrier(manager.api, r.receiver.ip_addr, r.group_id)
            await manager.api.keyspace_flush(r.receiver.ip_addr, r.ks, r.table)
        await cut_off(r)
        await write(r, EARLIER, lambda pk: pk + 1000)
        await write(r, LATER)

        # Not one-shot: the tablet's views are compacted by separate tasks. Only a stop ends their wait.
        await manager.api.enable_injection(r.receiver.ip_addr, MAJOR_COMPACTION_WAIT, one_shot=False)
        compaction = asyncio.create_task(manager.api.keyspace_compaction(r.receiver.ip_addr, r.ks, r.table))
        await manager.api.wait_for_injection_enter(r.receiver.ip_addr, MAJOR_COMPACTION_WAIT)
        assert await table_sstables(r, r.receiver), "the compaction has nothing to rewrite"

        await manager.api.enable_injection(r.receiver.ip_addr, AFTER_FETCH, one_shot=True)
        log, mark = await start_transfer(r)
        await manager.api.wait_for_injection_enter(r.receiver.ip_addr, AFTER_FETCH)
        received = await sstables_to_delete(r, r.receiver)
        assert received, "the received sstables are not recorded"
        await manager.api.message_injection(r.receiver.ip_addr, AFTER_FETCH)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        # Whichever way a stopped compaction is reported.
        await asyncio.wait([compaction], timeout=WAIT_S)
        assert compaction.done(), "the compaction did not end with the swap"
        logger.info("The compaction ended with %s", compaction.exception() or "success")
        await manager.api.disable_injection(r.receiver.ip_addr, MAJOR_COMPACTION_WAIT)
        in_tablet = await table_sstables(r, r.receiver)
        assert in_tablet == received, f"the tablet has {in_tablet}, the snapshot had {received}"

        await check_replica(r, r.receiver, {pk: pk + 1000 for pk in EARLIER} | {pk: pk for pk in LATER})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_snapshot_transfer_crash_while_waiting_for_a_slot(manager: ScyllaClusterManager):
    """The receiver crashes while two of its tablets have received the files of a snapshot
    and the others wait for their turn. Nothing of that survives the crash: after the restart every tablet
    gets its snapshot, and no sstable and no entry of a list is left over."""
    tablets = 8
    async with replica_group(manager, tablets=tablets, cmdline=["--smp", "1"]) as r:
        rows = {pk: pk for pk in range(300)}
        await write(r, range(60))
        await manager.server_stop_gracefully(r.receiver.server_id)
        await write(r, range(60, 300))

        await manager.api.enable_injection(r.leader.ip_addr, SENDER_AFTER_FILES, one_shot=False)
        log, mark = await start_transfer(r)
        await wait_for_snapshots_sent(r, tablets)
        await manager.api.wait_for_injection_enter(r.leader.ip_addr, SENDER_AFTER_FILES, threshold=MAX_CONCURRENT_FETCHES)
        fetching = len(await log.grep("receiving the snapshot at", from_mark=mark))
        assert fetching == MAX_CONCURRENT_FETCHES, f"{fetching} tablets fetch a snapshot at once"
        assert await sstables_on_disk(r, r.receiver) - await table_sstables(r, r.receiver), "the fetches left nothing on disk"

        await manager.server_stop(r.receiver.server_id, convict=False)
        await manager.api.disable_injection(r.leader.ip_addr, SENDER_AFTER_FILES)
        await manager.server_start(r.receiver.server_id)
        await wait_for_replaced(log, mark, tablets)

        await check_replica(r, r.receiver, rows)
        assert not await sstables_to_delete(r, r.receiver), "sstables are left on the lists"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_optimized_snapshot_transfer(manager: ScyllaClusterManager):
    """A replica which fell behind above the promoted seal gets only the leader's sstables
    above the seal and keeps its own. It then serves all the data as the leader, and its
    seals, which are the old leader's, go on being promoted."""
    async with replica_group(manager, config=SEALS) as r:
        # The test compares sets of sstables.
        for server in (r.leader, r.receiver):
            await manager.api.disable_autocompaction(server.ip_addr, r.ks, r.table)
        await fall_behind(r)
        await manager.api.keyspace_flush(r.receiver.ip_addr, r.ks, r.table)
        own = await table_sstables(r, r.receiver)
        assert own, "the receiver has no data below the seal"

        leader_log = await manager.server_open_log(r.leader.server_id)
        leader_mark = await leader_log.mark()
        log, mark = await start_transfer(r)
        await log.wait_for(EXTENDED, from_mark=mark, timeout=WAIT_S)

        served = await leader_log.grep(SERVED_ABOVE_SEAL, from_mark=leader_mark)
        assert served, "the leader served all its data"
        sent = int(served[-1][1].group(1))
        assert 0 < sent < len(await table_sstables(r, r.leader)), "the leader sent the sstables below the seal too"
        assert own <= await table_sstables(r, r.receiver), "the receiver lost sstables of its own"

        await check_replica(r, r.receiver, ALL)

        led = dataclasses.replace(r, leader=r.receiver, receiver=r.leader)
        await write(led, range(100, 110))
        await seal_and_promote(led)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_optimized_snapshot_transfer_own_data_above_the_seal(manager: ScyllaClusterManager):
    """The receiver already has some of the rows above the promoted seal, and it misses
    a newer seal. After the transfer it serves the newest value of every row, and the seal
    it missed gets promoted."""
    async with replica_group(manager, config=SEALS) as r:
        cql = manager.get_cql()
        await write(r, EARLIER)
        await seal_and_promote(r)
        own = range(10, 20)
        await write(r, own)
        await read_barrier(manager.api, r.receiver.ip_addr, r.group_id)
        await cut_off(r)

        overwritten = {pk: pk + 100 for pk in range(10, 15)}
        await write(r, overwritten, lambda pk: overwritten[pk])
        await write(r, range(20, 25))
        # Not promoted: the receiver doesn't apply it.
        missed_seal = await seal(manager, cql, r.servers, leader_host(r), r.group_id)
        await write(r, range(25, 30))

        log, mark = await start_transfer(r)
        await log.wait_for(EXTENDED, from_mark=mark, timeout=WAIT_S)

        cql, host = await check_replica(r, r.receiver, ALL | overwritten)
        await wait_promoted(cql, host, r.group_id, missed_seal)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_optimized_snapshot_transfer_new_replica(manager: ScyllaClusterManager):
    """A node which never had the tablet has applied nothing, so it gets all the data
    although the leader has a promoted seal."""
    async with replica_group(manager, config=SEALS) as r:
        await manager.disable_tablet_balancing()
        # In the receiver's rack, to take the replica over.
        spare = await manager.server_add(config=SC_FEATURE.get_cluster_cfg({"error_injections_at_startup": [AVOID_LEADERSHIP] + SEAL_INJECTIONS}),
                                         cmdline=SC_CMDLINE, property_file={"dc": "my_dc", "rack": "rack3"})
        await write(r, EARLIER)
        await seal_and_promote(r)
        await write(r, LATER)
        for server in r.servers:
            await manager.api.client.post(f"/raft/trigger_snapshot/{r.group_id}", host=server.ip_addr)

        log = await manager.server_open_log(spare.server_id)
        mark = await log.mark()
        receiver_id = await manager.get_host_id(r.receiver.server_id)
        replicas = await get_tablet_replicas(manager, r.leader, r.ks, r.table, 0)
        shard = next(shard for host_id, shard in replicas if host_id == receiver_id)
        await asyncio.wait_for(manager.api.move_tablet(
            r.leader.ip_addr, r.ks, r.table, receiver_id, shard, await manager.get_host_id(spare.server_id), 0, 0), timeout=WAIT_S)
        assert await log.grep(REPLACED, from_mark=mark), "the new replica did not get all the data"

        await check_replica(r, spare, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_optimized_snapshot_transfer_missed_truncate(manager: ScyllaClusterManager):
    """The table is truncated while the replica is behind. Its data from before the truncate
    has to go, so it gets all the leader's data in place of its own."""
    async with replica_group(manager, config=SEALS) as r:
        await fall_behind(r)
        await manager.get_cql().run_async(f"TRUNCATE TABLE {r.fqtn}", host=leader_host(r))
        after = range(100, 110)
        await write(r, after)

        log, mark = await start_transfer(r)
        await log.wait_for(REPLACED, from_mark=mark, timeout=WAIT_S)

        await check_replica(r, r.receiver, {pk: None for pk in ALL} | {pk: pk for pk in after})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_optimized_snapshot_transfer_receiver_crashes_after_row_write(manager: ScyllaClusterManager):
    """The receiver crashes after the row of the group made an optimized snapshot its own
    and before the received sstables joined the tablet's. The next start has to load both
    its own sstables, which no list names, and the received ones."""
    async with replica_group(manager, config=SEALS) as r:
        await fall_behind(r)
        await manager.api.enable_injection(r.receiver.ip_addr, AFTER_ROW_WRITE, one_shot=False)
        log, mark = await start_transfer(r)
        await log.wait_for(OPTIMIZED, from_mark=mark, timeout=WAIT_S)
        await manager.api.wait_for_injection_enter(r.receiver.ip_addr, AFTER_ROW_WRITE)

        await restart(r, r.receiver, kill=True)

        await check_replica(r, r.receiver, ALL)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_optimized_snapshot_transfer_tombstone_at_the_seal(manager: ScyllaClusterManager):
    """Clearing a collection writes a tombstone one tick below the write's timestamp. As the
    first write after a seal it is stamped exactly the seal's timestamp, although it is above
    the seal in the log, and a replica which stopped at the seal doesn't have it. Its sstable
    is one of those above the seal and has to be sent.

    The write gets that timestamp from a new leader, which starts right above the newest
    seal when the old leader's clock was ahead."""
    async with replica_group(manager, schema="pk int PRIMARY KEY, v int, s set<int>", config=SEALS) as r:
        cql = manager.get_cql()
        await manager.api.enable_injection(r.leader.ip_addr, CLOCK_OFFSET, one_shot=False,
                                           parameters={"value": str(HOUR_MS * 1000)})
        await cql.run_async(f"INSERT INTO {r.fqtn} (pk, v, s) VALUES (0, 0, {{1}})", host=leader_host(r))
        await seal_and_promote(r)
        await read_barrier(manager.api, r.receiver.ip_addr, r.group_id)
        await cut_off(r)

        led = dataclasses.replace(r, leader=r.follower, follower=r.leader)
        await lead_on(led, led.leader)
        await cql.run_async(f"UPDATE {r.fqtn} SET s = {{}} WHERE pk = 0", host=leader_host(led))
        await wait_applied(cql, leader_host(led), r.fqtn)
        await manager.api.keyspace_flush(led.leader.ip_addr, r.ks, r.table)
        await manager.api.keyspace_compaction(led.leader.ip_addr, r.ks, r.table)

        log, mark = await start_transfer(led)
        await log.wait_for(EXTENDED, from_mark=mark, timeout=WAIT_S)

        await lead_on(r, r.receiver)
        cql, [host] = await manager.get_ready_cql([r.receiver])
        rows = await select_rows(cql, f"SELECT s FROM {r.fqtn} WHERE pk = 0", host=host)
        assert len(rows) == 1 and not rows[0].s, f"{r.receiver.ip_addr} serves the cleared collection: {rows}"
        await check_no_stray_sstables(r, r.receiver)
