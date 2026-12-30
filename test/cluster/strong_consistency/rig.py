#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""A three-node strongly consistent cluster under the register workload, and the actions
that break it, shared by the tests of this directory.

The errors of a lost node are accepted only in an operation that overlaps a REBOOT window
(``Rig.disruption``); anything failing outside one fails the test.  The checker says nothing
about availability: a test reads that from the history with
``RegisterWorkload.stats(within_ns=...)``, over a window of its own name, which excuses
nothing.
"""

from __future__ import annotations

import asyncio
import collections
import dataclasses
import logging
import os
import struct
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, AsyncIterator, Awaitable, Callable, Mapping, Optional, Sequence

from cassandra import ConsistencyLevel, OperationTimedOut, Unavailable
from cassandra.murmur3 import murmur3
from cassandra.pool import Host

from test.cluster.strong_consistency.config import boot_sc_cluster, sc_keyspace_opts
from test.cluster.strong_consistency.outcomes import FailureContext, Outcome, only_during, tolerate_reboot
from test.cluster.strong_consistency.register_workload import (
    DisruptionWindow, RegisterWorkload, check_linearizable, run_workload)
from test.cluster.test_strong_consistency import wait_for_leader
from test.cluster.util import commitlog_segment_payload, commitlog_segments, new_test_keyspace
from test.pylib.internal_types import ServerInfo
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts

logger = logging.getLogger(__name__)

NUM_NODES = 3

# Pause between two operations of one client.  Slower than the harness default on purpose:
# while a tablet has no leader every write fails at once, and each of those is an operation
# the checker keeps open against its per-key budget (see RegisterWorkload.record_failure).
DML_PAUSE_S = (0.05, 0.1)

# Every duration below is multiplied by the `slow` fixture.
WARMUP_S = 5  # the whole cluster, before the disruption
GAP_S = 5  # after a kill before the restart, and between two actions
HEALED_S = 5  # at least this long on the whole cluster again, after the disruption
# Allowed for starting nodes and catching up.  Only an upper bound: the run stops HEALED_S
# after the disruption.
RESTART_S = 15
# When every node restarts at once, each waits out the 30s timeout of
# wait_for_groups_to_start() (main.cc), and its raft groups start right after it.
GROUPS_START_TIMEOUT_S = 30
MIN_FLUSHES = 3
# Allowed for the flusher to pick a given node and for a group there to release a segment;
# a few seconds as a rule.  Only an allowance, like RESTART_S.
RELEASE_S = 60
# A release: `idx` is the index the group's descriptor moved to.
RELEASED_RECORD = r"released record for group_id={}: segment=\d+, snapshot=\((?P<idx>\d+), \d+\)"

# The window in which the clients may see the errors of a lost node: from before the first
# node is stopped until every node is back and caught up.
REBOOT = "reboot"


def tolerate_reboot_here(exc: BaseException, ctx: FailureContext) -> Optional[Outcome]:
    """tolerate_reboot without the two errors that can only be bugs in these tests.

    Unavailable: every node is a replica, so no coordinator can lack one.
    OperationTimedOut: the driver gave up before the server answered, although the
    server's own request timeouts are shorter than the driver's.
    """
    if isinstance(exc, (Unavailable, OperationTimedOut)):
        return None
    return tolerate_reboot(exc, ctx)


@dataclass(frozen=True)
class CommitlogSetup:
    """How the commitlog that holds the raft log is set up, for the tests whose crashes replay it."""

    config: Mapping[str, Any] = dataclasses.field(default_factory=dict)
    cmdline: tuple[str, ...] = ()
    # Flush a random live node this often, (min, max) seconds; None: never.
    flush_every_s: Optional[tuple[float, float]] = None


SMALL_SEGMENTS = {
    'commitlog_segment_size_in_mb': 1,
    # 32 MB per shard.  On less than about 25 MB a node with strongly consistent tables
    # refuses to start (groups_manager::start()).  A run writes far less, so the commitlog
    # never flushes a memtable on its own.
    'commitlog_total_space_in_mb': 64,
}

COMMITLOG_SETUPS = {
    # 32 MB segments: in a run of these tests only a restart closes a segment, and no group
    # releases one, so a replay reads every raft batch the node wrote since its last start.
    "default": CommitlogSetup(),
    # 1 MB segments, and a node flushed every 1-2s.  A flush closes the active segment and
    # flushes every memtable.  A group releases its record of a closed segment, which moves
    # its descriptor, at its next store or apply, and the commitlog deletes the segment, all
    # while the nodes crash.
    "small-segments": CommitlogSetup(config=SMALL_SEGMENTS, flush_every_s=(1, 2)),
    # The same with O_DSYNC, the production default that every test tier turns off.
    "o-dsync": CommitlogSetup(config=SMALL_SEGMENTS, cmdline=('--commitlog-use-o-dsync', '1'),
                              flush_every_s=(1, 2)),
}

# --- a leader cut off with an uncommitted tail ------------------------------------------

# Allowed for raft to notice a dead leader, elect a successor and commit on it; about 4s
# on an idle machine.  Only an allowance, like RESTART_S.
ELECT_S = 10
# Writes the successor must commit over the tail before the old leader comes back.
MIN_WRITES_ON_NEW_LEADER = 20
# Sent straight to the cut-off leader, at keys outside the workload's.  No replica may ever
# return them, at any consistency.
DOOMED_WRITES = 3
DOOMED_PK_BASE = 1_000_000
DROP_APPENDS = "raft_drop_incoming_append_entries_for_specified_group"
# Attempts at cutting a group's leader off while its leadership keeps moving.
CUT_ATTEMPTS = 5
# The summary line raft_replay_consumer::finalize() logs per group.
REPLAY_SUMMARY = (r"group {}: floor=(?P<floor>\d+), row=(?P<row>\d+), applied=\d+, "
                  r"replaced=(?P<replaced>\d+), in_log=(?P<in_log>\d+)")

# --- a group's stores held before a crash --------------------------------------------

PAUSE_AFTER_STORE = "raft_commitlog_pause_after_store"
HELD_S = 3  # a victim's stores held before the kill


@dataclass
class Rig:
    """A three-node SC cluster with a register table on it, and the workload over the table."""

    manager: ScyllaClusterManager
    cql: Any
    servers: list[ServerInfo]
    workload: RegisterWorkload
    group_ids: list[str]
    by_host_id: dict[str, ServerInfo]
    slow: int
    # SELECT of one key at CL=ONE: what a node holds locally.
    local_read: Any
    # The node logs, by server id.
    logs: dict[int, Any]
    # (last token, raft group id) of every tablet, by token: which group a key belongs to.
    tablets: list[tuple[int, str]]
    flush_every_s: Optional[tuple[float, float]] = None
    # The server ids of the nodes killed and not yet caught up again; the flusher leaves them alone.
    down: set[int] = dataclasses.field(default_factory=set)
    # The server ids a test keeps the flusher away from for a while.
    no_flush: set[int] = dataclasses.field(default_factory=set)
    # Every key a doomed write was sent to (truncate_uncommitted_tail).
    doomed_pks: list[int] = dataclasses.field(default_factory=list)
    # How many times each server was killed, by server id.
    kills: collections.Counter[int] = dataclasses.field(default_factory=collections.Counter)
    # Where the last start of each restarted server begins in its log, by server id.
    started_at: dict[int, int] = dataclasses.field(default_factory=dict)
    flushes: int = 0

    def disruption(self):
        """A REBOOT window: open it before breaking anything, leave it once the cluster is whole again."""
        return self.workload.disruption_window(REBOOT)

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds * self.slow)

    async def leader(self, group_id: Optional[str] = None) -> ServerInfo:
        """The leader of `group_id`, or of the first tablet.  Every node must be up."""
        return self.by_host_id[await wait_for_leader(self.manager, self.servers[0], group_id or self.group_ids[0])]

    async def kill(self, *servers: ServerInfo) -> None:
        self.down.update(s.server_id for s in servers)
        self.kills.update(s.server_id for s in servers)
        await asyncio.gather(*(self.manager.server_stop(s.server_id, convict=False) for s in servers))

    async def restart(self, *servers: ServerInfo) -> list[Host]:
        """Start `servers` again and wait until the cluster is whole; returns the Host of every server."""
        for s in servers:
            self.started_at[s.server_id] = await self.logs[s.server_id].mark()
        await asyncio.gather(*(self.manager.server_start(s.server_id) for s in servers))
        hosts = await self.wait_caught_up()
        self.down.difference_update(s.server_id for s in servers)
        return hosts

    async def crash(self, *servers: ServerInfo, down_s: float = 0) -> DisruptionWindow:
        """Kill `servers` at once, keep them down for `down_s`, restart them and wait until
        the cluster is whole; returns the REBOOT window of all that."""
        async with self.disruption() as window:
            await self.kill(*servers)
            await self.sleep(down_s)
            await self.restart(*servers)
        return window

    async def wait_for_release(self, *servers: ServerInfo) -> None:
        """Wait until a group on each of `servers` released a segment since the node last
        started, so that a crash now comes after a descriptor moved.  The flusher brings the
        releases about."""
        await asyncio.gather(*(
            self.logs[s.server_id].wait_for(RELEASED_RECORD.format(r"\S+"), from_mark=self.started_at.get(s.server_id),
                                            timeout=RELEASE_S * self.slow)
            for s in servers))

    async def flusher(self) -> None:
        """Flush a random live node every `flush_every_s` until the run ends.  Only a kill of
        the node may cut a flush short, and no request may fail because of one."""
        rng = self.workload.rng_for("flusher")
        while not self.workload.stop_event.is_set():
            await self.sleep(rng.uniform(*self.flush_every_s))
            live = [s for s in self.servers if s.server_id not in self.down | self.no_flush]
            if not live:
                continue
            server = rng.choice(live)
            kills = self.kills[server.server_id]
            try:
                await self.manager.api.flush_all_keyspaces(server.ip_addr)
            except Exception as exc:
                if self.kills[server.server_id] == kills:
                    raise
                logger.info("Flush of %s cut short by a kill: %s", server.ip_addr, exc)
                continue
            self.flushes += 1

    async def wait_caught_up(self) -> list[Host]:
        """Wait until every node is fully back.  Returns the driver Host of each server.

        Three steps, in this order: the nodes see each other through gossip, they answer
        CQL, and each passes a read barrier of every group (its raft server is registered,
        the group has a leader, and it has applied everything committed so far).

        The gossip step is a workaround for SCYLLADB-4722: when a node learns through
        gossip that a peer restarted, it drops its connections to that peer, and a request
        in flight on them fails -- a forwarded write fails with WriteFailure.  A read
        barrier can pass before that, since raft already talks to the peer.
        """
        await self.manager.servers_see_each_other(self.servers)
        hosts = await wait_for_cql_and_get_hosts(self.cql, self.servers, time.time() + 60)
        for server in self.servers:
            for group_id in self.group_ids:
                async def barrier() -> bool:  # raises until the group's raft server is registered
                    await read_barrier(self.manager.api, server.ip_addr, group_id, timeout=60)
                    return True
                await wait_for(barrier, time.time() + 120, label=f"{server.ip_addr} to pass a read barrier of group {group_id}")
        return hosts

    async def run(self, disruption_s: float, disrupt: Callable[[], Awaitable[None]]) -> None:
        """Run the workload with `disrupt` started after WARMUP_S, and stop it HEALED_S after `disrupt` returns.

        `disrupt` must return with the cluster whole again, wrap every moment it is not in a
        disruption, and check the workload's stop event only between its steps.
        `disruption_s` is its allowance: past it the clients stop, the healed part comes up
        short, and the test fails.
        """
        healed_since = healed_until = 0

        async def scenario() -> None:
            nonlocal healed_since, healed_until
            await self.sleep(WARMUP_S)
            await disrupt()
            healed_since = time.monotonic_ns()
            # Until the run's timer stops the clients, if it does so first.
            try:
                await asyncio.wait_for(self.workload.stop_event.wait(), HEALED_S * self.slow)
            except asyncio.TimeoutError:
                self.workload.stop_event.set()
            healed_until = time.monotonic_ns()

        duration_s = (WARMUP_S + disruption_s + HEALED_S) * self.slow
        disruptors = [("disruptor", scenario)]
        if self.flush_every_s:
            disruptors.append(("flusher", self.flusher))
        errors = await run_workload(self.workload, self.cql, duration_s, disruptors)
        logger.info("Run done: %s | flushes=%d", self.workload.stats_line(), self.flushes)
        assert not errors, f"Task(s) failed with unexpected exceptions (seed={self.workload.seed}): {errors}"
        healed_s = (healed_until - healed_since) / 1e9
        assert healed_s >= HEALED_S * self.slow, (
            f"the cluster was whole for only {healed_s:.1f}s at the end of the {duration_s}s run, "
            f"expected >= {HEALED_S * self.slow}s: the disruption took longer than the {disruption_s * self.slow}s allowed")
        if self.flush_every_s:
            assert self.flushes >= MIN_FLUSHES, f"only {self.flushes} flushes in the {duration_s}s run"

    async def read_every_key(self) -> None:
        """Read every key once into the history, so that the checker sees the final value
        of every register and a lost last write cannot go unnoticed.  Outside every
        disruption: a failure here fails the test.
        """
        client_id = self.workload.reset_client_id + 1
        for pk in range(self.workload.num_keys):
            op_id, t_call_ns = self.workload.history.record_call(client_id, "read", pk)
            try:
                rows = await self.cql.run_async(self.workload.read_stmt.bind([pk]))
            except Exception as exc:
                self.workload.record_failure(exc, op_id=op_id, client_id=client_id, op="read", key=pk, value=0,
                                             t_call_ns=t_call_ns)
                continue
            value = 0 if not rows or rows[0].c is None else rows[0].c
            self.workload.history.record_return(op_id, client_id, "read", pk, value, Outcome.OK)

    async def check(self, tmp_path) -> None:
        """Read every key once more and run the checker over the whole history."""
        await self.read_every_key()
        await check_linearizable(self.workload, output_dir=tmp_path / "porcupine-checker-output")

    # --- a leader cut off with an uncommitted tail --------------------------------------

    def group_of(self, pk: int) -> str:
        """The raft group of the tablet that holds key `pk`."""
        token = murmur3(struct.pack('>i', pk))
        return next(group_id for last_token, group_id in self.tablets if token <= last_token)

    def doomed_keys(self, group_id: str) -> list[int]:
        """DOOMED_WRITES keys of `group_id`'s tablet that no doomed write took yet."""
        pks: list[int] = []
        pk = DOOMED_PK_BASE + len(self.doomed_pks) * 1000  # past every key an earlier round could take
        while len(pks) < DOOMED_WRITES:
            if self.group_of(pk) == group_id:
                pks.append(pk)
            pk += 1
        return pks

    async def cut_off(self, group_id: str) -> tuple[str, ServerInfo, list[ServerInfo]]:
        """Make the followers of `group_id`'s leader drop its appends of the group.

        Returns the leader's host id, the leader and its followers.  Leadership can move
        between reading it and the cut, more likely right after a restart, and the doomed
        writes would then commit through the new leader: such a cut is undone and made again.
        """
        for _ in range(CUT_ATTEMPTS):
            leader_id = await wait_for_leader(self.manager, self.servers[0], group_id)
            leader = self.by_host_id[leader_id]
            followers = [s for s in self.servers if s != leader]
            for f in followers:
                await self.manager.api.enable_injection(f.ip_addr, DROP_APPENDS, one_shot=False,
                                                        parameters={"value": group_id})
            seen = {str(await self.manager.api.get_raft_leader(f.ip_addr, group_id)) for f in followers}
            if seen == {leader_id}:
                return leader_id, leader, followers
            logger.info("The leader of group %s moved from %s to %s before the cut; cutting again", group_id,
                        leader_id, seen)
            await self.uncut(followers)
        raise AssertionError(f"the leader of group {group_id} moved before each of {CUT_ATTEMPTS} cuts "
                             f"(seed={self.workload.seed})")

    async def replay_summary(self, server: ServerInfo, group_id: str, from_mark: int) -> dict[str, int]:
        """What the one replay that `server` ran since `from_mark` logged for `group_id` (REPLAY_SUMMARY)."""
        [(_, match)] = await self.logs[server.server_id].grep(REPLAY_SUMMARY.format(group_id), from_mark=from_mark)
        return {name: int(value) for name, value in match.groupdict().items()}

    async def uncut(self, followers: list[ServerInfo]) -> None:
        for f in followers:
            await self.manager.api.disable_injection(f.ip_addr, DROP_APPENDS)

    async def truncate_uncommitted_tail(self, group_id: str, move_descriptor: bool) -> None:
        """Kill the leader of `group_id` holding entries nobody else has, let the next leader
        overwrite them, and crash the old leader again, so that a replay meets both copies.

        Both followers drop the leader's appends, so what it appends from then on never
        commits: the workload's writes, and DOOMED_WRITES writes sent straight to it.  It is
        killed only once every doomed key is in its commitlog's files: a doomed write can wait
        for log memory while nothing commits, and never reach the log.  Nobody is elected
        before the kill: a follower does not campaign while the failure detector sees its
        leader alive.  The successor then commits over the tail, the old leader comes back and
        truncates it, and is crashed again.

        With `move_descriptor` the old leader's descriptor is moved past the tail and flushed
        before that crash: a truncated entry at or below it must not count as committed.
        """
        pks = self.doomed_keys(group_id)
        value = -1 - len(self.doomed_pks) // DOOMED_WRITES  # negative: no workload write uses it
        self.doomed_pks.extend(pks)
        hosts = await wait_for_cql_and_get_hosts(self.cql, self.servers, time.time() + 60)
        async with self.disruption():
            leader_id, leader, followers = await self.cut_off(group_id)
            # A flush of the whole node would clean the segment that holds the tail.
            self.no_flush.add(leader.server_id)
            leader_log = self.logs[leader.server_id]
            logger.info("Cut off the leader %s of group %s", leader.ip_addr, group_id)
            sent_at = time.time()
            doomed = [self.cql.run_async(self.workload.write_stmt.bind([value, pk]),
                                         host=hosts[self.servers.index(leader)]) for pk in pks]
            await wait_for_keys_in_commitlog(self.manager, leader, pks, since=sent_at - 1, timeout=60 * self.slow)
            await self.kill(leader)
            await self.uncut(followers)
            killed_ns = time.monotonic_ns()

            successor = await wait_for_new_leader(self.manager, followers, group_id, leader_id)
            group_keys = {pk for pk in range(self.workload.num_keys) if self.group_of(pk) == group_id}

            async def committed_on_successor() -> Optional[int]:
                ok = self.workload.stats(within_ns=(killed_ns, time.monotonic_ns()), keys=group_keys).write_ok
                return ok if ok >= MIN_WRITES_ON_NEW_LEADER else None
            await wait_for(committed_on_successor, time.time() + 60 * self.slow,
                           label=f"{MIN_WRITES_ON_NEW_LEADER} writes committed by the successor {successor}")

            restart_mark = await leader_log.mark()
            # Returns once the old leader applied everything the successor committed, so
            # its log no longer holds the tail.
            await self.restart(leader)
            recovered = await self.replay_summary(leader, group_id, restart_mark)
            # Nothing past the floor was known to be committed: the tail, up to its last index.
            tail_end = recovered['floor'] + recovered['in_log']
            assert recovered['in_log'] >= DOOMED_WRITES, (
                f"group {group_id}: {leader.ip_addr} was killed with a tail and its replay recovered {recovered} "
                f"(seed={self.workload.seed})")
            results = await asyncio.gather(*doomed, return_exceptions=True)
            logger.info("The doomed writes ended with %s",
                        [type(r).__name__ if isinstance(r, BaseException) else "success" for r in results])

            if move_descriptor:
                # A flush of one table closes the active segment on every shard, and the
                # group releases its record of the segment once everything in it is
                # applied, which writes the descriptor.  The descriptor goes to the
                # system.raft_groups memtable only, and a crash before that memtable is
                # flushed loses it, so system.raft_groups is flushed once more.  The
                # register table is not flushed, so its memtable keeps the segment, and
                # the truncated entries in it, on disk until the crash.
                await self.manager.api.keyspace_flush(leader.ip_addr, "system", "raft_groups")

                async def descriptor_past_tail() -> Optional[bool]:
                    released = await leader_log.grep(RELEASED_RECORD.format(group_id), from_mark=restart_mark)
                    return True if any(int(match['idx']) >= tail_end for _, match in released) else None
                await wait_for(descriptor_past_tail, time.time() + 60 * self.slow,
                               label=f"group {group_id} on {leader.ip_addr} to release a record past index {tail_end}")
                await self.manager.api.keyspace_flush(leader.ip_addr, "system", "raft_groups")

            replay_mark = await leader_log.mark()
            await self.kill(leader)
            await self.restart(leader)
            self.no_flush.discard(leader.server_id)

        replay = await self.replay_summary(leader, group_id, replay_mark)
        assert replay['replaced'] > 0, (
            f"group {group_id}: the replay after the truncation on {leader.ip_addr} met no truncated entry: {replay} "
            f"(seed={self.workload.seed})")
        assert not move_descriptor or replay['row'] >= tail_end, (
            f"group {group_id}: the replay on {leader.ip_addr} read a descriptor below the tail's end {tail_end}: "
            f"{replay} (seed={self.workload.seed})")
        logger.info("%s truncated the tail of group %s, which ended at %d, and replayed it: %s; the successor was %s",
                    leader.ip_addr, group_id, tail_end, replay, successor)

    # --- a group's stores held before a crash -----------------------------------------

    async def hold_stores_then_kill(self, group_id: str, victim: ServerInfo, held_s: float,
                                    down_s: float) -> DisruptionWindow:
        """Kill `victim` while its stores of `group_id` are on disk but not acknowledged.

        raft_commitlog_pause_after_store holds each store after the commitlog write, so a
        follower does not answer the append and a leader sends its followers nothing.  The
        victim is killed after `held_s` of that and restarted after `down_s`: replay brings
        the unacknowledged entries back as the tail of its log.  Returns the window the
        stores were held in.
        """
        log = self.logs[victim.server_id]
        async with self.disruption():
            mark = await log.mark()
            await self.manager.api.enable_injection(victim.ip_addr, PAUSE_AFTER_STORE, one_shot=False,
                                                    parameters={"group_id": group_id})
            await log.wait_for(f"{PAUSE_AFTER_STORE}: group_id={group_id} waits", from_mark=mark, timeout=60 * self.slow)
            async with self.workload.disruption_window("held") as held:
                await self.sleep(held_s)
            await self.kill(victim)
            await self.sleep(down_s)
            await self.restart(victim)
        return held


@asynccontextmanager
async def sc_rig(manager: ScyllaClusterManager, slow: int, *, initial_tablets: int = 1,
                 commitlog: CommitlogSetup = COMMITLOG_SETUPS["default"]) -> AsyncIterator[Rig]:
    """Boot the cluster and create the register table; every tablet has a leader when the block starts."""
    servers, cql = await boot_sc_cluster(manager, NUM_NODES, config=commitlog.config, cmdline=commitlog.cmdline)
    async with new_test_keyspace(manager, sc_keyspace_opts(replication_factor=NUM_NODES, initial_tablets=initial_tablets)) as ks:
        # prepare() turns the driver's retries off: one attempt per recorded operation, or
        # tolerate_reboot is wrong about what became of it.
        workload = RegisterWorkload(ks=ks, dml_pause_s=DML_PAUSE_S,
                                    exception_policy=only_during(REBOOT, tolerate_reboot_here))
        await workload.create_table(cql)
        local_read = cql.prepare(f"SELECT c FROM {workload.fqtn} WHERE pk = ?")
        local_read.consistency_level = ConsistencyLevel.ONE

        table_id = await manager.get_table_id(ks, workload.table_name)
        rows = await cql.run_async(f"SELECT last_token, raft_group_id FROM system.tablets WHERE table_id = {table_id}")
        tablets = sorted((r.last_token, str(r.raft_group_id)) for r in rows)
        group_ids = [group_id for _, group_id in tablets]
        for group_id in group_ids:
            await wait_for_leader(manager, servers[0], group_id)
        by_host_id = {str(await manager.get_host_id(s.server_id)): s for s in servers}
        logs = {s.server_id: await manager.server_open_log(s.server_id) for s in servers}

        yield Rig(manager=manager, cql=cql, servers=servers, workload=workload, group_ids=group_ids,
                  by_host_id=by_host_id, slow=slow, local_read=local_read, logs=logs, tablets=tablets,
                  flush_every_s=commitlog.flush_every_s)


async def assert_local_reads_match(rig: Rig, server: ServerInfo, hosts: Optional[list[Host]] = None) -> None:
    """A CL=ONE (local) read on `server` answers what a linearizable read does, for every key.

    `hosts`: what rig.wait_caught_up() returned, if the caller waited already with
    nothing written since; its barrier makes `server` apply everything committed.
    """
    if hosts is None:
        hosts = await rig.wait_caught_up()
    host = hosts[rig.servers.index(server)]
    for pk in range(rig.workload.num_keys):
        linearizable = [r.c for r in await rig.cql.run_async(rig.workload.read_stmt.bind([pk]), host=host)]
        local = [r.c for r in await rig.cql.run_async(rig.local_read.bind([pk]), host=host)]
        assert local == linearizable, f"pk={pk}: {server.ip_addr} holds {local} locally, the group says {linearizable}"


async def assert_doomed_writes_absent(rig: Rig, hosts: list[Host]) -> None:
    """No replica holds a write sent into a truncated tail, locally or by a linearizable read.

    `hosts`: what rig.wait_caught_up() returned.
    """
    for server, host in zip(rig.servers, hosts):
        for pk in rig.doomed_pks:
            local = [r.c for r in await rig.cql.run_async(rig.local_read.bind([pk]), host=host)]
            assert not local, f"{server.ip_addr} holds the truncated write of pk={pk} locally: {local}"
            linearizable = [r.c for r in await rig.cql.run_async(rig.workload.read_stmt.bind([pk]), host=host)]
            assert not linearizable, f"a linearizable read on {server.ip_addr} returns the truncated write of pk={pk}: {linearizable}"


def register_key_bytes(pk: int) -> bytes:
    """The bytes by which key `pk` is found in the commitlog segments (the count and
    length of the key's components little-endian, the int itself big-endian)."""
    return struct.pack("<II", 1, 4) + struct.pack(">i", pk)


async def wait_for_keys_in_commitlog(manager: ScyllaClusterManager, server: ServerInfo, pks: Sequence[int],
                                     since: float, timeout: float) -> None:
    """Wait until a write of every key in `pks` is in `server`'s commitlog.

    Read from the segment files, so a kill cannot lose the entries.  Only segments
    modified since `since` (a time.time()) are read.
    """
    workdir = await manager.server_get_workdir(server.server_id)
    patterns = {pk: register_key_bytes(pk) for pk in pks}

    def missing() -> set[int]:
        left = set(pks)
        for path in commitlog_segments(workdir):
            try:
                if os.path.getmtime(path) < since:
                    continue
            except FileNotFoundError:
                continue
            payload = commitlog_segment_payload(path)
            left = {pk for pk in left if patterns[pk] not in payload}
            if not left:
                break
        return left

    async def all_written() -> Optional[bool]:
        return True if not await asyncio.to_thread(missing) else None
    await wait_for(all_written, time.time() + timeout, period=0.2,
                   label=f"the writes of keys {list(pks)} in the commitlog of {server.ip_addr}")


async def wait_for_new_leader(manager: ScyllaClusterManager, servers: list[ServerInfo], group_id: str, old_leader: str) -> str:
    """Wait until every one of `servers` names the same leader of `group_id`, and it is not `old_leader`."""
    async def agreed() -> str | None:
        seen = {await manager.api.get_raft_leader(s.ip_addr, group_id) for s in servers}
        leader = seen.pop() if len(seen) == 1 else None  # None: no leader known
        return str(leader) if leader and str(leader) != old_leader else None
    return await wait_for(agreed, time.time() + 60, label=f"every replica of group {group_id} to know a leader other than {old_leader}")
