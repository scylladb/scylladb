#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Node failures and recovery of a strongly consistent table under the register workload.

Three nodes, RF=3, one failure per test.  Every test is one run of the workload: a warmup,
the disruption, and a healed part on the whole cluster.  The checker then verifies the whole
history.  The cluster and the actions that break it are in rig.py.

The raft log lives in the commitlog, and a crashed node replays it.  With the default 32 MB
segments a short run closes a segment only at a restart and releases none; that replay is
covered by test_strong_consistency_failures_under_load.py (#31997).  The crash tests here
run over REPLAY_SETUPS: 1 MB segments and frequent flushes, with and without O_DSYNC, so
that the groups release segments and move their descriptors while the nodes are being killed.
"""

from __future__ import annotations

import logging
from typing import Optional

import pytest

from test.cluster.strong_consistency.rig import (
    COMMITLOG_SETUPS, ELECT_S, GAP_S, GROUPS_START_TIMEOUT_S, HELD_S, RELEASE_S, RESTART_S,
    assert_doomed_writes_absent, assert_local_reads_match, sc_rig)
from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)
pytestmark = [pytest.mark.asyncio, pytest.mark.no_parallel]  # 30-100s each in dev, minutes in debug

# The COMMITLOG_SETUPS in which the groups release segments.
REPLAY_SETUPS = ["small-segments", "o-dsync"]


# --- random nodes crashed and restarted again and again -----------------------------

CYCLES = 3


@pytest.mark.parametrize("commitlog", REPLAY_SETUPS)
async def test_repeated_crash_restart_cycles_under_load(manager: ScyllaClusterManager, tmp_path, slow: int,
                                                        commitlog: str):
    """Crash and restart random nodes again and again under load, over four tablets.

    Leaders of different tablets die, followers catch up on what they missed, and a node can
    die again soon after it rejoined.  Between two cycles nothing may fail.
    """
    async with sc_rig(manager, slow, initial_tablets=4, commitlog=COMMITLOG_SETUPS[commitlog]) as rig:
        cycles_done = 0

        async def disrupt() -> None:
            nonlocal cycles_done
            rng = rig.workload.rng_for("killer")
            while cycles_done < CYCLES and not rig.workload.stop_event.is_set():
                if cycles_done:
                    await rig.sleep(GAP_S)
                victim = rng.choice(rig.servers)
                await rig.wait_for_release(victim)
                logger.info("Cycle %d: killing %s", cycles_done, victim.ip_addr)
                await rig.crash(victim, down_s=GAP_S)
                cycles_done += 1
                logger.info("Cycle %d: %s is back and caught up", cycles_done - 1, victim.ip_addr)

        await rig.run(CYCLES * (RELEASE_S + GAP_S + RESTART_S) + (CYCLES - 1) * GAP_S, disrupt)
        assert cycles_done == CYCLES, f"only {cycles_done} of {CYCLES} crash-restart cycles fit in the run"
        await rig.check(tmp_path)


# --- a leader killed with an uncommitted tail ---------------------------------------

ROUNDS = 2


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("commitlog", list(COMMITLOG_SETUPS))
async def test_uncommitted_tail_truncated_under_load(manager: ScyllaClusterManager, tmp_path, slow: int,
                                                  commitlog: str):
    """Kill a leader that holds entries nobody else has, under load, and let the next leader overwrite them.

    A raft log truncation leaves the discarded copies in the append-only commitlog, and
    Rig.truncate_uncommitted_tail makes a replay meet them.  To the checker the writes cut
    off with the tail are indeterminate, so it would accept one that a replay applied; the
    doomed writes are the ones that must never be read back, on any replica.

    Run over each COMMITLOG_SETUPS.  With small segments and flushes the old leader's
    descriptor is moved past the truncated entries before the second crash, so that the
    replay meets them at or below the descriptor's index.  With the default segments
    nothing is released, and it meets them above it.
    """
    setup = COMMITLOG_SETUPS[commitlog]
    async with sc_rig(manager, slow, commitlog=setup) as rig:
        [group_id] = rig.group_ids
        rounds_done = 0

        async def disrupt() -> None:
            nonlocal rounds_done
            while rounds_done < ROUNDS and not rig.workload.stop_event.is_set():
                if rounds_done:
                    await rig.sleep(GAP_S)
                await rig.truncate_uncommitted_tail(group_id, move_descriptor=bool(setup.flush_every_s))
                rounds_done += 1

        await rig.run(ROUNDS * (ELECT_S + 2 * RESTART_S) + (ROUNDS - 1) * GAP_S, disrupt)
        assert rounds_done == ROUNDS, f"only {rounds_done} of {ROUNDS} rounds fit in the run"
        await rig.check(tmp_path)
        await assert_doomed_writes_absent(rig, await rig.wait_caught_up())


# --- a replica killed between storing entries and acknowledging them -----------------

# Writes that must succeed while a follower's stores are held: the other follower makes
# the quorum.  About 100 fit in 3s on an idle machine.
MIN_WRITES_WHILE_HELD = 20


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("role", ["follower", "leader"])
async def test_crash_between_store_and_ack_under_load(manager: ScyllaClusterManager, tmp_path, slow: int, role: str):
    """Kill a replica whose raft log is on disk but not yet acknowledged, under load.

    Replay must bring the unacknowledged entries back in agreement with the group
    (Rig.hold_stores_then_kill).  While a follower is held the other one makes the quorum, so
    writes go on; while the leader is held no write commits, which shows the hold is real.
    """
    async with sc_rig(manager, slow) as rig:
        [group_id] = rig.group_ids
        victim: Optional[ServerInfo] = None
        held = None

        async def disrupt() -> None:
            nonlocal victim, held
            leader = await rig.leader()
            victim = leader if role == "leader" else next(s for s in rig.servers if s != leader)
            logger.info("Holding the stores of group %s on %s, the %s", group_id, victim.ip_addr, role)
            held = await rig.hold_stores_then_kill(group_id, victim, held_s=HELD_S, down_s=GAP_S)
            logger.info("%s is back and caught up", victim.ip_addr)

        await rig.run(HELD_S + GAP_S + RESTART_S, disrupt)

        while_held = rig.workload.stats(within_ns=held.span_ns)
        if role == "follower":
            assert while_held.write_ok >= MIN_WRITES_WHILE_HELD, (
                f"only {while_held.write_ok} writes succeeded while a follower's stores were held: {while_held}")
        else:
            assert while_held.write_ok == 0, f"writes committed while the leader's stores were held: {while_held}"
        await rig.check(tmp_path)
        await assert_local_reads_match(rig, victim)


# --- the whole cluster killed and restarted -----------------------------------------

MIN_WRITES_BEFORE_CRASH = 50


@pytest.mark.parametrize("commitlog", REPLAY_SETUPS)
async def test_whole_cluster_crash_under_load(manager: ScyllaClusterManager, tmp_path, slow: int, commitlog: str):
    """Kill all three nodes at once under load, then restart them together.

    No replica survives to fill a gap: every committed entry must come back from some
    node's own commitlog.
    """
    async with sc_rig(manager, slow, initial_tablets=4, commitlog=COMMITLOG_SETUPS[commitlog]) as rig:
        crash = None

        async def disrupt() -> None:
            nonlocal crash
            await rig.wait_for_release(*rig.servers)
            logger.info("Killing every node")
            crash = await rig.crash(*rig.servers)
            logger.info("Every node is back and caught up")

        await rig.run(RELEASE_S + GROUPS_START_TIMEOUT_S + RESTART_S, disrupt)

        before_crash = rig.workload.stats(within_ns=(0, crash.start_ns))
        assert before_crash.write_ok >= MIN_WRITES_BEFORE_CRASH, f"too few writes before the crash: {before_crash}"
        await rig.check(tmp_path)
