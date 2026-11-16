#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Node failures and recovery of a strongly consistent table under the register workload.

Three nodes, RF=3, and one disruptor per test: random nodes crashed and restarted again
and again, the whole cluster killed and restarted.  A replica killed and restarted, and
the majority lost and restored, with the default commitlog, are in
test_strong_consistency_failures_under_load.py; the crash tests here run where the
replay differs from that: over segments the groups released.

Every test is one run of the workload in three parts: a warmup on the whole cluster,
the disruption, and a healed part on the whole cluster again, after which the run
stops.  The checker verifies the whole history at once: nothing acknowledged is lost,
nothing unacknowledged appears, and every read agrees with one order.  The cluster, the
workload and the actions that break the cluster are in rig.py; this file picks which
action to take and what to require of the cluster around it.

A crashed node brings its raft log back from its commitlog.  With the default 64 MB
segments a short run closes a segment only at a restart and no group ever releases one,
so the crash tests run with 1 MB segments and a node flushed every second or two
(``REPLAY_SETUPS``, with and without O_DSYNC): the groups then release segments in flush
rounds and move their descriptors forward, and the commitlog deletes the segments, while
the nodes are being killed.  A crash lands between a release and the flush of its
descriptor, and the replay starts from a descriptor the run moved.
"""

from __future__ import annotations

import logging

import pytest

from test.cluster.strong_consistency.rig import (
    COMMITLOG_SETUPS, GAP_S, GROUPS_START_TIMEOUT_S, RESTART_S, sc_rig)
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)
pytestmark = [pytest.mark.asyncio, pytest.mark.no_parallel]  # 30-100s each in dev, minutes in debug

# The crash tests replay over released segments; with the default ones nothing is
# released, and test_strong_consistency_failures_under_load.py covers that replay.
REPLAY_SETUPS = ["small-segments", "o-dsync"]


# --- random nodes crashed and restarted again and again -----------------------------

CYCLES = 3


@pytest.mark.parametrize("commitlog", REPLAY_SETUPS)
async def test_repeated_crash_restart_cycles_under_load(manager: ScyllaClusterManager, tmp_path, slow: int,
                                                        commitlog: str):
    """Crash and restart random nodes again and again under load, over four tablets.

    Each cycle takes a node down for a few seconds and brings it back, so leaders of
    different tablets die, followers catch up on what they missed, and a node can die
    again soon after it rejoined.  Between two cycles the cluster is whole and nothing may
    fail; the checker verifies the whole history.

    Run over each REPLAY_SETUPS: with small segments and flushes the crashed node
    replays a raft log that spans several segments, of which the groups released some.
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
                logger.info("Cycle %d: killing %s", cycles_done, victim.ip_addr)
                await rig.crash(victim, down_s=GAP_S)
                cycles_done += 1
                logger.info("Cycle %d: %s is back and caught up", cycles_done - 1, victim.ip_addr)

        await rig.run(CYCLES * (GAP_S + RESTART_S) + (CYCLES - 1) * GAP_S, disrupt)
        assert cycles_done == CYCLES, f"only {cycles_done} of {CYCLES} crash-restart cycles fit in the run"
        await rig.check(tmp_path)


# --- the whole cluster killed and restarted -----------------------------------------

MIN_WRITES_BEFORE_CRASH = 50


@pytest.mark.parametrize("commitlog", REPLAY_SETUPS)
async def test_whole_cluster_crash_under_load(manager: ScyllaClusterManager, tmp_path, slow: int, commitlog: str):
    """Kill all three nodes at once under load, then restart them together.

    The requests in flight at the crash are the only ones whose fate is unknown; the ones
    sent while every node is down never leave the client.  After the restart nothing may
    fail, and the checker verifies the history across the crash: what raft committed
    before the crash is there, what the clients were told had failed is not.  Four
    tablets, so every node brings back several raft groups.

    No replica survives to fill a gap: every committed entry comes back from some node's
    own commitlog, so this is the test of the replay that loses the most if it drops one.
    """
    async with sc_rig(manager, slow, initial_tablets=4, commitlog=COMMITLOG_SETUPS[commitlog]) as rig:
        crash = None

        async def disrupt() -> None:
            nonlocal crash
            logger.info("Killing every node")
            crash = await rig.crash(*rig.servers)
            logger.info("Every node is back and caught up")

        await rig.run(GROUPS_START_TIMEOUT_S + RESTART_S, disrupt)

        before_crash = rig.workload.stats(within_ns=(0, crash.start_ns))
        assert before_crash.write_ok >= MIN_WRITES_BEFORE_CRASH, f"too few writes before the crash: {before_crash}"
        await rig.check(tmp_path)
