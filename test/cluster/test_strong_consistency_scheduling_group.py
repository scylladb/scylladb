#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import logging

import pytest

from test import DEBUG_MODES
from test.cluster.test_strong_consistency import DEFAULT_CMDLINE
from test.cluster.util import new_test_keyspace, new_test_table
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import gather_safely

logger = logging.getLogger(__name__)

RUNTIME_METRIC = 'scylla_scheduler_runtime_ms'


async def runtime_ms(manager: ScyllaClusterManager, scheduling_group: str) -> float:
    """CPU time, in ms, spent in `scheduling_group`, summed over all nodes and shards."""
    total = 0
    for server in await manager.running_servers():
        metrics = await manager.metrics.query(server.ip_addr)
        runtime = metrics.get(RUNTIME_METRIC, {'group': scheduling_group})
        # A missing series would read as 0 ms; for `gossip` that would pass the comparison.
        assert runtime is not None, f"{server.ip_addr} has no {RUNTIME_METRIC} series for scheduling group {scheduling_group}"
        total += runtime
    return total


@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='dev mode is enough: the scheduling group of the raft servers does not depend on the build mode')
async def test_sc_writes_run_in_sl_default_scheduling_group(manager: ScyllaClusterManager):
    """
    Reproduces SCYLLADB-7012: the raft work of a strongly consistent write ran in the
    `gossip` scheduling group. The tablets' raft servers inherited `gossip` from the
    group0 apply path that starts them. An EC write runs in `sl:default`.

    The coordinator part of the writes runs in `sl:default` with or without the bug.
    With the bug, `gossip` takes about 1.25x the CPU of `sl:default` on a dev build.
    With the fix, the raft fibers run in `sl:default`, and `gossip` plus `main` take
    about 0.25x. The rest of `gossip` is background work and the connection-level work
    of the RAFT_* verbs, which use the gossip connection. The test requires less than
    0.5x. `main` is counted so that raft fibers in `main` fail the test too.
    """
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    cql, _ = await manager.get_ready_cql(servers)
    ksdef = ("WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
             " AND tablets = {'initial': 4} AND consistency = 'global'")
    async with new_test_keyspace(manager, ksdef) as keyspace:
        async with new_test_table(manager, keyspace, "pk int PRIMARY KEY, c int") as table:
            insert = cql.prepare(f"INSERT INTO {table} (pk, c) VALUES (?, ?)")
            # Warm up: the first write waits for a leader.
            await cql.run_async(insert, [0, 0])

            scheduling_groups = ('sl:default', 'gossip', 'main')
            before = {scheduling_group: await runtime_ms(manager, scheduling_group) for scheduling_group in scheduling_groups}
            writes, concurrency = 10000, 100
            for start in range(0, writes, concurrency):
                await gather_safely(*[cql.run_async(insert, [pk, pk]) for pk in range(start, start + concurrency)])
            runtime = {scheduling_group: await runtime_ms(manager, scheduling_group) - before[scheduling_group]
                       for scheduling_group in scheduling_groups}

    logger.info(f"CPU of {writes} strongly consistent writes, in ms: {runtime}")
    assert runtime['sl:default'] > 0
    assert runtime['gossip'] + runtime['main'] < runtime['sl:default'] / 2, f"CPU in ms: {runtime}"
