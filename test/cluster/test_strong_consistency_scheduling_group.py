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
SCHEDULING_GROUPS = ('sl:default', 'gossip', 'main')


async def counters(manager: ScyllaClusterManager) -> dict[str, float]:
    """CPU time in ms of each of SCHEDULING_GROUPS, summed over all nodes and shards."""
    totals = dict.fromkeys(SCHEDULING_GROUPS, 0.0)
    for server in await manager.running_servers():
        metrics = await manager.metrics.query(server.ip_addr)
        for scheduling_group in SCHEDULING_GROUPS:
            server_runtime = metrics.get(RUNTIME_METRIC, {'group': scheduling_group})
            # A missing series would read as 0 ms; for `gossip` that would pass the comparison.
            assert server_runtime is not None, f"{server.ip_addr} has no {RUNTIME_METRIC} series for scheduling group {scheduling_group}"
            totals[scheduling_group] += server_runtime
    return totals


@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='dev mode is enough: the scheduling group of the raft servers does not depend on the build mode')
async def test_sc_writes_run_in_sl_default_scheduling_group(manager: ScyllaClusterManager):
    """
    Reproduces SCYLLADB-7012: the raft servers of strongly consistent tablets inherited `gossip`
    from the group0 apply path that starts them. An EC write runs in `sl:default`, and so does
    the coordinator part of an SC write.

    CPU relative to `sl:default` on a dev build: `gossip` takes 1.25x with the raft servers in
    `gossip`, and 0.15-0.2x with the fix. The rest of `gossip` is the RAFT_* verbs, which use
    the gossip connection, whose handlers run in `gossip`. `main` takes 0.04x locally and up to
    0.38x in CI. The test requires `gossip` < 0.5x and `main` < 0.75x, so it fails if the raft
    servers run in `gossip`.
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

            before = await counters(manager)
            writes, concurrency = 10000, 100
            for start in range(0, writes, concurrency):
                await gather_safely(*[cql.run_async(insert, [pk, pk]) for pk in range(start, start + concurrency)])
            after = await counters(manager)
    delta = {name: after[name] - before[name] for name in before}

    logger.info(f"CPU in ms of {writes} strongly consistent writes: {delta}")
    assert delta['sl:default'] > 0, f"no CPU time in sl:default: {delta}"
    assert delta['gossip'] < delta['sl:default'] / 2, f"gossip CPU is not below 0.5x of sl:default: {delta}"
    assert delta['main'] < delta['sl:default'] * 0.75, f"main CPU is not below 0.75x of sl:default: {delta}"
