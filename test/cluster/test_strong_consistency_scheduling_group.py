#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import logging
import time

import pytest

from test import DEBUG_MODES
from test.cluster.test_strong_consistency import DEFAULT_CMDLINE
from test.cluster.util import new_test_keyspace, new_test_table
from test.pylib.internal_types import ServerInfo
from test.pylib.rest_client import ScyllaMetrics, ScyllaMetricsLine
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import gather_safely

logger = logging.getLogger(__name__)

RUNTIME_METRIC = 'scylla_scheduler_runtime_ms'
SENT_MESSAGES_METRIC = 'scylla_rpc_client_sent_messages'
SCHEDULING_GROUPS = ('sl:default', 'gossip', 'main')
GOSSIP_CONNECTION_MESSAGES = 'gossip connection messages'


async def cpu_ms_and_gossip_messages(manager: ScyllaClusterManager) -> dict[str, float]:
    """
    CPU time in ms of each of SCHEDULING_GROUPS, and the number of RPC messages sent on
    the gossip connection, summed over all nodes and shards.
    """
    totals = dict.fromkeys(SCHEDULING_GROUPS + (GOSSIP_CONNECTION_MESSAGES,), 0.0)
    for server in await manager.running_servers():
        metrics = await manager.metrics.query(server.ip_addr)
        for scheduling_group in SCHEDULING_GROUPS:
            server_runtime = metrics.get(RUNTIME_METRIC, {'group': scheduling_group})
            # A missing series would read as 0 ms; for `gossip` that would pass the comparison.
            assert server_runtime is not None, f"{server.ip_addr} has no {RUNTIME_METRIC} series for scheduling group {scheduling_group}"
            totals[scheduling_group] += server_runtime
        totals[GOSSIP_CONNECTION_MESSAGES] += sent_messages(server, metrics, 'gossip')
    return totals


def sent_messages(server: ServerInfo, metrics: ScyllaMetrics, connection_kind: str) -> float:
    """
    RPC messages that `server` sent on the connections of `connection_kind` ('gossip', 'statement', ...),
    summed over all shards and peers.
    """
    # The domain of a connection is its isolation cookie, "<kind>" or "<kind>:<tenant>",
    # followed by ":<dc>" once the peer's DC is known.
    values = [
        parsed.value for metric_line in metrics.lines_by_prefix(SENT_MESSAGES_METRIC)
        if (parsed := ScyllaMetricsLine.from_string(metric_line)) and parsed.labels.get('domain', '').split(':')[0] == connection_kind
    ]
    # After a rename of the metric or of the domain, no series would match, and 0 messages would pass a comparison.
    assert values, f"{server.ip_addr} has no {SENT_MESSAGES_METRIC} series for the {connection_kind} connection"
    return sum(values)


@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='dev mode is enough: the scheduling group of the raft servers does not depend on the build mode')
async def test_sc_writes_run_in_sl_default_scheduling_group(manager: ScyllaClusterManager):
    """
    Reproduces SCYLLADB-7012: the raft servers of strongly consistent tablets inherited `gossip`
    from the group0 apply path that starts them. The raft verbs they send (raft_rpc) used the
    gossip connection, whose handlers run in `gossip`.

    CPU relative to `sl:default` on a dev build: `gossip` takes 1.25x with the raft servers in
    `gossip`, 0.15-0.2x with only their raft verbs on the gossip connection, and at most 0.03x
    with the fix. `main` takes 0.04x locally and up to 0.38x in CI. The CPU bounds catch only raft
    servers running in `gossip`, so the test also counts gossip connection messages: 8393-9757
    with the raft verbs on the gossip connection, 20-37 without (failure detector pings and gossip,
    in a write phase of 0.4 s).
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

            before = await cpu_ms_and_gossip_messages(manager)
            started = time.monotonic()
            writes, concurrency = 10000, 100
            for start in range(0, writes, concurrency):
                await gather_safely(*[cql.run_async(insert, [pk, pk]) for pk in range(start, start + concurrency)])
            elapsed = time.monotonic() - started
            after = await cpu_ms_and_gossip_messages(manager)
    delta = {name: after[name] - before[name] for name in before}

    logger.info(f"CPU in ms and gossip connection messages of {writes} strongly consistent writes in {elapsed:.1f} s: {delta}")
    assert delta['sl:default'] > 0, f"no CPU time in sl:default: {delta}"
    assert delta['gossip'] < delta['sl:default'] / 2, f"gossip CPU is not below 0.5x of sl:default: {delta}"
    assert delta['main'] < delta['sl:default'] * 0.75, f"main CPU is not below 0.75x of sl:default: {delta}"
    # Failure detector pings and gossip send about 65 messages per second in this cluster. The bound allows
    # writes / 10 plus 200 per second, capped at writes / 2: the raft verbs send close to one message per
    # write, so a slow run still catches them. Pings and gossip reach the cap after about 77 s of writes.
    gossip_messages_bound = min(writes / 10 + 200 * elapsed, writes / 2)
    assert delta[GOSSIP_CONNECTION_MESSAGES] < gossip_messages_bound, f"raft verbs still use the gossip connection: {delta}"
