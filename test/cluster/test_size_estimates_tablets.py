#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import logging
import time

import pytest

from test.cluster.util import new_test_keyspace, new_test_table
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_replica
from test.pylib.util import wait_for_cql_and_get_hosts

logger = logging.getLogger(__name__)

MIN_TOKEN = -(2**63)


async def estimates_per_host(manager, servers, hosts, ks, cf):
    for s in servers:
        # Every node must see the final tablet map before reporting.
        await read_barrier(manager.api, s.ip_addr)
        await manager.api.keyspace_flush(s.ip_addr, ks, cf)
    res = {}
    for s, h in zip(servers, hosts):
        rows = await manager.get_cql().run_async(
            f"SELECT range_start, range_end, partitions_count FROM system.size_estimates "
            f"WHERE keyspace_name = '{ks}' AND table_name = '{cf}'", host=h)
        res[s.server_id] = [(int(r.range_start), int(r.range_end), r.partitions_count) for r in rows]
    logger.info(f"size_estimates per server: {res}")
    return res


async def check_estimates(manager, server, ks, cf, estimates, n):
    tablets = await get_all_tablet_replicas(manager, server, ks, cf)
    last_tokens = [t.last_token for t in tablets]
    expected = sorted(zip([MIN_TOKEN] + last_tokens[:-1], last_tokens))
    reported = sorted((start, end) for rows in estimates.values() for start, end, _ in rows)
    assert reported == expected
    # Same 25% slack as cqlpy's test_partitions_estimate_simple_small.
    total = sum(c for rows in estimates.values() for _, _, c in rows)
    assert n / 1.25 < total < n * 1.25


# Reproduces CUSTOMER-742: size_estimates reported vnode ranges for tablet tables.
async def test_size_estimates_report_primary_tablets(manager: ScyllaClusterManager):
    servers = await manager.servers_add(3, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
    ])
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    N = 100
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} "
                                          "AND tablets = {'enabled': true}") as ks, \
               new_test_table(manager, ks, "pk int PRIMARY KEY", " WITH tablets = {'min_tablet_count': 8}") as table:
        cf = table.split(".")[1]
        insert = cql.prepare(f"INSERT INTO {table} (pk) VALUES (?)")
        await asyncio.gather(*[cql.run_async(insert, [k]) for k in range(N)])

        estimates = await estimates_per_host(manager, servers, hosts, ks, cf)
        await check_estimates(manager, servers[0], ks, cf, estimates, N)

        # Move the reporting r1 replica of a tablet to the other r1 node: the source stops hosting
        # the tablet, so the reporting node must change.
        host_of = {s.server_id: h for s, h in zip(servers, host_ids)}
        def reporters(estimates):
            return {end: host_of[sid] for sid, rows in estimates.items() for _, end, _ in rows}
        reporter = reporters(estimates)
        other_r1 = {host_ids[0]: host_ids[1], host_ids[1]: host_ids[0]}
        tablets = await get_all_tablet_replicas(manager, servers[0], ks, cf)
        candidates = [(t, r) for t in tablets for r in t.replicas if r[0] in other_r1 and reporter[t.last_token] == r[0]]
        assert candidates, f"no tablet reported by one of its r1 replicas: {reporter}"
        t, (src_host, src_shard) = candidates[0]
        await manager.api.move_tablet(servers[0].ip_addr, ks, cf, src_host, src_shard, other_r1[src_host], 0, t.last_token)

        estimates = await estimates_per_host(manager, servers, hosts, ks, cf)
        await check_estimates(manager, servers[0], ks, cf, estimates, N)
        assert reporters(estimates)[t.last_token] != src_host


# Reproduces SCYLLADB-7514: while a tablet migrates between shards of a node, both shards hold
# its sstables, and size_estimates counted them on both.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_size_estimates_intranode_migration(manager: ScyllaClusterManager):
    server = await manager.server_add(cmdline=["--smp", "2"])
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    N = 1000
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                          "AND tablets = {'initial': 1}") as ks, \
               new_test_table(manager, ks, "pk int PRIMARY KEY") as table:
        cf = table.split(".")[1]
        insert = cql.prepare(f"INSERT INTO {table} (pk) VALUES (?)")
        await asyncio.gather(*[cql.run_async(insert, [k]) for k in range(N)])
        await manager.api.keyspace_flush(server.ip_addr, ks, cf)

        async def total():
            rows = await cql.run_async(f"SELECT partitions_count FROM system.size_estimates "
                                       f"WHERE keyspace_name = '{ks}' AND table_name = '{cf}'")
            return sum(r.partitions_count for r in rows)

        assert N / 1.25 < await total() < N * 1.25

        # Stop the move after the sstables are cloned to the new shard, while reads still use the old one.
        await manager.api.enable_injection(server.ip_addr, "pause_after_streaming_tablet", one_shot=True)
        host, src_shard = await get_tablet_replica(manager, server, ks, cf, 0)
        move = asyncio.create_task(manager.api.move_tablet(server.ip_addr, ks, cf, host, src_shard, host, 1 - src_shard, 0))
        await manager.api.wait_for_injection_enter(server.ip_addr, "pause_after_streaming_tablet")
        try:
            assert N / 1.25 < await total() < N * 1.25
        finally:
            await manager.api.message_injection(server.ip_addr, "pause_after_streaming_tablet")
            await move
        assert N / 1.25 < await total() < N * 1.25
