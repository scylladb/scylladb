#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Until the tablet balancing algorithm is set cluster-wide with ALTER CLUSTER, each node uses its
# scylla.yaml value, and the one of the node running the topology coordinator applies. During a
# rolling upgrade, or with mixed scylla.yaml values, the coordinator can move between nodes which
# plan with different algorithms. Each may then rearrange what the other placed, but only once:
# when the coordinator stays with one algorithm, that algorithm converges and plans nothing more.

import logging
import math
from collections import defaultdict

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas
from test.cluster.util import ensure_group0_leader_on, get_current_group0_config, new_test_keyspace

logger = logging.getLogger(__name__)

cmdline = ['--smp', '2', '--logger-log-level', 'load_balancer=debug']
cfg = {
    'tablet_load_stats_refresh_interval_in_seconds': 1,
    'enforce_rack_list': True,
    # The size-based planner counts every tablet as at least this size. The default would make
    # the test's tablets all look the same to it, and it would have nothing to rearrange.
    'minimal_tablet_size_for_balancing': 1024,
}

# Tablet count of each table. With one replica per rack, a shard's share of a table is its
# tablet count over the shards of the rack.
tables = {'t1': 16, 't2': 8}


async def test_coordinator_moves_between_balancing_algorithms(manager: ScyllaClusterManager):
    # Three nodes of each algorithm, in both racks. Only a group0 voter can become the topology
    # coordinator, and group0 has at most five voters, so at least two nodes of each algorithm
    # are voters.
    layout = [('r1', 'pressure'), ('r1', 'size-based'), ('r1', 'pressure'),
              ('r2', 'size-based'), ('r2', 'pressure'), ('r2', 'size-based')]
    servers = [await manager.server_add(cmdline=cmdline, config=cfg | {'tablet_load_balancer_algorithm': algo},
                                        property_file={'dc': 'dc1', 'rack': rack})
               for rack, algo in layout]
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    rack_of = {h: rack for h, (rack, _) in zip(host_ids, layout)}
    voters = {h for h, can_vote in await get_current_group0_config(manager, servers[0]) if can_vote}
    def voting(algorithm):
        return [s for s, h, (_, algo) in zip(servers, host_ids, layout) if algo == algorithm and str(h) in voters]
    pressure, size_based = voting('pressure'), voting('size-based')
    assert len(pressure) >= 2 and len(size_based) >= 2, f"voters {voters} of {list(zip(host_ids, layout))}"
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        for table, count in tables.items():
            await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int PRIMARY KEY, v text) WITH tablets = {{'min_tablet_count': {count}}}")
        # Rows of different sizes, so that the tablets of t1 differ in size and the size-based
        # planner has bytes to even out. t2 stays empty.
        for pk in range(300):
            await cql.run_async(f"INSERT INTO {ks}.t1 (pk, v) VALUES ({pk}, '{'x' * (1024 + (pk % 7) * 30 * 1024)}')")
        for s in servers:
            await manager.api.keyspace_flush(s.ip_addr, ks)
            # Compaction would change the sizes between the steps.
            await manager.api.disable_autocompaction(s.ip_addr, ks)

        async def placement():
            out = {}
            for table in tables:
                for t in await get_all_tablet_replicas(manager, servers[0], ks, table):
                    out[(table, t.last_token)] = frozenset(t.replicas)
            return out

        def moved(before, after):
            return sum(len(before[k] - after[k]) for k in before)

        def check_shares(p):
            # Every (table, shard) count is the floor or the ceiling of its share.
            for table, count in tables.items():
                per_shard = defaultdict(int)
                for (t, _), replicas in p.items():
                    if t == table:
                        for replica in replicas:
                            per_shard[replica] += 1
                for host, rack in rack_of.items():
                    rack_shards = 2 * sum(1 for r in rack_of.values() if r == rack)
                    for shard in range(2):
                        share = count / rack_shards
                        n = per_shard[(host, shard)]
                        assert math.floor(share) <= n <= math.ceil(share), \
                            f"{table} has {n} tablets on {rack} {host}:{shard}, share {share}, placement {p}"

        async def settle_on(server):
            # Moves the topology coordinator to `server`, and waits until its planner returns an
            # empty plan for fresh load stats.
            await ensure_group0_leader_on(manager, server)
            await manager.api.quiesce_topology(server.ip_addr)
            return await placement()

        await manager.enable_tablet_balancing()
        p = p0 = await settle_on(pressure[0])
        check_shares(p)

        for cycle in range(2):
            # To size-based: it may rearrange the placement once.
            q = await settle_on(size_based[0])
            logger.info(f"cycle {cycle}: pressure -> size-based moved {moved(p, q)} replicas")
            # Another size-based coordinator finds nothing to do.
            assert await settle_on(size_based[1]) == q

            # Back to pressure: it restores the per-table shares.
            p = await settle_on(pressure[1])
            logger.info(f"cycle {cycle}: size-based -> pressure moved {moved(q, p)} replicas")
            check_shares(p)
            # Another pressure coordinator finds nothing to do.
            assert await settle_on(pressure[0]) == p
            if cycle == 0:
                # The planners disagree on this placement, so the handovers above were tested.
                assert moved(p0, q) + moved(q, p) > 0
