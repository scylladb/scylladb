#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas, get_replica_count_by_host
from test.pylib.util import wait_for
from test.cluster.util import new_test_keyspace

import asyncio
import logging
import time

import pytest

logger = logging.getLogger(__name__)


async def test_tablet_capacity_fraction_target(manager: ScyllaClusterManager):
    """Check the two-step decommission that tablet_capacity_fraction_target allows.

    Setting the fraction of a node to 0 moves its tablet replicas to the other nodes, and
    removing the value moves replicas back. With the node emptied, its decommission moves no
    tablets.
    """
    servers = await manager.servers_add(3)
    cql = manager.get_cql()
    host_id = await manager.get_host_id(servers[2].server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 16}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        keys = range(100)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})") for k in keys])

        async def replica_count():
            return (await get_replica_count_by_host(manager, servers[0], ks, "test")).get(host_id, 0)

        async def wait_for_replica_count(predicate, description):
            async def check():
                count = await replica_count()
                logger.info(f"Node {host_id} has {count} tablet replicas, waiting until {description}")
                return True if predicate(count) else None
            await wait_for(check, deadline=time.time() + 120, label=description)

        await wait_for_replica_count(lambda count: count > 0, "it has replicas")

        await cql.run_async(f"ALTER NODE {host_id} WITH tablet_capacity_fraction_target = 0")
        await wait_for_replica_count(lambda count: count == 0, "it is empty")

        await cql.run_async(f"ALTER NODE {host_id} WITH tablet_capacity_fraction_target = NULL")
        await wait_for_replica_count(lambda count: count > 0, "it has replicas again")

        await cql.run_async(f"ALTER NODE {host_id} WITH tablet_capacity_fraction_target = 0")
        await wait_for_replica_count(lambda count: count == 0, "it is empty again")

        # Freeze the replica sets before the decommission. Balancing between the other two
        # nodes may still be going on, and a migration onto the node that started before the
        # second ALTER NODE may still be in flight, since replica counts do not show migrations
        # in progress. Disabling balancing and quiescing the topology lets both finish, and the
        # decommission drains even with balancing disabled.
        await manager.api.disable_tablet_balancing(servers[0].ip_addr)
        await manager.api.quiesce_topology(servers[0].ip_addr)
        if await replica_count() > 0:
            await manager.api.enable_tablet_balancing(servers[0].ip_addr)
            await wait_for_replica_count(lambda count: count == 0, "a migration that was in flight is undone")
            await manager.api.disable_tablet_balancing(servers[0].ip_addr)
            await manager.api.quiesce_topology(servers[0].ip_addr)
        assert await replica_count() == 0
        replicas_before = await get_all_tablet_replicas(manager, servers[0], ks, "test")
        await manager.decommission_node(servers[2].server_id)
        replicas_after = await get_all_tablet_replicas(manager, servers[0], ks, "test")
        assert replicas_after == replicas_before

        rows = await cql.run_async(f"SELECT * FROM {ks}.test")
        assert sorted(r.pk for r in rows) == list(keys)


GB = 1024 * 1024 * 1024


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_capacity_fraction_target_half(manager: ScyllaClusterManager):
    """Check that a target of 0.5 gives a node half the data of a node with the same capacity.

    Both nodes report the same faked capacity through data_file_capacity, and the tables stay
    empty, so the test writes no data. The balancer then counts every tablet with the same
    minimal size, and the replica counts follow the capacities: 32 and 16 of the 48 replicas
    with the target set, 24 and 24 once it is removed.
    """
    cfg = {
        'data_file_capacity': 100 * GB,
        'tablet_load_stats_refresh_interval_in_seconds': 1,
        # The faked capacity is far above the real disk usage, but the disk space monitor still
        # sees the real disk, so keep it from reacting to the host's disk utilization.
        'error_injections_at_startup': ['suppress_disk_space_threshold_checks'],
    }
    cmdline = ['--smp', '2', '--logger-log-level', 'load_balancer=debug']
    servers = await manager.servers_add(2, config=cfg, cmdline=cmdline, property_file={'dc': 'dc1', 'rack': 'r1'})
    cql = manager.get_cql()
    full_host_id = await manager.get_host_id(servers[0].server_id)
    half_host_id = await manager.get_host_id(servers[1].server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 16}") as ks:
        tables = ('t1', 't2', 't3')
        for table in tables:
            await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int PRIMARY KEY, val text)")

        async def wait_for_replica_counts(full_count, half_count):
            async def check():
                counts = {full_host_id: 0, half_host_id: 0}
                for table in tables:
                    for host, count in (await get_replica_count_by_host(manager, servers[0], ks, table)).items():
                        counts[host] += count
                logger.info(f"Replica counts: {counts}, waiting for {full_count} and {half_count}")
                return True if counts == {full_host_id: full_count, half_host_id: half_count} else None
            await wait_for(check, deadline=time.time() + 120, label=f"{full_count} and {half_count} replicas")

        await cql.run_async(f"ALTER NODE {half_host_id} WITH tablet_capacity_fraction_target = 0.5")
        await wait_for_replica_counts(32, 16)

        await cql.run_async(f"ALTER NODE {half_host_id} WITH tablet_capacity_fraction_target = NULL")
        await wait_for_replica_counts(24, 24)
