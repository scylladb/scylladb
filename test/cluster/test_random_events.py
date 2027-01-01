#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Test that the events of the "--random-events" option really happen."""

import time

import pytest

from test.cluster.util import get_topology_coordinator, new_test_keyspace
from test.pylib.random_events import INJECTIONS, RANDOM_EVENTS
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas
from test.pylib.util import wait_for


@pytest.mark.requires_error_injection
async def test_random_leader_changes(manager: ScyllaClusterManager) -> None:
    servers = await manager.servers_add(3, auto_rack_dc='dc1')
    first_leader = await get_topology_coordinator(manager)
    # The same injection as in RANDOM_EVENTS, but with changes once in half a
    # second instead of 10, to have a short test.
    [injection] = RANDOM_EVENTS['leader-changes'][INJECTIONS]
    for server in servers:
        await manager.api.enable_injection(server.ip_addr, injection['name'], one_shot=False, parameters={'value': '500'})

    async def leader_changed() -> bool | None:
        return await get_topology_coordinator(manager) != first_leader or None

    await wait_for(leader_changed, time.time() + 60)


@pytest.mark.requires_error_injection
async def test_random_tablet_migrations(manager: ScyllaClusterManager) -> None:
    servers = await manager.servers_add(2, config=RANDOM_EVENTS['tablet-migrations'],
                                        property_file={'dc': 'dc1', 'rack': 'rack1'})
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                                          " AND tablets = {'initial': 8}") as ks:
        await manager.get_cql().run_async(f'CREATE TABLE {ks}.t (p int PRIMARY KEY)')
        # The tablets of the new table are already balanced between the nodes
        # and shards, so without the injection none of them would migrate.
        first_replicas = await get_all_tablet_replicas(manager, servers[0], ks, 't')

        async def tablet_migrated() -> bool | None:
            return await get_all_tablet_replicas(manager, servers[0], ks, 't') != first_replicas or None

        await wait_for(tablet_migrated, time.time() + 60)
