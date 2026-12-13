#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import time

import pytest
from cassandra.protocol import InvalidRequest

from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import unique_name, wait_for

BLOCK_APPLY = "group0_state_machine::block_apply"
# Counts the group0 read barriers that the lagging node runs.
READ_BARRIER = "sleep_in_read_barrier"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.xfail(reason="SCYLLADB-7198", raises=InvalidRequest)
async def test_use_keyspace_on_lagging_node(manager: ScyllaClusterManager) -> None:
    """Reproduces SCYLLADB-7198: a node that lags on group0 apply does not
    have a keyspace that the cluster already created. USE of that keyspace
    on the lagging node must wait for the node to apply the change, and
    not fail with "Keyspace ... does not exist".
    """
    servers = await manager.servers_add(3)
    cql, hosts = await manager.get_ready_cql(servers)
    lagging = servers[2]
    cql_lagging = await manager.get_cql_exclusive(lagging)
    ks = unique_name()

    async def created_on_first_node() -> bool | None:
        rows = await cql.run_async(f"SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'", host=hosts[0])
        return True if rows else None

    # Apply the earlier group0 changes, so that the block stops the CREATE KEYSPACE.
    await read_barrier(manager.api, lagging.ip_addr)
    await manager.api.enable_injection(lagging.ip_addr, BLOCK_APPLY, one_shot=False)
    await manager.api.enable_injection(lagging.ip_addr, READ_BARRIER, one_shot=False)
    statements = []
    try:
        statements.append(cql.run_async(f"CREATE KEYSPACE {ks} WITH replication = "
                                        "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}", host=hosts[0]))
        await wait_for(created_on_first_node, time.time() + 60, period=0.1)

        barriers = await manager.api.get_injection_enter_count(lagging.ip_addr, READ_BARRIER)
        statements.append(cql_lagging.run_async(f"USE {ks}"))
        barrier = asyncio.ensure_future(
            manager.api.wait_for_injection_enter(lagging.ip_addr, READ_BARRIER, threshold=barriers + 1))
        # Release the block only after USE fails or waits in the read barrier.
        await asyncio.wait([statements[-1], barrier], return_when=asyncio.FIRST_COMPLETED)
        barrier.cancel()
    finally:
        await manager.api.disable_injection(lagging.ip_addr, READ_BARRIER)
        await manager.api.disable_injection(lagging.ip_addr, BLOCK_APPLY)
        try:
            await asyncio.gather(*statements)
        finally:
            await cql.run_async(f"DROP KEYSPACE IF EXISTS {ks}")

    assert cql_lagging.keyspace == ks
