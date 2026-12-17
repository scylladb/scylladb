#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Bootstrapping a node skips the vnode-based CDC generation when tablets are
enforced and no table of a vnode-based keyspace uses CDC.
See docs/features/cdc/cdc-stream-changes.rst."""

from test.cluster.util import live_update_config, new_test_keyspace, new_test_table
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for_cql_and_get_hosts

import logging
import time

logger = logging.getLogger(__name__)

ENFORCED = {'tablets_mode_for_new_keyspaces': 'enforced'}


async def cdc_generation_ids(manager: ScyllaClusterManager, cql, servers) -> set:
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    await read_barrier(manager.api, servers[0].ip_addr)
    rows = await cql.run_async("SELECT id FROM system.cdc_generations_v3 WHERE key = 'cdc_generations'", host=hosts[0])
    return {r.id for r in rows}


async def assert_generation_covers_ring(cql, servers, gen_id):
    """Every token of every node is a range end in the generation, as nodetool checkAndRepairCdcStreams requires."""
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    ring = {int(t) for r in await cql.run_async("SELECT tokens FROM system.topology", host=hosts[0]) if r.tokens for t in r.tokens}
    rows = await cql.run_async("SELECT range_end FROM system.cdc_generations_v3 WHERE key = 'cdc_generations' AND id = %s",
                               [gen_id], host=hosts[0])
    assert ring <= {r.range_end for r in rows}


async def test_bootstrap_skips_unused_cdc_generation(manager: ScyllaClusterManager):
    servers = await manager.servers_add(1, config=ENFORCED)
    cql = manager.get_cql()
    first_gens = await cdc_generation_ids(manager, cql, servers)
    assert len(first_gens) == 1

    logger.info("A tablets table with CDC does not need a vnode generation")
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks, \
               new_test_table(manager, ks, "pk int PRIMARY KEY, v int", " WITH cdc = {'enabled': true}") as table:
        logger.info("Bootstrapping two nodes; no vnode table uses CDC, so no new generation")
        servers += await manager.servers_add(2, config=ENFORCED)
        assert await cdc_generation_ids(manager, cql, servers) == first_gens
        await cql.run_async(f"INSERT INTO {table} (pk, v) VALUES (1, 1)")
        assert len(await cql.run_async(f"SELECT * FROM {table}_scylla_cdc_log")) == 1

    logger.info("CDC enabled later on a vnode table: checkAndRepairCdcStreams creates a generation matching the ring")
    await live_update_config(manager, servers, 'tablets_mode_for_new_keyspaces', 'enabled')
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                                          " AND tablets = {'enabled': false}") as ks, \
               new_test_table(manager, ks, "pk int PRIMARY KEY, v int", " WITH cdc = {'enabled': true}"):
        # The node that ran CREATE TABLE warns that the generation does not match the ring.
        logs = [await manager.server_open_log(s.server_id) for s in servers]
        assert any([await log.grep("current CDC generation does not match the token ring") for log in logs])
        await manager.api.client.post("/storage_service/cdc_streams_check_and_repair", servers[0].ip_addr)
        repaired_gens = await cdc_generation_ids(manager, cql, servers)
        # Check only the new generation IDs: older generations can be garbage-collected meanwhile.
        new_gens = repaired_gens - first_gens
        assert len(new_gens) == 1
        await assert_generation_covers_ring(cql, servers, next(iter(new_gens)))

        logger.info("With a vnode CDC table, bootstrap creates a new generation even when tablets are enforced")
        await live_update_config(manager, servers, 'tablets_mode_for_new_keyspaces', 'enforced')
        servers += await manager.servers_add(1, config=ENFORCED)
        new_gens = await cdc_generation_ids(manager, cql, servers) - repaired_gens
        assert len(new_gens) == 1
        await assert_generation_covers_ring(cql, servers, next(iter(new_gens)))
