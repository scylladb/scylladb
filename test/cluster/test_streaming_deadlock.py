#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import logging
import pytest
import time
from cassandra.cluster import ConsistencyLevel

from test import DEBUG_AND_SANITIZE_MODES
from test.cluster.dtest.alternator_utils import random_string
from test.cluster.util import new_test_keyspace
from test.pylib.rest_client import HTTPError
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)


async def test_streaming_deadlock_removenode(request, manager: ScyllaClusterManager):
    # Force removenode to exercise range_streamer and not repair.
    # The bug is in the streaming, and when senders are on different nodes,
    # and receivers are cross-located (B->C, C->B).
    cfg = {
        'rf_rack_valid_keyspaces': False,
        'tablets_mode_for_new_keyspaces': 'disabled',
        'maintenance_reader_concurrency_semaphore_count_limit': 1,
        'enable_repair_based_node_ops': False,
        'enable_cache': False, # Force IO
    }

    cmdline = [
        '--logger-log-level', 'stream_session=trace',
        '--logger-log-level', 'query_processor=trace'
    ]

    servers = await manager.servers_add(3, config=cfg, cmdline=cmdline)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int, v text);")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.test "
                            "WHERE c IS NOT NULL and pk IS NOT NULL PRIMARY KEY (c, pk)")

        keys = range(1024)
        val = random_string(10240)
        stmt = cql.prepare(f"INSERT INTO {ks}.test (pk, c, v) VALUES (?, ?, '{val}')")
        for _ in range(10):
            await asyncio.gather(*[cql.run_async(stmt, [k, k]) for k in keys])

        await manager.server_stop_gracefully(servers[0].server_id)
        await manager.remove_node(servers[1].server_id, servers[0].server_id)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_completed_stream_plans_are_freed(manager: ScyllaClusterManager, build_mode: str):
    """
    Finished stream plans, successful or failed, must release their sessions.
    They used to stay in memory until restart, because the plan, its sessions and
    their tasks referenced each other. Reproduces SCYLLADB-7622.
    """
    cfg = {
        'rf_rack_valid_keyspaces': False,
        'tablets_mode_for_new_keyspaces': 'disabled',
        'enable_repair_based_node_ops': False,  # Force rebuild to use range_streamer
    }
    servers = await manager.servers_add(2, config=cfg)
    cql = manager.get_cql()
    logs = [await manager.server_open_log(s.server_id) for s in servers]

    async def live_objects(server) -> int:
        metrics = await manager.metrics.query(server.ip_addr, names=["scylla_memory_malloc_live_objects"])
        return int(metrics.get("scylla_memory_malloc_live_objects"))

    async def count_plans(log) -> int:
        return len(await log.grep(r"Executing streaming plan"))

    async def rebuild():
        await manager.api.rebuild_node(servers[0].ip_addr, timeout=120)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        nr_tables = 40
        await asyncio.gather(*[cql.run_async(f"CREATE TABLE {ks}.t{i} (pk int PRIMARY KEY)") for i in range(nr_tables)])

        # The tables are empty, so that new sstables don't add to the object count.
        await rebuild()
        before = [(await live_objects(s), await count_plans(log)) for s, log in zip(servers, logs)]
        # These modes don't use Seastar's allocator, so the object counts are always 0.
        # A few rebuilds are enough there for the sanitizers.
        few = build_mode in DEBUG_AND_SANITIZE_MODES
        nr_rebuilds = 1 if few else 10
        for _ in range(nr_rebuilds):
            await rebuild()
        for s, log, (objects, plans) in zip(servers, logs, before):
            new_objects, new_plans = await live_objects(s) - objects, await count_plans(log) - plans
            logger.info(f"{s}: {new_plans} successful plans, {new_objects} more live objects")
            assert new_plans > 10 * nr_rebuilds
            # A retained plan costs at least 7 objects. Apart from the plans, each
            # rebuild adds about 450 objects on the node which is rebuilt.
            allowed = 600 * nr_rebuilds if s == servers[0] else 0
            assert new_objects < 4 * new_plans + allowed

        # A failed session still has its tasks, one per table.
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.t{i} (pk) VALUES ({pk})") for i in range(nr_tables) for pk in range(10)])
        await manager.api.enable_injection(servers[0].ip_addr, "stream_mutation_fragments_rx_error", one_shot=False)

        async def failed_rebuild():
            with pytest.raises(HTTPError):
                await rebuild()

        await failed_rebuild()
        objects = await live_objects(servers[1])
        nr_failures = 3 if few else 60
        for _ in range(nr_failures):
            await failed_rebuild()
        new_objects = await live_objects(servers[1]) - objects
        logger.info(f"{servers[1]}: {nr_failures} failed plans, {new_objects} more live objects")
        # A retained failed plan costs about 185 objects.
        assert new_objects < 100 * nr_failures
        assert len(await logs[1].grep(r"Streaming plan for .* failed")) >= nr_failures
        assert not await logs[1].grep(r"Exceptional future ignored.*Stream failed")
