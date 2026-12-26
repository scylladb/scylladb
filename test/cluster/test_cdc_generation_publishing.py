#
# Copyright (C) 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.internal_types import ServerInfo
from test.pylib.rest_client import HTTPError, inject_error
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts
from test.cluster.util import get_coordinator_host

from cassandra.cluster import ConsistencyLevel # type: ignore # pylint: disable=no-name-in-module
from cassandra.query import SimpleStatement # type: ignore # pylint: disable=no-name-in-module

import asyncio
import pytest
import logging
import time
from datetime import datetime
from typing import Optional


logger = logging.getLogger(__name__)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cdc_generations_are_published(request, manager: ScyllaClusterManager):
    """Test that the CDC generation publisher eventually publishes committed CDC generations in the correct order."""
    query_gen_timestamps = SimpleStatement(
        "select time from system_distributed.cdc_generation_timestamps where key = 'timestamps'",
        consistency_level = ConsistencyLevel.ONE)

    servers = list[ServerInfo]()
    gen_timestamps = set[datetime]()

    async def new_gen_appeared() -> Optional[set[datetime]]:
        cql = manager.get_cql()
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        new_gen_timestamps = {r.time for r in await cql.run_async(query_gen_timestamps)}
        assert len(gen_timestamps) + 1 >= len(new_gen_timestamps)
        if gen_timestamps < new_gen_timestamps:
            gen_timestamps_diff = new_gen_timestamps.difference(gen_timestamps)
            # Check that we didn't lose any CDC generation.
            assert len(gen_timestamps_diff) == 1
            # Check that the new timestamp is not lower than the previous ones.
            new_timestamp = next(iter(gen_timestamps_diff))
            assert new_timestamp == max(new_gen_timestamps)
            return new_gen_timestamps
        return None

    logger.info("Bootstrapping first node")
    servers = [await manager.server_add()]
    gen_timestamps = await wait_for(new_gen_appeared, time.time() + 60)
    logger.info(f"Timestamps after bootstrapping first node: {gen_timestamps}")

    logger.info("Bootstrapping second node")
    servers += [await manager.server_add()]
    gen_timestamps = await wait_for(new_gen_appeared, time.time() + 60)
    logger.info(f"Timestamps after bootstrapping second node: {gen_timestamps}")

    logger.info("Bootstrapping third node")
    servers += [await manager.server_add()]
    gen_timestamps = await wait_for(new_gen_appeared, time.time() + 60)
    logger.info(f"Timestamps after bootstrapping third node: {gen_timestamps}")

    logger.info(f"Stopping node {servers[0]}")
    await manager.server_stop_gracefully(servers[0].server_id)
    logger.info(f"Removing node {servers[0]} using {servers[1]}")
    await manager.remove_node(servers[1].server_id, servers[0].server_id)
    servers = servers[1:]
    # Performing multiple cdc_streams_check_and_repair requests concurrently after removing a node should result
    # in creating exactly one CDC generation, because cdc_streams_check_and_repair doesn't create a new generation
    # if the current one is optimal.
    await asyncio.gather(*[manager.api.client.post("/storage_service/cdc_streams_check_and_repair", servers[i % 2].ip_addr)
                          for i in range(10)])
    gen_timestamps = await wait_for(new_gen_appeared, time.time() + 60)
    logger.info(f"Timestamps after check_and_repair: {gen_timestamps}")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_multiple_unpublished_cdc_generations(request, manager: ScyllaClusterManager):
    """Test that the CDC generation publisher works correctly when there is more than one unpublished CDC generation."""
    query_gen_timestamps = SimpleStatement(
        "select time from system_distributed.cdc_generation_timestamps where key = 'timestamps'",
        consistency_level = ConsistencyLevel.ALL)

    logger.info("Bootstrapping first node")
    servers = [await manager.server_add()]

    async with inject_error(manager.api, servers[0].ip_addr, "cdc_generation_publisher_fiber") as handler:
        # This injection delays publishing CDC generations committed after bootstrapping the following nodes.
        # After all 3 nodes bootstrap, there should be 3 or 4 unpublished CDC generations (4 if publishing the first
        # CDC generation hasn't started before injecting an error).
        logger.info("Bootstrapping other nodes")
        servers += await manager.servers_add(3)

        cql = manager.get_cql()
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        gen_timestamps = set[datetime]()

        async def new_gen_appeared() -> Optional[set[datetime]]:
            new_gen_timestamps = {r.time for r in await cql.run_async(query_gen_timestamps)}
            assert gen_timestamps <= new_gen_timestamps
            if gen_timestamps < new_gen_timestamps:
                # Check that we didn't lose any CDC generations.
                assert not gen_timestamps.difference(new_gen_timestamps)
                # Check that all new timestamps are not lower than the previous ones.
                gen_timestamps_diff = new_gen_timestamps.difference(gen_timestamps)
                for new_timestamp in gen_timestamps_diff:
                    assert not gen_timestamps or new_timestamp >= max(gen_timestamps)
                return new_gen_timestamps
            return None

        # Check that all 4 CDC generations are eventually published in the correct order.
        for _ in range(4):
            await handler.message()
        while len(gen_timestamps) < 4:
            # We prefer to detect CDC generation publications one-by-one, because it increases our chances of catching
            # potential bugs like incorrect order of publications. Therefore, we use very short period - 0.01 s.
            gen_timestamps = await wait_for(new_gen_appeared, time.time() + 60, 0.01)

        assert len(gen_timestamps) == 4


@pytest.mark.parametrize("request_queue_enabled", [True, False])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_check_and_repair_with_failed_barrier(manager: ScyllaClusterManager, request_queue_enabled: bool) -> None:
    """If the barrier before committing the new generation fails, cdc_streams_check_and_repair must fail
       and a later one must succeed. The failure used to crash the topology coordinator (SCYLLADB-7742).
       Without TOPOLOGY_GLOBAL_REQUEST_QUEUE, the request has no ID and used to hang (SCYLLADB-7613)."""
    suppress = [] if request_queue_enabled else [{'name': 'suppress_features', 'value': 'TOPOLOGY_GLOBAL_REQUEST_QUEUE'}]
    servers = [await manager.server_add(config={'error_injections_at_startup': suppress}) for _ in range(3)]
    cql = manager.get_cql()

    async def check_and_repair(server: ServerInfo) -> None:
        await manager.api.client.post("/storage_service/cdc_streams_check_and_repair", server.ip_addr, timeout=60)

    async def get_generations() -> set:
        rows = await cql.run_async("SELECT DISTINCT committed_cdc_generations AS gens FROM system.topology WHERE key = 'topology'")
        return set(rows[0].gens)

    # Makes the last CDC generation not match the token ring.
    await manager.decommission_node(servers.pop().server_id)
    generations = await get_generations()

    # The coordinator doesn't send the barrier to itself, and it may change.
    for s in servers:
        await manager.api.enable_injection(s.ip_addr, 'raft_topology_barrier_fail', one_shot=False)
    with pytest.raises(HTTPError, match="Check and repair cdc stream failed"):
        await check_and_repair(servers[0])
    for s in servers:
        await manager.api.disable_injection(s.ip_addr, 'raft_topology_barrier_fail')
    assert await get_generations() == generations

    # Concurrent requests are coalesced into one new generation.
    await asyncio.gather(*[check_and_repair(servers[i % 2]) for i in range(4)])
    assert len(await get_generations() - generations) == 1


@pytest.mark.parametrize("clean_obsolete", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_publishing_during_commit_barrier(manager: ScyllaClusterManager, clean_obsolete: bool) -> None:
    """If the publisher publishes the previous CDC generation, and possibly removes the obsolete ones, during
       the barrier that precedes the commit of a new generation, the new one must not be lost (SCYLLADB-7743)."""
    # A long leeway keeps the publisher from finding obsolete generations by itself.
    config = {} if clean_obsolete else {'error_injections_at_startup': ['increase_cdc_generation_leeway']}
    servers = [await manager.server_add(config=config) for _ in range(2)]
    coordinator = await get_coordinator_host(manager)
    other = next(s for s in servers if s.server_id != coordinator.server_id)
    log = await manager.server_open_log(coordinator.server_id)
    other_log = await manager.server_open_log(other.server_id)
    cql = manager.get_cql()
    [host] = await wait_for_cql_and_get_hosts(cql, [coordinator], time.time() + 60)
    pause_barrier = "raft_topology_cmd_handler_pause_before_read_barrier"

    async def get_generations(column: str) -> set:
        rows = await cql.run_async(f"SELECT DISTINCT {column} AS gens FROM system.topology WHERE key = 'topology'", host=host)
        return set(rows[0].gens or [])

    async def all_published() -> Optional[bool]:
        return not await get_generations("unpublished_cdc_generations") or None

    await wait_for(all_published, time.time() + 60)
    if clean_obsolete:
        await manager.api.enable_injection(coordinator.ip_addr, "clean_obsolete_cdc_generations_change_ts_ub", one_shot=False)

    async with inject_error(manager.api, coordinator.ip_addr, "cdc_generation_publisher_fiber") as publisher:
        # The generation of the third node stays unpublished, and doesn't match the token ring after the decommission.
        server = await manager.server_add()
        await manager.decommission_node(server.server_id)
        assert len(await get_generations("unpublished_cdc_generations")) == 1
        generations = await get_generations("committed_cdc_generations")

        async with inject_error(manager.api, other.ip_addr, pause_barrier) as barrier:
            other_mark = await other_log.mark()
            repair = asyncio.create_task(manager.api.client.post(
                "/storage_service/cdc_streams_check_and_repair", coordinator.ip_addr, timeout=60))
            await other_log.wait_for(f"{pause_barrier}: waiting for message", from_mark=other_mark, timeout=60)

            mark = await log.mark()
            await publisher.message()
            await log.wait_for("updating topology state: published CDC generation", from_mark=mark, timeout=60)
            await wait_for(all_published, time.time() + 60)
            await barrier.message()
            await repair

    new_generations = await get_generations("committed_cdc_generations") - generations
    assert len(new_generations) == 1
    await wait_for(all_published, time.time() + 60)
    published = await cql.run_async(SimpleStatement(
        "SELECT time FROM system_distributed.cdc_generation_timestamps WHERE key = 'timestamps'", consistency_level=ConsistencyLevel.QUORUM))
    assert new_generations.pop()[0] in {r.time for r in published}
