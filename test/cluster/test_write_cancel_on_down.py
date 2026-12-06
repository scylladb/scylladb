#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import logging
import time

import pytest

from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement

from test.cluster.util import new_test_keyspace
from test.pylib.scylla_cluster import ReplaceConfig
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for

logger = logging.getLogger(__name__)

FAILED_METRIC = "scylla_storage_proxy_coordinator_background_writes_failed"
INJECTION = "storage_proxy_write_response_pause"
RF3 = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"


async def background_writes_failed(manager: ScyllaClusterManager, server) -> float:
    # The metric is skipped when empty, so absent means 0.
    return (await manager.metrics.query(server.ip_addr)).get(FAILED_METRIC) or 0


async def wait_background_writes_failed_above(manager: ScyllaClusterManager, server, before: float) -> None:
    async def rose():
        # wait_for() treats any non-None result as done.
        return True if await background_writes_failed(manager, server) > before else None
    await wait_for(rose, time.time() + 60)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cl_achieved_write_cancelled_on_down(manager: ScyllaClusterManager) -> None:
    """A write which reached its CL must not block a topology change after a target goes down.

    The write response handler pins its token_metadata version until every target replies
    or the write times out, and barrier_and_drain waits for stale versions. When a target
    goes down, the handler of a write which already reached its CL is retired at once.

    Steps:
     1. Park MUTATION handling on one replica and write at CL=ONE through another node.
        The write succeeds, and its handler stays alive for the parked replica.
     2. Kill the parked replica and convict it, which runs storage_proxy::on_down().
        Wait until the coordinator counts the write as a failed background write.
     3. Replace it, and check that the replace completes well within the write timeout.

    Refs: SCYLLADB-4310, SCYLLADB-6123
    """
    write_timeout_s = 600
    config = {"write_request_timeout_in_ms": write_timeout_s * 1000}
    cmdline = ['--logger-log-level', 'debug_error_injection=debug']
    servers = await manager.servers_add(3, auto_rack_dc="dc1", config=config, cmdline=cmdline)
    coordinator, live_replica, victim = servers
    cql, hosts = await manager.get_ready_cql(servers)
    coordinator_host = next(h for h in hosts if h.address == str(coordinator.rpc_address))

    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")

        await manager.api.set_logger_level(coordinator.ip_addr, "storage_proxy", "debug")
        coordinator_log = await manager.server_open_log(coordinator.server_id)
        await manager.api.enable_injection(victim.ip_addr, INJECTION, one_shot=False)
        failed_before = await background_writes_failed(manager, coordinator)
        await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk, v) VALUES (0, 0)",
                                            consistency_level=ConsistencyLevel.ONE),
                            host=coordinator_host)
        # Without the parked mutation the wait fails: the injection is never entered.
        await manager.api.wait_for_injection_enter(victim.ip_addr, INJECTION)

        logger.info(f"Killing {victim}")
        mark = await coordinator_log.mark()
        await manager.server_stop(victim.server_id, convict=True, seen_by=[coordinator, live_replica])

        # The write timeout is far away, so only the retirement on conviction can count it.
        await coordinator_log.wait_for("Retiring write .* past its CL on node down", from_mark=mark, timeout=60)
        await wait_background_writes_failed_above(manager, coordinator, failed_before)

        replace_cfg = ReplaceConfig(replaced_id=victim.server_id, reuse_ip_addr=False, use_host_id=True)
        start = time.monotonic()
        replace_task = asyncio.create_task(
            manager.server_add(replace_cfg=replace_cfg, property_file=victim.property_file(), config=config))
        try:
            # Well below the write timeout, with room for debug mode.
            await asyncio.wait_for(replace_task, timeout=write_timeout_s / 2)
        except asyncio.TimeoutError:
            # Kill everything so teardown doesn't wait for the pinned handler.
            for s in await manager.all_servers() + await manager.starting_servers():
                await manager.server_stop(s.server_id, convict=False)
            pytest.fail("Replace stalled: a write past its CL pinned a stale token_metadata version")
        logger.info(f"Replace took {time.monotonic() - start:.1f}s")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cl_achieved_write_retired_after_last_live_target_responds(manager: ScyllaClusterManager) -> None:
    """A write past its CL is retired when the last live target responds and only dead ones remain.

    The coordinator applies the write locally, which satisfies CL=ONE. Its replicas B and C
    are both parked. When B dies, C is still alive, so the handler must be kept. Once C
    replies, only the dead B remains and the handler is retired without waiting for the
    write timeout.

    Refs: SCYLLADB-4310, SCYLLADB-6123
    """
    config = {"write_request_timeout_in_ms": 600 * 1000}
    cmdline = ['--logger-log-level', 'debug_error_injection=debug']
    servers = await manager.servers_add(3, auto_rack_dc="dc1", config=config, cmdline=cmdline)
    coordinator, dying, survivor = servers
    cql, hosts = await manager.get_ready_cql(servers)
    coordinator_host = next(h for h in hosts if h.address == str(coordinator.rpc_address))

    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")

        await manager.api.set_logger_level(coordinator.ip_addr, "storage_service", "debug")
        await manager.api.set_logger_level(coordinator.ip_addr, "storage_proxy", "debug")
        coordinator_log = await manager.server_open_log(coordinator.server_id)
        failed_before = await background_writes_failed(manager, coordinator)
        for s in (dying, survivor):
            await manager.api.enable_injection(s.ip_addr, INJECTION, one_shot=False)
        await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk, v) VALUES (0, 0)",
                                            consistency_level=ConsistencyLevel.ONE),
                            host=coordinator_host)
        for s in (dying, survivor):
            await manager.api.wait_for_injection_enter(s.ip_addr, INJECTION)

        mark = await coordinator_log.mark()
        await manager.server_stop(dying.server_id, convict=True, seen_by=[coordinator, survivor])
        await coordinator_log.wait_for("Notify node .* has been down", from_mark=mark, timeout=60)
        assert await background_writes_failed(manager, coordinator) == failed_before, \
            "write was retired while a live target was still pending"
        assert not await coordinator_log.grep("Retiring write .* past its CL on node down", from_mark=mark), \
            "write was retired on node down while a live target was still pending"

        # C replies: the handler is left with the dead B only.
        await manager.api.message_injection(survivor.ip_addr, INJECTION)
        await manager.api.disable_injection(survivor.ip_addr, INJECTION)

        await coordinator_log.wait_for("Retiring write .* past its CL after a response", from_mark=mark, timeout=60)
        await wait_background_writes_failed_above(manager, coordinator, failed_before)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cl_achieved_write_kept_when_target_only_disables_cql(manager: ScyllaClusterManager) -> None:
    """A live replica which only stops CQL is not dead: its pending write must not be retired.

    storage_proxy::on_down() also runs for a CQL-down notification. Retiring the handler
    then would hint a replica which is still alive and count the write as failed.

    Refs: SCYLLADB-4310, SCYLLADB-6123
    """
    config = {"write_request_timeout_in_ms": 300 * 1000}
    cmdline = ['--logger-log-level', 'debug_error_injection=debug']
    servers = await manager.servers_add(3, auto_rack_dc="dc1", config=config, cmdline=cmdline)
    coordinator, parked, _ = servers
    cql, hosts = await manager.get_ready_cql(servers)
    coordinator_host = next(h for h in hosts if h.address == str(coordinator.rpc_address))

    async with new_test_keyspace(manager, RF3) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")

        failed_before = await background_writes_failed(manager, coordinator)
        await manager.api.set_logger_level(coordinator.ip_addr, "storage_service", "debug")
        coordinator_log = await manager.server_open_log(coordinator.server_id)
        await manager.api.enable_injection(parked.ip_addr, INJECTION, one_shot=False)
        await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk, v) VALUES (0, 0)",
                                            consistency_level=ConsistencyLevel.ONE),
                            host=coordinator_host)
        await manager.api.wait_for_injection_enter(parked.ip_addr, INJECTION)

        # Gossip alive, CQL down: the coordinator gets on_down() for the parked replica.
        mark = await coordinator_log.mark()
        await manager.api.client.delete("/storage_service/native_transport", host=parked.ip_addr)
        # Logged after notify_down ran storage_proxy::on_down() on all shards.
        await coordinator_log.wait_for("Notify node .* has been down", from_mark=mark, timeout=60)

        failed_after = await background_writes_failed(manager, coordinator)
        await manager.api.message_injection(parked.ip_addr, INJECTION)
        await manager.api.disable_injection(parked.ip_addr, INJECTION)
        assert failed_after == failed_before, "write was retired for a replica which is only CQL-down"
