#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import time

import pytest

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_tablet_replica
from test.pylib.util import wait_for
from test.cluster.util import create_new_test_keyspace

pytestmark = pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')


async def start_stuck_migration(manager: ScyllaClusterManager):
    """Two nodes, one RF=1 tablet moving between them, its stream blocked on the destination."""
    servers = await manager.servers_add(1)
    cql = manager.get_cql()
    # The second node takes ranges of this vnode keyspace from the first, so there is a node to clean.
    await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}")
    servers += await manager.servers_add(1)
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    await manager.disable_tablet_balancing()
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}")
    await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
    await cql.run_async(f"INSERT INTO {ks}.t (pk, v) VALUES (1, 1)")
    # The injection sits in the sstable stream loop, so there must be an sstable to stream.
    for s in servers:
        await manager.api.keyspace_flush(s.ip_addr, ks)

    src_host, src_shard = await get_tablet_replica(manager, servers[0], ks, "t", 0)
    dst = servers[1] if src_host == host_ids[0] else servers[0]
    await manager.api.enable_injection(dst.ip_addr, "stream_mutation_fragments", one_shot=True)
    migration = asyncio.create_task(
        manager.api.move_tablet(servers[0].ip_addr, ks, "t", src_host, src_shard, await manager.get_host_id(dst.server_id), 0, 0))
    await manager.api.wait_for_injection_enter(dst.ip_addr, "stream_mutation_fragments", deadline=time.time() + 60)
    await wait_for(lambda: migration_stage(cql, ks), time.time() + 60)
    return servers, ks, dst, migration


async def migration_stage(cql, ks):
    rows = await cql.run_async(f"SELECT stage FROM system.tablets WHERE keyspace_name = '{ks}' ALLOW FILTERING")
    stages = {r.stage for r in rows}
    return stages == {"streaming"} or None


async def finish_migration(manager: ScyllaClusterManager, dst, migration):
    await manager.api.message_injection(dst.ip_addr, "stream_mutation_fragments")
    await migration


async def request_queued(cql, request_type):
    rows = await cql.run_async("SELECT request_type, done FROM system.topology_requests")
    return any(r.request_type == request_type and not r.done for r in rows) or None


async def test_cluster_cleanup_does_not_wait_for_tablet_migration(manager: ScyllaClusterManager):
    """Vnodes cleanup doesn't depend on tablets, so an in-flight tablet stream mustn't hold it up."""
    servers, ks, dst, migration = await start_stuck_migration(manager)
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]

    await asyncio.wait_for(manager.api.cleanup_all(servers[0].ip_addr), timeout=60)
    assert await migration_stage(manager.get_cql(), ks), "the tablet migration should still be streaming"

    # Make sure the cleanup did real work next to the stream: a barrier, and nodes to clean.
    barriers, started = [], []
    for log, mark in zip(logs, marks):
        barriers += await log.grep(r"vnodes cleanup by global request .*: running global_token_metadata_barrier", from_mark=mark)
        started += await log.grep(r"vnodes cleanup by global request .* started, nodes to cleanup (\d+)", from_mark=mark)
    assert barriers
    assert started and int(started[0][1].group(1)) > 0

    await finish_migration(manager, dst, migration)


async def test_truncate_still_waits_for_tablet_migration(manager: ScyllaClusterManager):
    """A TRUNCATE issued after a mid-migration cleanup still waits for the migration (cf. SCYLLADB-6621)."""
    servers, ks, dst, migration = await start_stuck_migration(manager)
    cql = manager.get_cql()

    await asyncio.wait_for(manager.api.cleanup_all(servers[0].ip_addr), timeout=60)
    truncate = asyncio.ensure_future(cql.run_async(f"TRUNCATE TABLE {ks}.t USING TIMEOUT 300s", timeout=300))
    await wait_for(lambda: request_queued(cql, "truncate_table"), time.time() + 60)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(asyncio.shield(truncate), timeout=5)
    assert await migration_stage(cql, ks)

    await finish_migration(manager, dst, migration)
    await truncate
    assert not await cql.run_async(f"SELECT * FROM {ks}.t")


async def test_cluster_cleanup_keeps_its_place_in_the_queue(manager: ScyllaClusterManager):
    """A cleanup queued behind a request that waits for the migration waits too."""
    servers, ks, dst, migration = await start_stuck_migration(manager)
    cql = manager.get_cql()

    truncate = asyncio.ensure_future(cql.run_async(f"TRUNCATE TABLE {ks}.t USING TIMEOUT 300s", timeout=300))
    await wait_for(lambda: request_queued(cql, "truncate_table"), time.time() + 60)
    cleanup = asyncio.create_task(manager.api.cleanup_all(servers[0].ip_addr))
    await wait_for(lambda: request_queued(cql, "cleanup"), time.time() + 60)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(asyncio.shield(cleanup), timeout=5)
    assert await migration_stage(cql, ks)

    await finish_migration(manager, dst, migration)
    await truncate
    await cleanup
