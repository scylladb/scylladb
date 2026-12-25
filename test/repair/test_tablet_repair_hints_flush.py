#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tablet repairs need hints and batchlog flushed on all nodes first: the time
# of the flush becomes the tablet's repair time. The topology coordinator does
# that flush once for all the tablet repairs it starts and passes the flush
# time to the replica, instead of each repair asking every node itself.

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.repair import load_tablet_repair_time, create_table_for_repair, create_table_insert_data_for_repair
from test.pylib.util import wait_for_cql_and_get_hosts, wait_for
from test.cluster.cluster_specs import EmptyCluster, RepairNodes, use_cluster
from test.cluster.util import new_test_keyspace, new_test_table

import pytest
import asyncio
import logging
import time

pytestmark = use_cluster(EmptyCluster)

logger = logging.getLogger(__name__)

# One line per flush round on the coordinator.
COORDINATOR_ROUND = r"hints_batchlog_flusher - Flushing hints and batchlog on nodes="
# One line per flush request served on behalf of the coordinator.
GLOBAL_FLUSH_SERVED = r"global flush: Finished to flush batchlog for repair_flush_hints_batchlog_request"
# One line per flush request served on behalf of a repair that flushes itself.
REPAIR_FLUSH_SERVED = r"repair\[[0-9a-f-]+\]: Finished to flush batchlog for repair_flush_hints_batchlog_request"
# One line per flush request of a repair that flushes itself.
REPAIR_FLUSH_REQUESTED = r"repair\[[0-9a-f-]+\]: Started to process repair_flush_hints_batchlog_request"
INITIATING_REPAIR = r"raft_topology - Initiating tablet repair "
FINISHED_REPAIR = r"raft_topology - Finished tablet repair "
UNFLUSHED_REPAIR = r"repair - repair\[[0-9a-f-]+\]: Finished tablet repair for table=.* without flushing hints and batchlog"
FAILED_REPAIR = r"repair for tablet .* failed: .*Flush is needed for repair .* but failed"
# One line per flush round that flushed every node.  A round that failed logs a warning, but at most one in 10 seconds.
FLUSHED_ROUND = r"hints_batchlog_flusher - Flushed hints and batchlog, flush_time="

# Long enough that no cached flush time expires during a test.
LONG_CACHE_TIME_MS = 600 * 1000


class NoFlushCacheNodes(RepairNodes):
    """No repair uses the time of a flush for another one."""
    config_options = RepairNodes.config_options | {"repair_hints_batchlog_flush_cache_time_in_ms": 0}
    cmdline_options = ["--logger-log-level", "repair=debug"]


async def count_in_logs(logs, expr):
    """Count the matches since open_logs() in each log."""
    return [len(await log.grep(expr, from_mark=mark)) for log, mark in logs]


async def open_logs(manager, servers):
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    return [(log, await log.mark()) for log in logs]


async def test_concurrent_repairs_share_one_flush(manager: ScyllaClusterManager):
    """
    Repairing many tablets at once costs one flush round: one request per node,
    however many tablets are repaired, and none of the repairs flushes itself.
    """
    nr_tablets = 8
    cmdline = ["--repair-hints-batchlog-flush-cache-time-in-ms", str(LONG_CACHE_TIME_MS)]
    servers, cql, hosts, ks, table_id = await create_table_insert_data_for_repair(manager, tablets=nr_tablets, cmdline=cmdline)
    logs = await open_logs(manager, servers)

    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", "all")

    initiated = sum(await count_in_logs(logs, INITIATING_REPAIR))
    rounds = sum(await count_in_logs(logs, COORDINATOR_ROUND))
    served = await count_in_logs(logs, GLOBAL_FLUSH_SERVED)
    self_flushes = sum(await count_in_logs(logs, REPAIR_FLUSH_SERVED))
    logger.info(f"{initiated=} {rounds=} {served=} {self_flushes=}")

    assert initiated == nr_tablets
    assert rounds == 1
    assert served == [1] * len(servers)
    assert self_flushes == 0


@use_cluster(NoFlushCacheNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("tombstone_gc_mode", ["repair", "timeout"])
async def test_user_repair_records_no_repair_time_when_flush_fails(manager: ScyllaClusterManager, tombstone_gc_mode: str):
    """
    When the coordinator cannot flush a node, it still sends the tablet
    repair, which syncs the tablet without flushing on its own. A user repair
    then finishes, instead of being retried for as long as the flush fails
    (SCYLLADB-6086), but it records no repair time: the tablet keeps the one
    it had. Once the node flushes again, the next repair records the time.
    This holds whatever the tombstone GC mode of the table: the flush time is
    the repair time also for a table which is not in repair mode.
    """
    injection = "repair_flush_hints_batchlog_handler_bm_uninitialized"
    nr_tablets = 4
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager, tablets=nr_tablets)
    await cql.run_async(f"ALTER TABLE {ks}.test WITH tombstone_gc = {{'mode': '{tombstone_gc_mode}'}}")
    logs = await open_logs(manager, servers)

    before = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    assert all(v is None for v in before.values()), f"{before=}"

    await manager.api.enable_injection(servers[2].ip_addr, injection, one_shot=False)
    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", "all")

    failed_rounds = sum(await count_in_logs(logs, COORDINATOR_ROUND)) - sum(await count_in_logs(logs, FLUSHED_ROUND))
    failed_repairs = sum(await count_in_logs(logs, FAILED_REPAIR))
    unflushed_repairs = sum(await count_in_logs(logs, UNFLUSHED_REPAIR))
    finished = sum(await count_in_logs(logs, FINISHED_REPAIR))
    self_flush_requests = sum(await count_in_logs(logs, REPAIR_FLUSH_REQUESTED))
    logger.info(f"{failed_rounds=} {failed_repairs=} {unflushed_repairs=} {finished=} {self_flush_requests=}")
    assert failed_rounds > 0
    assert failed_repairs == 0
    assert unflushed_repairs == nr_tablets
    assert finished == nr_tablets
    assert self_flush_requests == 0
    during = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    assert during == before, f"{before=} {during=}"
    await manager.api.disable_injection(servers[2].ip_addr, injection)

    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", "all")
    after = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    assert all(v is not None and v.year > 2000 for v in after.values()), f"{after=}"
    await manager.get_cql().run_async(f"DROP KEYSPACE {ks}")


@use_cluster(NoFlushCacheNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_auto_repair_fails_and_recovers_when_flush_fails(manager: ScyllaClusterManager):
    """
    An auto repair is there to advance the repair time, so unlike a user
    repair, it fails when the coordinator cannot flush a node: no repair time
    is recorded and the scheduler retries it, with the delay it applies to a
    failed repair. Once the node flushes again the retried repair completes
    and the time is recorded.
    """
    injection = "repair_flush_hints_batchlog_handler_bm_uninitialized"
    nr_tablets = 4
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager, tablets=nr_tablets)
    logs = await open_logs(manager, servers)

    await manager.api.enable_injection(servers[2].ip_addr, injection, one_shot=False)
    await cql.run_async(f"ALTER TABLE {ks}.test WITH auto_repair_enabled = true AND auto_repair_threshold_in_seconds = 1")

    async def repair_failed():
        failed_repairs = sum(await count_in_logs(logs, FAILED_REPAIR))
        return True if failed_repairs >= nr_tablets else None
    await wait_for(repair_failed, time.time() + 300)

    unflushed_repairs = sum(await count_in_logs(logs, UNFLUSHED_REPAIR))
    assert unflushed_repairs == 0
    during = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    assert all(v is None for v in during.values()), f"{during=}"
    await manager.api.disable_injection(servers[2].ip_addr, injection)

    async def all_repaired():
        times = await load_tablet_repair_time(cql, hosts[0:1], table_id)
        return True if all(v is not None for v in times.values()) else None
    await wait_for(all_repaired, time.time() + 300)
    await manager.get_cql().run_async(f"DROP KEYSPACE {ks}")


async def test_flush_for_table_without_repair_tombstone_gc(manager: ScyllaClusterManager):
    """
    A table that does not use repair mode tombstone GC is flushed for too, so
    that its tablets record the time of a real flush as their repair time, not
    the epoch, which would make them due for repair again on every round.
    """
    nr_tablets = 8
    cmdline = ["--repair-hints-batchlog-flush-cache-time-in-ms", str(LONG_CACHE_TIME_MS)]
    servers = await manager.servers_add(3, cmdline=cmdline, property_file=[{"dc": "dc1", "rack": f"r{i}"} for i in range(3)])
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    logs = await open_logs(manager, servers)

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {{'initial': {nr_tablets}}}") as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, c int", " WITH tombstone_gc = {'mode': 'timeout'}") as table:
            await asyncio.gather(*[cql.run_async(f"INSERT INTO {table} (pk, c) VALUES ({k}, {k});") for k in range(256)])

            await manager.api.tablet_repair(servers[0].ip_addr, ks, table.split(".")[1], "all")

            finished = sum(await count_in_logs(logs, FINISHED_REPAIR))
            rounds = sum(await count_in_logs(logs, COORDINATOR_ROUND))
            served = sum(await count_in_logs(logs, GLOBAL_FLUSH_SERVED))
            self_flushes = sum(await count_in_logs(logs, REPAIR_FLUSH_SERVED))
            logger.info(f"{finished=} {rounds=} {served=} {self_flushes=}")
            assert finished == nr_tablets
            assert rounds == 1
            assert served == len(servers)
            assert self_flushes == 0

            table_id = await manager.get_table_id(ks, table.split(".")[1])
            times = await load_tablet_repair_time(cql, hosts[0:1], table_id)
            assert all(v is not None and v.year > 2000 for v in times.values()), f"{times=}"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_without_peers_needs_no_flush(manager: ScyllaClusterManager):
    """
    A tablet with a single replica has no peer to repair with, so the
    coordinator does not flush for it, and its repair completes even while a
    node cannot flush.
    """
    injection = "repair_flush_hints_batchlog_handler_bm_uninitialized"
    nr_tablets = 8
    servers = await manager.servers_add(3, property_file=[{"dc": "dc1", "rack": f"r{i}"} for i in range(3)])
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    logs = await open_logs(manager, servers)

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': {nr_tablets}}}") as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, c int", " WITH tombstone_gc = {'mode': 'repair'}") as table:
            await asyncio.gather(*[cql.run_async(f"INSERT INTO {table} (pk, c) VALUES ({k}, {k});") for k in range(256)])

            await manager.api.enable_injection(servers[2].ip_addr, injection, one_shot=False)
            await manager.api.tablet_repair(servers[0].ip_addr, ks, table.split(".")[1], "all")
            await manager.api.disable_injection(servers[2].ip_addr, injection)

            finished = sum(await count_in_logs(logs, FINISHED_REPAIR))
            rounds = sum(await count_in_logs(logs, COORDINATOR_ROUND))
            logger.info(f"{finished=} {rounds=}")
            assert finished == nr_tablets
            assert rounds == 0


@use_cluster(NoFlushCacheNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_flushes_itself_for_request_without_flush_mode(manager: ScyllaClusterManager):
    """
    A request from a coordinator too old to say what to do about the flush
    makes the repair flush on all nodes itself, as every tablet repair used
    to. The injection drops the parameter on the receiving side to stand in
    for such a coordinator.
    """
    injection = "tablet_repair_ignore_flush_mode"
    nr_tablets = 4
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager, tablets=nr_tablets)
    logs = await open_logs(manager, servers)

    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, injection, one_shot=False) for s in servers])
    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", "all")
    await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, injection) for s in servers])

    finished = sum(await count_in_logs(logs, FINISHED_REPAIR))
    self_flush_requests = sum(await count_in_logs(logs, REPAIR_FLUSH_REQUESTED))
    logger.info(f"{finished=} {self_flush_requests=}")
    assert finished == nr_tablets
    # Each repair asks every node to flush, and the cache is off.
    assert self_flush_requests == nr_tablets * len(servers)
    times = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    assert all(v is not None for v in times.values()), f"{times=}"
    await manager.get_cql().run_async(f"DROP KEYSPACE {ks}")


@use_cluster(NoFlushCacheNodes)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_user_repair_which_flushes_itself_records_no_repair_time_when_flush_fails(manager: ScyllaClusterManager):
    """
    A user repair which flushes on all nodes itself, for a coordinator too
    old to do it, finishes too when the flush fails, and keeps the repair
    time the tablet had: such a coordinator records the time the repair
    returns. The injection which drops the flush parameter on the receiving
    side stands in for such a coordinator.
    """
    ignore_flush_mode = "tablet_repair_ignore_flush_mode"
    fail_flush = "repair_flush_hints_batchlog_handler_bm_uninitialized"
    nr_tablets = 4
    servers, cql, hosts, ks, table_id = await create_table_for_repair(manager, tablets=nr_tablets)
    logs = await open_logs(manager, servers)

    before = await load_tablet_repair_time(cql, hosts[0:1], table_id)

    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, ignore_flush_mode, one_shot=False) for s in servers])
    await manager.api.enable_injection(servers[2].ip_addr, fail_flush, one_shot=False)
    await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", "all")
    await manager.api.disable_injection(servers[2].ip_addr, fail_flush)
    await asyncio.gather(*[manager.api.disable_injection(s.ip_addr, ignore_flush_mode) for s in servers])

    finished = sum(await count_in_logs(logs, FINISHED_REPAIR))
    unflushed_repairs = sum(await count_in_logs(logs, UNFLUSHED_REPAIR))
    failed_repairs = sum(await count_in_logs(logs, FAILED_REPAIR))
    logger.info(f"{finished=} {unflushed_repairs=} {failed_repairs=}")
    assert finished == nr_tablets
    assert unflushed_repairs == nr_tablets
    assert failed_repairs == 0
    during = await load_tablet_repair_time(cql, hosts[0:1], table_id)
    assert during == before, f"{before=} {during=}"
    await manager.get_cql().run_async(f"DROP KEYSPACE {ks}")
