#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import contextlib
import logging
import os
import pathlib
import psutil
import pytest
import shutil
import time
import uuid
from cassandra import OperationTimedOut, WriteTimeout
from cassandra.cluster import ConsistencyLevel
from cassandra.query import SimpleStatement
from contextlib import asynccontextmanager
from typing import Callable

from test.cluster.util import get_topology_coordinator, new_test_keyspace, new_test_table, reconnect_driver
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_tablet_count
from test.pylib.util import Host, gather_safely, wait_for_cql_and_get_hosts
from test.cluster.storage.conftest import space_limited_servers

logger = logging.getLogger(__name__)


def write_generator(table, size_in_kb: int):
    for idx in range(size_in_kb):
        yield f"INSERT INTO {table} (pk, t) VALUES ({idx}, '{'x' * 1020}')"


# Number of INSERTs write_rows() keeps in flight. These tests run against nodes
# whose data directory is a small volume, and in debug mode the nodes
# are slow to begin with. Submitting a whole bulk load at once leaves thousands
# of statements queued behind a single busy shard; once one of them stays
# unanswered for longer than write_request_timeout_in_ms, the load fails with a
# WriteTimeout that says nothing about the behaviour under test.
WRITE_CONCURRENCY = 64

# A timeout during a bulk load means the node was too slow, not that
# out-of-space prevention misbehaved. The statements are plain idempotent
# INSERTs, so retrying them is harmless.
WRITE_ATTEMPTS = 3


async def write_rows(cql, table, size_in_kb: int) -> None:
    """Write size_in_kb rows of ~1KB each into table, keeping at most
    WRITE_CONCURRENCY statements in flight and retrying the timed out ones.

    The amount of data written is what pushes these tests over the disk
    utilization thresholds, so it must not be reduced; only the rate at which
    it is submitted is capped.
    """
    sem = asyncio.Semaphore(WRITE_CONCURRENCY)

    async def write(query: str) -> None:
        async with sem:
            for attempt in range(1, WRITE_ATTEMPTS + 1):
                try:
                    await cql.run_async(query)
                    return
                except (WriteTimeout, OperationTimedOut) as exc:
                    if attempt == WRITE_ATTEMPTS:
                        raise
                    logger.warning(f"Bulk load statement timed out (attempt {attempt}/{WRITE_ATTEMPTS}), retrying: {exc}")

    # gather_safely waits for every statement even when one of them fails, so a
    # failed load leaves no writes running against a table that is about to be
    # dropped.
    await gather_safely(*[write(query) for query in write_generator(table, size_in_kb)])


class random_content_file:
    def __init__(self, path: str, size_in_bytes: int):
        path = pathlib.Path(path)
        self.filename = path if path.is_file() else path / str(uuid.uuid4())
        self.size = size_in_bytes if size_in_bytes > 0 else 0

    def __enter__(self):
        with open(self.filename, 'wb') as fh:
            fh.write(os.urandom(self.size))

    def __exit__(self, exc_type, exc_value, exc_traceback):
        os.unlink(self.filename)


@asynccontextmanager
async def fill_to_critical_level(log, workdir: str, mark: int):
    """Fill the node's volume with a file up to DISK_FILL_TARGET_RATIO, and wait
    until the node reports the critical disk utilization level. Yields the log
    mark after that report, and removes the file on exit.

    Until the node reports the level, the volume is topped up again, because
    the node can free space by itself after the test measured it. For example,
    a keyspace flush closes the active schema commitlog segment, and a second or
    two later, after the system tables are flushed, the segment is deleted. It
    holds about 2M, 10% of a 20M volume, so when it was deleted after a single
    measurement, the volume ended up below the level and the node never
    reported it (SCYLLADB-6659).
    """
    path = pathlib.Path(workdir) / str(uuid.uuid4())

    async def top_up():
        while True:
            disk_info = psutil.disk_usage(workdir)
            missing = int(disk_info.total * DISK_FILL_TARGET_RATIO) - disk_info.used
            if missing > 0:
                logger.info(f'Adding {missing} bytes to {path}: {disk_info.used} of {disk_info.total} bytes used')
                with open(path, 'ab') as f:
                    f.write(os.urandom(missing))
            await asyncio.sleep(0.1)

    try:
        top_up_task = asyncio.create_task(top_up())
        try:
            mark, _ = await log.wait_for('Reached the critical disk utilization level', from_mark=mark)
        finally:
            top_up_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await top_up_task
        yield mark
    finally:
        path.unlink(missing_ok=True)


async def validate_data_existence(cql, successful_hosts: list[Host], failed_hosts: list[Host], cf: str, pk: int) -> None:
    """Validate data existence on specific hosts using MUTATION_FRAGMENTS to ensure truly local reads."""
    stmt = SimpleStatement(f"SELECT * from MUTATION_FRAGMENTS({cf}) where pk = {pk};", consistency_level=ConsistencyLevel.ONE)
    for host in successful_hosts:
        res = await cql.run_async(stmt, host=host)
        assert res, f"Data not found on {host}"
    for host in failed_hosts:
        res = await cql.run_async(stmt, host=host)
        assert not res, f"Data found on {host} but it shouldn't be there"


CRITICAL_DISK_UTILIZATION_LEVEL = 0.5
# Target disk fill ratio used in tests to push the node above the critical
# utilization level. The margin above the level must be larger than what a
# node frees by itself, e.g. its commitlog segments when it restarts (about 4%
# of a 20M volume), or the node drops back below the level while the test
# expects it to stay above.
DISK_FILL_TARGET_RATIO = 1.2 * CRITICAL_DISK_UTILIZATION_LEVEL

# The tests keep the system keyspaces on vnodes. On tablets, their RF changes and
# tablet movement add group 0 commands, and a node of a new cluster holds about
# 2.7M more (schema commitlog segment, system.raft), 13% of a 20M volume. Then the
# node can reach the critical level by the test's writes alone, and a restart,
# which frees the schema commitlog segment, drops a filled volume below the level
# (about 12% freed, more than the margin of DISK_FILL_TARGET_RATIO).
system_keyspaces_on_vnodes = {'tablets_mode_for_new_keyspaces': 'disabled'}

# Since we create 20M volumes, we need to reduce the commitlog segment size
# otherwise we hit out of space.
global_cmdline = ["--disk-space-monitor-normal-polling-interval-in-seconds", "1",
                  "--critical-disk-utilization-level", f"{CRITICAL_DISK_UTILIZATION_LEVEL}",
                  "--commitlog-segment-size-in-mb", "2",
                  "--schema-commitlog-segment-size-in-mb", "4",
                  "--tablet-load-stats-refresh-interval-in-seconds", "1",
                  # Startup produces a handful of stalls which otherwise exhaust the default
                  # budget of 5 reports/minute, so a later stall is logged as a bare
                  # "Rate-limit: suppressed N backtraces" line with no backtrace (SCYLLADB-3850).
                  "--blocked-reactor-reports-per-minute", "60",
                  ]


async def test_user_writes_rejection(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    async with space_limited_servers(manager, volumes_factory, ["20M"]*3, cmdline=global_cmdline, config=system_keyspaces_on_vnodes) as servers:
        cql, hosts = await manager.get_ready_cql(servers)

        workdir = await manager.server_get_workdir(servers[0].server_id)
        log = await manager.server_open_log(servers[0].server_id)
        mark = await log.mark()

        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 1}") as ks:
            for server in servers:
                await manager.api.disable_autocompaction(server.ip_addr, ks)

            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text", " WITH speculative_retry = 'NONE'") as cf:
                wgen = write_generator(cf, 3)

                logger.info("Create a big file on the target node to reach critical disk utilization level")
                async with fill_to_critical_level(log, workdir, mark) as mark:
                    for _ in range(2):
                        mark, _ = await log.wait_for("database - Set critical disk utilization mode: true", from_mark=mark)

                    logger.info("Write data and verify it did not reach the target node")
                    await cql.run_async(SimpleStatement(next(wgen), consistency_level=ConsistencyLevel.QUORUM))
                    await validate_data_existence(cql, hosts[1:], [hosts[0]], cf, 0)

                    logger.info("Restart the node")
                    mark = await log.mark()
                    await manager.server_restart(servers[0].server_id)
                    mark, _ = await log.wait_for("Reached the critical disk utilization level", from_mark=mark)
                    cql = await reconnect_driver(manager)
                    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
                    for _ in range(2):
                        mark, _ = await log.wait_for("database - Set critical disk utilization mode: true", from_mark=mark)

                    time.sleep(1) # Let the cluster run for a sec to grep for potential errors
                    assert await log.grep("database - Set critical disk utilization mode: false", from_mark=mark) == []

                    logger.info("Write more data and verify it did not reach the target node")
                    await cql.run_async(SimpleStatement(next(wgen), consistency_level=ConsistencyLevel.QUORUM))
                    await validate_data_existence(cql, hosts[1:], [hosts[0]], cf, 1)

                logger.info("With blob file removed, wait for DB to drop below the critical disk utilization level")
                mark, _ = await log.wait_for("Dropped below the critical disk utilization level", from_mark=mark)
                for _ in range(2):
                    mark, _ = await log.wait_for("database - Set critical disk utilization mode: false", from_mark=mark)

                logger.info("Write more data and expect it to succeed")
                await cql.run_async(SimpleStatement(next(wgen), consistency_level=ConsistencyLevel.ALL))


async def test_autotoggle_compaction(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    cmdline = [*global_cmdline,
               "--logger-log-level", "compaction=debug"]
    async with space_limited_servers(manager, volumes_factory, ["20M"]*3, cmdline=cmdline, config=system_keyspaces_on_vnodes) as servers:
        cql, _ = await manager.get_ready_cql(servers)

        workdir = await manager.server_get_workdir(servers[0].server_id)
        log = await manager.server_open_log(servers[0].server_id)
        mark = await log.mark()

        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 1}") as ks:
            for server in servers:
                await manager.api.disable_autocompaction(server.ip_addr, ks)

            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text") as cf:
                table = cf.split('.')[-1]

                for _ in range(3):
                    await write_rows(cql, cf, 10)
                    await manager.api.flush_keyspace(servers[0].ip_addr, ks)

                logger.info("Create a big file on the target node to reach critical disk utilization level")
                async with fill_to_critical_level(log, workdir, mark) as mark:
                    for _ in range(2):
                        mark, _ = await log.wait_for("compaction_manager - Drained", from_mark=mark)

                    logger.info("Restart the node")
                    mark = await log.mark()
                    await manager.server_restart(servers[0].server_id)
                    await reconnect_driver(manager)
                    mark, _ = await log.wait_for("Reached the critical disk utilization level", from_mark=mark)
                    for _ in range(2):
                        mark, _ = await log.wait_for("compaction_manager - Drained", from_mark=mark)

                logger.info("With blob file removed, wait for DB to drop below the critical disk utilization level")
                mark, _ = await log.wait_for("Dropped below the critical disk utilization level", from_mark=mark)
                for _ in range(2):
                    mark, _ = await log.wait_for("compaction_manager - Enabled", from_mark=mark)

                await manager.api.keyspace_compaction(servers[0].ip_addr, ks)
                await log.wait_for(rf"Major {ks}\.{table} .* Compacted .* sstables to .*", from_mark=mark)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_critical_utilization_during_decommission(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    """
    Test that decommission fails when the target node reaches critical disk utilization level during streaming.

    Scenario:
      - Create a 2-node cluster with limited disk space.
      - Create and populate a test table.
      - Trap migrations before they start streaming
      - Start decommissioning one node.
      - During streaming, create a large file on the target node to push it over the critical disk utilization level.
      - Unblock streaming
      - Verify that the decommission operation fails.
    """
    cmdline = [*global_cmdline,
               "--logger-log-level", "load_balancer=debug",
               "--logger-log-level", "debug_error_injection=debug"
               ]
    async with space_limited_servers(manager, volumes_factory, ["20M"]*2, cmdline=cmdline,
                                     property_file=[{"dc": "dc1", "rack": "r1"}]*2, config=system_keyspaces_on_vnodes) as servers:
        cql, _ = await manager.get_ready_cql(servers)

        workdir = await manager.server_get_workdir(servers[0].server_id)
        log = await manager.server_open_log(servers[0].server_id)

        async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['{servers[1].rack}'] }}"
                                              " AND tablets = {'initial': 8}") as ks:

            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text") as cf:
                await write_rows(cql, cf, 10)

                # We want to trap only migrations which happened during decommission
                await manager.api.quiesce_topology(servers[0].ip_addr)

                await manager.api.enable_injection(servers[0].ip_addr, "stream_tablet_wait", one_shot=False)
                mark = await log.mark()

                decomm_task = asyncio.create_task(manager.decommission_node(servers[1].server_id))
                mark, _ = await log.wait_for("Will set .* stage to streaming", from_mark=mark)

                logger.info("Create a big file on the target node to reach critical disk utilization level")
                async with fill_to_critical_level(log, workdir, mark) as mark:
                    mark, _ = await log.wait_for("Refreshing table load stats", from_mark=mark)
                    mark, _ = await log.wait_for("Refreshed table load stats", from_mark=mark)

                    await manager.api.disable_injection(servers[0].ip_addr, "stream_tablet_wait")

                    with pytest.raises(Exception, match="Decommission failed.*critical disk utilization"):
                        await decomm_task



@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_reject_split_compaction(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    async with space_limited_servers(manager, volumes_factory, ["20M"]*3, cmdline=global_cmdline, config=system_keyspaces_on_vnodes) as servers:
        cql, _ = await manager.get_ready_cql(servers)

        workdir = await manager.server_get_workdir(servers[0].server_id)
        log = await manager.server_open_log(servers[0].server_id)
        mark = await log.mark()

        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 1}") as ks:
            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text") as cf:
                for _ in range(30):
                    await write_rows(cql, cf, 100)
                await manager.api.flush_keyspace(servers[0].ip_addr, ks)

                logger.info("Trigger split compaction")
                await manager.api.enable_injection(servers[0].ip_addr, "split_sstable_rewrite", one_shot=False)
                cql.execute_async(f"ALTER KEYSPACE {ks} WITH tablets = {{'initial': 32}}")

                await manager.api.wait_for_injection_enter(servers[0].ip_addr, "split_sstable_rewrite",
                                                           deadline=time.time() + 600.0)

                logger.info("Create a big file on the target node to reach critical disk utilization level")
                async with fill_to_critical_level(log, workdir, mark) as mark:
                    await log.wait_for(f"Split task .* for table {cf} .* stopped, reason: Compaction for {cf} was stopped due to: drain", from_mark=mark)


async def test_split_compaction_not_triggered(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    cmd = [*global_cmdline,
           "--logger-log-level", "compaction=debug"]
    async with space_limited_servers(manager, volumes_factory, ["20M"]*3, cmdline=cmd, config=system_keyspaces_on_vnodes) as servers:
        cql, _ = await manager.get_ready_cql(servers)

        workdir = await manager.server_get_workdir(servers[0].server_id)
        s1_log = await manager.server_open_log(servers[0].server_id)
        s1_mark = await s1_log.mark()

        s2_log = await manager.server_open_log(servers[1].server_id)

        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 1}") as ks:
            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text") as cf:
                for _ in range(30):
                    await write_rows(cql, cf, 100)
                await manager.api.flush_keyspace(servers[0].ip_addr, ks)

                logger.info("Create a big file on the target node to reach critical disk utilization level")
                async with fill_to_critical_level(s1_log, workdir, s1_mark) as s1_mark:
                    for _ in range(2):
                        s1_mark, _ = await s1_log.wait_for("compaction_manager - Drained", from_mark=s1_mark)

                    logger.info("Trigger split compaction")
                    s2_mark = await s2_log.mark()
                    cql.execute_async(f"ALTER KEYSPACE {ks} WITH tablets = {{'initial': 32}}")

                    await s2_log.wait_for(f"compaction.*Split {cf}", from_mark=s2_mark)
                    assert await s1_log.grep(f"compaction.*Split {cf}", from_mark=s1_mark) == []


async def test_tablet_repair(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    async with space_limited_servers(manager, volumes_factory, ["20M"]*3, cmdline=global_cmdline, config=system_keyspaces_on_vnodes) as servers:
        cql, _ = await manager.get_ready_cql(servers)

        workdir = await manager.server_get_workdir(servers[0].server_id)
        log = await manager.server_open_log(servers[0].server_id)
        host = await manager.get_host_id(servers[0].server_id)
        mark = await log.mark()

        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 4}") as ks:
            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text") as cf:
                table = cf.split('.')[-1]

                for _ in range(2):
                    await write_rows(cql, cf, 100)
                    await manager.api.flush_keyspace(servers[0].ip_addr, ks)
                await manager.server_stop_gracefully(servers[0].server_id)
                await manager.server_wipe_sstables(servers[0].server_id, ks, table)
                await manager.server_start(servers[0].server_id)
                cql = await reconnect_driver(manager)
                await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

                logger.info("Create a big file on the target node to reach critical disk utilization level")
                async with fill_to_critical_level(log, workdir, mark) as mark:
                    for _ in range(2):
                        mark, _ = await log.wait_for("repair - Drained", from_mark=mark)

                    coord = await get_topology_coordinator(manager)
                    coord_serv = await manager.find_server_by_host_id(servers, coord)
                    coord_log = await manager.server_open_log(coord_serv.server_id)
                    coord_mark = await coord_log.mark()

                    logger.info("Schedule tablet repair")
                    response = await manager.api.tablet_repair(servers[0].ip_addr, ks, table, "all", await_completion=False)
                    task_id = response['tablet_task_id']

                    for _ in range(await get_tablet_count(manager, servers[1], ks, table)):
                        coord_mark, matches = await coord_log.wait_for(r"Initiating tablet repair host=(?P<host>.*) tablet=(?P<tablet>.*) request_type=.*", from_mark=coord_mark)
                        dst_host, tablet = matches[0][1].group("host"), matches[0][1].group("tablet")
                        if host == dst_host:
                            # Tablet repair is triggered on the node with disk utilization above the critical level.
                            # A local tablet repair task is refused to be created and the tablet repair fails.
                            error = "Repair service is disabled. No repairs will be started until it's re-enabled"
                        else:
                            # Tablet repair is triggered on the node with disk utilization below the critical level.
                            # A local tablet repair task is created and the row-level repair is executed. It will try
                            # to send missing rows to the node with critical disk utilization that are rejected.
                            error = f"put_row_diff: Repair follower={host} failed in put_row_diff handler"

                        await coord_log.wait_for(f"repair for tablet {tablet} failed: seastar::rpc::remote_verb_error.*{error}", from_mark=coord_mark)

                    logger.info("Restart the node")
                    mark = await log.mark()
                    await manager.server_restart(servers[0].server_id, wait_others=2)
                    await reconnect_driver(manager)
                    mark, _ = await log.wait_for("Reached the critical disk utilization level", from_mark=mark)
                    for _ in range(2):
                        mark, _ = await log.wait_for("repair - Drained", from_mark=mark)

                logger.info("With blob file removed, wait for the tablet repair to succeed")
                mark, _ = await log.wait_for("Dropped below the critical disk utilization level", from_mark=mark)
                await manager.api.wait_task(servers[0].ip_addr, task_id)


async def test_autotoggle_reject_incoming_migrations(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    async with space_limited_servers(manager, volumes_factory, ["20M"]*3, cmdline=global_cmdline, config=system_keyspaces_on_vnodes) as servers:
        await manager.disable_tablet_balancing()

        cql, _ = await manager.get_ready_cql(servers)

        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text") as cf:
                table = cf.split('.')[-1]
                await write_rows(cql, cf, 10)

                logger.info("Get tablet to migrate")
                table_id = await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{table}'")
                table_id = table_id[0].id

                tablet_infos = await cql.run_async(f"SELECT last_token, replicas FROM system.tablets WHERE table_id = {table_id}")
                tablet_infos = list(tablet_infos)

                assert len(tablet_infos) == 1
                tablet_info = tablet_infos[0]
                assert len(tablet_info.replicas) == 1

                hosts = {await manager.get_host_id(server.server_id) : server for server in servers}

                source_host, source_shard = tablet_info.replicas[0]
                del hosts[str(source_host)]
                target_host, target_server = list(hosts.items())[0]
                target_shard = source_shard
                logger.info(f"Tablet to migrate: {tablet_info.last_token} from {source_host} to {target_host}")

                logger.info("Create a big file on the target node to reach critical disk utilization level")
                workdir = await manager.server_get_workdir(target_server.server_id)
                log = await manager.server_open_log(target_server.server_id)
                mark = await log.mark()

                async with fill_to_critical_level(log, workdir, mark) as mark:
                    for _ in range(2):
                        mark, _ = await log.wait_for("database - Set critical disk utilization mode: true", from_mark=mark)

                    logger.info("Migrate a tablet to the target node and expect a failure")
                    await manager.api.move_tablet(node_ip=servers[0].ip_addr, ks=ks, table=table, src_host=source_host,
                                                src_shard=source_shard, dst_host=target_host, dst_shard=target_shard,
                                                token=tablet_info.last_token)
                    mark, _ = await log.wait_for("Streaming for tablet migration .* failed", from_mark=mark)

                logger.info("With blob file removed, wait for DB to drop below the critical disk utilization level")
                mark, _ = await log.wait_for("Dropped below the critical disk utilization level", from_mark=mark)
                for _ in range(2):
                    mark, _ = await log.wait_for("database - Set critical disk utilization mode: false", from_mark=mark)

                logger.info("Migrate a tablet to the target node and expect a success")
                await manager.api.move_tablet(node_ip=servers[0].ip_addr, ks=ks, table=table, src_host=source_host,
                                            src_shard=source_shard, dst_host=target_host, dst_shard=target_shard,
                                            token=tablet_info.last_token)
                mark, _ = await log.wait_for("Streaming for tablet migration .* successful", from_mark=mark)


async def test_node_restart_while_tablet_split(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    cmd = [*global_cmdline,
           "--logger-log-level", "compaction=debug"]
    async with space_limited_servers(manager, volumes_factory, ["20M"]*3, cmdline=cmd, config=system_keyspaces_on_vnodes) as servers:
        cql, _ = await manager.get_ready_cql(servers)
        workdir = await manager.server_get_workdir(servers[0].server_id)
        log = await manager.server_open_log(servers[0].server_id)
        mark = await log.mark()

        logger.info("Create and populate test table")
        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 1}") as ks:
            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text") as cf:
                table = cf.split('.')[-1]
                table_id = (await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{table}'"))[0].id

                await write_rows(cql, cf, 64)
                await manager.api.flush_keyspace(servers[0].ip_addr, ks)

                # Ensure that the topology state update reaches the node. We should never reach 5s timeout here.
                # But one call to retrieve resize_task_info may not be enough as the entry to system.tablets might
                # not be there yet.
                async def assert_resize_task_info(table_id, cb):
                    async with asyncio.timeout(5):
                        while (response := await cql.run_async(f"SELECT resize_task_info from system.tablets where table_id = {table_id};")):
                            try:
                                assert cb(response)
                            except AssertionError:
                                await asyncio.sleep(0.1)
                            else:
                                break

                logger.info("Create a big file on the target node to reach critical disk utilization level")
                async with fill_to_critical_level(log, workdir, mark) as mark:
                    for _ in range(2):
                        mark, _ = await log.wait_for("compaction_manager - Drained", from_mark=mark)

                    logger.info("Trigger split in table and restart the node")
                    coord = await get_topology_coordinator(manager)
                    logger.info(f"Topology coordinator is {coord}")
                    coord_serv = await manager.find_server_by_host_id(servers, coord)
                    coord_log = await manager.server_open_log(coord_serv.server_id)

                    await cql.run_async(f"ALTER TABLE {cf} WITH tablets = {{'min_tablet_count': 2}};")
                    await coord_log.wait_for(f"Generating resize decision for table {table_id} of type split")

                    mark = await log.mark()
                    await manager.server_restart(servers[0].server_id, wait_others=2)
                    cql = await reconnect_driver(manager)
                    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
                    mark, _ = await log.wait_for("Reached the critical disk utilization level", from_mark=mark)

                    logger.info("Check if tablet split happened")
                    await assert_resize_task_info(table_id, lambda response: len(response) == 1 and response[0].resize_task_info is not None)

                    time.sleep(1) # Let the cluster run for a sec to grep for potential errors
                    assert await log.grep(f"compaction.*Split {cf}", from_mark=mark) == []

                logger.info("With blob file removed, wait for DB to drop below the critical disk utilization level")
                mark, _ = await log.wait_for("Dropped below the critical disk utilization level", from_mark=mark)
                for _ in range(2):
                    mark, _ = await log.wait_for("compaction_manager - Enabled", from_mark=mark)
                mark, _ = await log.wait_for(f"Detected tablet split for table {cf}, increasing from 1 to 2 tablets", from_mark=mark)
                await assert_resize_task_info(table_id, lambda response: len(response) == 2 and all(r.resize_task_info is None for r in response))

# Verify that new sstable produced by repair cannot be split, if disk utilization level is critical.
@pytest.mark.skip_mode('release', 'error injections are not supported in release mode')
async def test_repair_failure_on_split_rejection(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    # Hints would bring the missed writes back before repair does, and repair would wait
    # for them to be flushed.
    cmd = [*global_cmdline,
           "--hinted-handoff-enabled", "0",
           "--logger-log-level", "compaction=debug"]
    async with space_limited_servers(manager, volumes_factory, ["20M"]*3, cmdline=cmd, config=system_keyspaces_on_vnodes) as servers:
        cql, _ = await manager.get_ready_cql(servers)
        workdir = await manager.server_get_workdir(servers[0].server_id)
        log = await manager.server_open_log(servers[0].server_id)
        mark = await log.mark()

        logger.info("Create and populate test table")
        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 2}") as ks:
            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text") as cf:
                table = cf.split('.')[-1]
                table_id = (await cql.run_async(f"SELECT id FROM system_schema.tables WHERE keyspace_name = '{ks}' AND table_name = '{table}'"))[0].id

                await write_rows(cql, cf, 64)
                await manager.api.flush_keyspace(servers[0].ip_addr, ks)

                coord = await get_topology_coordinator(manager)
                coord_serv = await manager.find_server_by_host_id(servers, coord)
                coord_log = await manager.server_open_log(coord_serv.server_id)

                async def run_split():
                    await manager.api.enable_injection(coord_serv.ip_addr, 'tablet_resize_finalization_postpone', one_shot=False)

                    # force split on the test table
                    await cql.run_async(f"ALTER TABLE {cf} WITH tablets = {{'min_tablet_count': 4}}")

                    await coord_log.wait_for(f"Generating resize decision for table {table_id} of type split")

                async def generate_repair_work():
                    insert_stmt = cql.prepare(f"INSERT INTO {cf} (pk, t) VALUES (?, ?)")
                    insert_stmt.consistency_level = ConsistencyLevel.ONE

                    await manager.api.enable_injection(servers[0].ip_addr, "database_apply", one_shot=False, parameters={"ks_name": ks, "cf_name": table, "what": "throw"})
                    pks = range(256, 512)
                    await asyncio.gather(*[cql.run_async(insert_stmt, (k, f'{k}')) for k in pks])
                    await manager.api.disable_injection(servers[0].ip_addr, "database_apply")

                await generate_repair_work()
                # Holds every attach, so that a half sstable written by a repair writer which started
                # after the split decision can't let the spanning one through before the disk is full.
                await manager.api.enable_injection(servers[0].ip_addr, "maybe_split_new_sstable_wait", one_shot=False)
                # Holds the repair writer once it has started without a split in progress, so
                # that it writes sstables which span both halves of the tablet.
                await manager.api.enable_injection(servers[0].ip_addr, "repair_writer_unsegregated_wait", one_shot=False)

                token = 'all'
                # The repair REST call blocks until the whole repair completes (await_completion).
                # Under the split/repair serialization (commit 02c639dd93, SCYLLADB-2531) repair can
                # take well over the 300s default HTTP client timeout to reach the injection point,
                # and the test itself waits up to 600s for that injection below. Give the call a
                # timeout comfortably above that deadline so the client does not time out (SCYLLADB-3214).
                repair_task = asyncio.create_task(manager.api.tablet_repair(servers[0].ip_addr, ks, table, token, timeout=900))

                await manager.api.wait_for_injection_enter(servers[0].ip_addr, "repair_writer_unsegregated_wait",
                                                           deadline=time.time() + 600.0)

                # Emit split decision during repair.
                await run_split()
                await log.wait_for(f"Detected new split decision for table {cf}", from_mark=mark)
                await manager.api.message_injection(servers[0].ip_addr, "repair_writer_unsegregated_wait")
                await manager.api.disable_injection(servers[0].ip_addr, "repair_writer_unsegregated_wait")

                await manager.api.wait_for_injection_enter(servers[0].ip_addr, "maybe_split_new_sstable_wait",
                                                           deadline=time.time() + 600.0)

                logger.info("Create a big file on the target node to reach critical disk utilization level")
                async with fill_to_critical_level(log, workdir, mark) as mark:
                    for _ in range(2):
                        mark, _ = await log.wait_for("compaction_manager - Drained", from_mark=mark)

                    await manager.api.message_injection(servers[0].ip_addr, "maybe_split_new_sstable_wait")
                    await manager.api.disable_injection(servers[0].ip_addr, "maybe_split_new_sstable_wait")

                    # Expect repair to fail when splitting new sstables
                    await log.wait_for("Repair for tablet migration of .* failed", from_mark=mark)
                    await log.wait_for(r"Failed to load SSTable.*critical disk utilization", from_mark=mark)

                    assert await log.grep(f"compaction.*Split {cf}", from_mark=mark) == []

                logger.info("With blob file removed, wait for DB to drop below the critical disk utilization level")
                mark, _ = await log.wait_for("Dropped below the critical disk utilization level", from_mark=mark)
                for _ in range(2):
                    mark, _ = await log.wait_for("compaction_manager - Enabled", from_mark=mark)

                # Keep resize finalization postponed until the node has left the critical disk
                # utilization mode. A failed tablet repair ends its transition after a 1s back-off,
                # and since all replicas are already split-ready, the coordinator would otherwise
                # finalize the split while the disk is still full, before the mark above
                # (SCYLLADB-4684).
                await manager.api.disable_injection(coord_serv.ip_addr, "tablet_resize_finalization_postpone")

                await repair_task

                mark, _ = await log.wait_for(f"Detected tablet split for table {cf}", from_mark=mark)

# Since we create 20M volumes, we need to reduce the commitlog segment size
# otherwise we hit out of space.
global_cmdline_with_disabled_monitor = [
    "--disk-space-monitor-normal-polling-interval-in-seconds", "1",
    "--critical-disk-utilization-level", "1.0",
    "--commitlog-segment-size-in-mb", "2",
    "--schema-commitlog-segment-size-in-mb", "4",
    "--tablet-load-stats-refresh-interval-in-seconds", "1",
    # Startup produces a handful of stalls which otherwise exhaust the default
    # budget of 5 reports/minute, so a later stall is logged as a bare
    # "Rate-limit: suppressed N backtraces" line with no backtrace (SCYLLADB-3850).
    "--blocked-reactor-reports-per-minute", "60",
]
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sstables_incrementally_released_during_streaming(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    """
    Test that source node will not run out of space if major compaction rewrites the sstables being streamed.
    Expects the file streaming and major will both release sstables incrementally, reducing chances of 2x
    space amplification.

    Scenario:
      - Create a 2-node cluster with limited disk space.
      - Create a table with 2 tablets, one in each node
      - Write 20% of node capacity to each tablet.
      - Start decommissioning one node.
      - During streaming, create a large file on the source node to push it over 85%
      - Run major expecting the file streaming released the sstables incrementally. Had it not, source node runs out of space.
      - Unblock streaming
      - Verify that the decommission operation succeeds.
    """
    cmdline = [*global_cmdline_with_disabled_monitor,
               "--logger-log-level", "load_balancer=debug",
               "--logger-log-level", "debug_error_injection=debug"
               ]
    # the coordinator needs more space, so creating a 40M volume for it.
    async with space_limited_servers(manager, volumes_factory, ["40M", "20M"], cmdline=cmdline,
                                     property_file=[{"dc": "dc1", "rack": "r1"}]*2, config=system_keyspaces_on_vnodes) as servers:
        cql, _ = await manager.get_ready_cql(servers)

        workdir = await manager.server_get_workdir(servers[1].server_id)
        log = await manager.server_open_log(servers[1].server_id)

        async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['{servers[1].rack}'] }}"
                                              " AND tablets = {'initial': 2}") as ks:
            await manager.disable_tablet_balancing()

            # Needs 1mb fragments in order to stress incremental release in file streaming
            extra_table_param = "WITH compaction = {'class' : 'IncrementalCompactionStrategy', 'sstable_size_in_mb' : '1'} and compression = {}"
            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text", extra_table_param) as cf:
                before_disk_info = psutil.disk_usage(workdir)
                # About 4mb per tablet
                await write_rows(cql, cf, 8000)

                # split data into 1mb fragments
                await manager.api.keyspace_flush(servers[1].ip_addr, ks)
                await manager.api.keyspace_compaction(servers[1].ip_addr, ks)

                after_disk_info = psutil.disk_usage(workdir)
                percent_by_writes = after_disk_info.percent - before_disk_info.percent
                logger.info(f"Percent taken by writes {percent_by_writes}")

                # assert sstable data content account for more than 20% of node's storage.
                assert percent_by_writes > 20

                # We want to trap only migrations which happened during decommission
                await manager.api.quiesce_topology(servers[0].ip_addr)

                await manager.api.enable_injection(servers[1].ip_addr, "tablet_stream_files_end_wait", one_shot=True)
                mark = await log.mark()

                logger.info(f"Workdir {workdir}")

                decomm_task = asyncio.create_task(manager.decommission_node(servers[1].server_id))
                await manager.api.wait_for_injection_enter(servers[1].ip_addr, "tablet_stream_files_end_wait",
                                                           deadline=time.time() + 600.0)

                disk_info = psutil.disk_usage(workdir)
                with random_content_file(workdir, int(disk_info.total*0.85) - disk_info.used):
                    disk_info = psutil.disk_usage(workdir)
                    logger.info(f"Percent used before major {disk_info.percent}")

                    # Run major in order to try to reproduce 2x space amplification if files aren't released
                    # incrementally by streamer.
                    await manager.api.keyspace_compaction(servers[1].ip_addr, ks)
                    await write_rows(cql, cf, 100)

                    disk_info = psutil.disk_usage(workdir)
                    logger.info(f"Percent used after major {disk_info.percent}")

                    await manager.api.message_injection(servers[1].ip_addr, "tablet_stream_files_end_wait")

                    await decomm_task


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_load_and_stream_rejected_on_critical_disk(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    """
    Test that load-and-stream (nodetool refresh --load-and-stream) is blocked
    by out-of-space protection when the target node reaches critical disk utilization
    during streaming, and that partial SSTables are cleaned up.

    Scenario:
      - Create a 3-node cluster with limited disk space.
      - Create and populate a test table, flush and take a snapshot on servers[1].
      - Stop servers[0], wipe its sstables, restart — so it has no local data.
      - Copy snapshot sstables from servers[1] to servers[0]'s upload directory.
      - Start load_new_sstables with load_and_stream=True on servers[0].
      - Wait for streaming to begin consuming mutation fragments (SSTable is being written).
      - Push servers[0] above the critical disk utilization level with a filler file.
      - Release the streaming pause — the next mutation fragment will be rejected.
      - Expect the operation to fail because servers[0] rejects incoming streamed
        mutation fragments due to critical disk utilization.
      - Verify that servers[0] still has no data after the rejected stream.
    """
    cmdline = [*global_cmdline,
               "--logger-log-level", "table=debug",
               "--logger-log-level", "sstable=debug",
               "--logger-log-level", "debug_error_injection=debug"]
    async with space_limited_servers(manager, volumes_factory, ["20M"]*3, cmdline=cmdline, config=system_keyspaces_on_vnodes) as servers:
        cql, hosts = await manager.get_ready_cql(servers)

        workdir_target = await manager.server_get_workdir(servers[0].server_id)
        workdir_source = await manager.server_get_workdir(servers[1].server_id)
        log = await manager.server_open_log(servers[0].server_id)
        mark = await log.mark()

        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'initial': 1}") as ks:
            for server in servers:
                await manager.api.disable_autocompaction(server.ip_addr, ks)

            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text") as cf:
                table = cf.split('.')[-1]

                logger.info("Write data and flush on the source node")
                # Use enough data (~100KB) to exceed the queue reader buffer (8KB),
                # ensuring the producer will still be reading when the consumer resumes.
                await write_rows(cql, cf, 100)
                await manager.api.flush_keyspace(servers[1].ip_addr, ks)

                logger.info("Take a snapshot on the source node to produce sstable files")
                snap_tag = f"snap_{uuid.uuid4()}"
                await manager.api.take_snapshot(servers[1].ip_addr, ks, snap_tag)

                def get_table_data_dir(workdir):
                    """Return the on-disk table data directory (includes UUID suffix)."""
                    ks_dir = os.path.join(workdir, 'data', ks)
                    return os.path.join(ks_dir, os.listdir(ks_dir)[0])

                logger.info("Locate snapshot sstable files on the source node")
                source_data_dir = get_table_data_dir(workdir_source)
                snapshots_dir = os.path.join(source_data_dir, 'snapshots', snap_tag)
                exclude_list = ['manifest.json', 'schema.cql']
                snapshot_files = [f for f in os.listdir(snapshots_dir) if f not in exclude_list]
                assert snapshot_files, "Snapshot should contain sstable files"

                logger.info("Wipe sstables on servers[0] so it has no local data")
                await manager.server_stop_gracefully(servers[0].server_id)
                await manager.server_wipe_sstables(servers[0].server_id, ks, table)
                await manager.server_start(servers[0].server_id)
                cql, hosts = await manager.get_ready_cql(servers)
                await manager.api.disable_autocompaction(servers[0].ip_addr, ks)

                logger.info("Verify servers[0] has no data after wipe")
                await asyncio.gather(*[validate_data_existence(cql, [], [hosts[0]], cf, pk) for pk in range(100)])

                logger.info("Copy snapshot sstables to the target node's upload directory")
                target_data_dir = get_table_data_dir(workdir_target)
                upload_dir = os.path.join(target_data_dir, 'upload')
                os.makedirs(upload_dir, exist_ok=True)
                for fname in snapshot_files:
                    shutil.copy2(os.path.join(snapshots_dir, fname), os.path.join(upload_dir, fname))

                # Record the data directory contents before streaming to detect orphan SSTables later.
                def list_sstable_files():
                    return set(f for f in os.listdir(target_data_dir) if f != 'upload')

                sstable_files_before = list_sstable_files()
                logger.info(f"Files in target data directory before streaming: {sstable_files_before}")

                # Pause inside write_components after the SSTable writer has been created and files exist on disk,
                # but before mutation fragments are consumed. Its needed to reliably push the node into critical
                # disk utilization level.
                #
                # Pausing earlier (e.g. before writer creation) would not work because there are no files on disk
                # to fill up, while pausing later (e.g. after consuming fragments) would be too late to reliably
                # reach critical disk utilization level.
                # Scope the injection to the test's keyspace/table so unrelated sstable
                # writes (e.g. system tables) don't trip the pause. The injection is not
                # one-shot because unrelated writes would otherwise consume it first;
                # it is disabled after the test table's writer has been released.
                await manager.api.enable_injection(servers[0].ip_addr, "write_components_writer_created",
                                                   one_shot=False, parameters={"ks_name": ks, "cf_name": table})

                logger.info("Execute load-and-stream (nodetool refresh --load-and-stream) on the target node")
                load_and_stream_task = asyncio.create_task(
                    manager.api.load_new_sstables(servers[0].ip_addr, ks, table, load_and_stream=True, scope="all"))

                mark, _ = await log.wait_for("write_components_writer_created: waiting for message", from_mark=mark)

                logger.info("Verify partial SSTable files were created on disk")
                sstable_files_during = list_sstable_files()
                partial_files = sstable_files_during - sstable_files_before
                assert partial_files, "Expected partial SSTable files to exist while writer is paused"
                logger.info(f"Partial SSTable files: {partial_files}")

                logger.info("Create a big file on the target node to reach critical disk utilization level")
                async with fill_to_critical_level(log, workdir_target, mark) as mark:
                    for _ in range(2):
                        mark, _ = await log.wait_for("database - Set critical disk utilization mode: true", from_mark=mark)

                    logger.info("Release the paused writer — fragments will be consumed and rejected")
                    await manager.api.message_injection(servers[0].ip_addr, "write_components_writer_created")
                    await manager.api.disable_injection(servers[0].ip_addr, "write_components_writer_created")

                    with pytest.raises(Exception, match="Failed to load new sstables"):
                        await load_and_stream_task

                    mark, _ = await log.wait_for(
                        "stream_session.*Failed to handle STREAM_MUTATION_FRAGMENTS.*"
                        "Critical disk utilization: rejected streamed mutation fragment",
                        from_mark=mark)

                    logger.info("Verify servers[0] still has no data after rejected load-and-stream")
                    await asyncio.gather(*[validate_data_existence(cql, [], [hosts[0]], cf, pk) for pk in range(100)])

                    logger.info("Verify partial SSTable files were cleaned up")
                    sstable_files_after = list_sstable_files()
                    assert sstable_files_after == sstable_files_before, \
                        f"Orphan SSTable files found after failed stream: {sstable_files_after - sstable_files_before}"


async def test_vnodes_to_tablets_recovery_after_out_of_space(manager: ScyllaClusterManager, volumes_factory: Callable) -> None:
    """Verify that force_vnodes_for_migrating_tables recovers a node whose upgrade to tablets runs out of space.

    Regression test for https://scylladb.atlassian.net/browse/SCYLLADB-2351.

    Resharding cannot run while the disk is above the critical utilization level, so a
    node marked for upgrade to tablets fails to start until it gets space back. With the
    override it starts as a vnodes node on the full disk: its SSTables were never
    upgraded, so going back needs no resharding.

    Steps:
    1. Start a space-limited node with a vnode table and data.
    2. Start the migration and mark the node for upgrade.
    3. Fill the disk past the critical level and restart the node - it must fail while
       resharding the table.
    4. Start it with force_vnodes_for_migrating_tables, disk still full - it must come
       up with its data intact, marked for downgrade. Finalize the rollback.
    5. Free the disk, remove the option and restart - the node must start on vnodes.
    """
    num_rows = 64

    async with space_limited_servers(manager, volumes_factory, ["20M"], cmdline=global_cmdline) as servers:
        server = servers[0]
        cql, _ = await manager.get_ready_cql(servers)
        workdir = await manager.server_get_workdir(server.server_id)
        log = await manager.server_open_log(server.server_id)

        async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
            async with new_test_table(manager, ks, "pk int PRIMARY KEY, t text") as cf:
                table = cf.split('.')[-1]
                await write_rows(cql, cf, num_rows)
                await manager.api.flush_keyspace(server.ip_addr, ks)

                logger.info("Start the migration and mark the node for upgrade")
                await manager.api.create_vnode_tablet_migration(server.ip_addr, ks)
                await manager.api.upgrade_node_to_tablets(server.ip_addr)

                logger.info("Create a big file on the node to reach critical disk utilization level")
                mark = await log.mark()
                disk_info = psutil.disk_usage(workdir)
                with random_content_file(workdir, int(disk_info.total*DISK_FILL_TARGET_RATIO) - disk_info.used):
                    await log.wait_for("Reached the critical disk utilization level", from_mark=mark)

                    logger.info("Restart the node; resharding to tablets must fail")
                    await manager.server_stop_gracefully(server.server_id)
                    mark = await log.mark()
                    await manager.server_start(server.server_id, expected_error=(
                        rf"Exception while populating keyspace '{ks}' with column family '{table}' "
                        r".*: std::runtime_error: critical disk utilization"))
                    assert await log.grep(rf"Resharding .* for {ks}\.{table}", from_mark=mark), \
                        "The node did not reshard the table"

                    logger.info("Start the node with force_vnodes_for_migrating_tables, disk still full")
                    await manager.server_update_config(server.server_id, "force_vnodes_for_migrating_tables", True)
                    mark = await log.mark()
                    await manager.server_start(server.server_id)
                    cql = await reconnect_driver(manager)
                    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
                    await log.wait_for("Reached the critical disk utilization level", from_mark=mark)
                    assert await log.grep(rf"Keyspace {ks}: CF {table} is in vnodes-to-tablets migration mode \(direction: rollback\)",
                                          from_mark=mark), \
                        "The node did not take the rollback direction"

                    rows = await cql.run_async(f"SELECT pk FROM {cf}")
                    assert sorted(row.pk for row in rows) == list(range(num_rows))

                    logger.info("Finalize the rollback, disk still full")
                    await manager.api.finalize_vnode_tablet_migration(server.ip_addr, ks)
                    assert await get_tablet_count(manager, server, ks, table) == 0

                logger.info("With the file removed, restart without the option")
                await manager.server_stop_gracefully(server.server_id)
                await manager.server_remove_config_option(server.server_id, "force_vnodes_for_migrating_tables")
                mark = await log.mark()
                await manager.server_start(server.server_id)
                cql = await reconnect_driver(manager)
                await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
                assert not await log.grep("force_vnodes_for_migrating_tables is set", from_mark=mark)

                rows = await cql.run_async(f"SELECT pk FROM {cf}")
                assert sorted(row.pk for row in rows) == list(range(num_rows))
