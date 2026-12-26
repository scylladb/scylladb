#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import glob
import itertools
import os
import pytest
import time
import logging
import re

from cassandra import WriteFailure
from cassandra.cluster import NoHostAvailable  # type: ignore
from cassandra.query import SimpleStatement, ConsistencyLevel
from cassandra.protocol import OverloadedErrorMessage

from test.pylib.internal_types import IPAddress, ServerInfo
from test.pylib.log_browsing import ScyllaLogFile
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import HTTPError, ScyllaMetricsClient, TCPRESTClient, inject_error
from test.pylib.tablets import get_tablet_replicas
from test.pylib.scylla_cluster import ReplaceConfig
from test.pylib.util import gather_safely, wait_for, wait_for_cql_and_get_hosts

from test.pylib.encryption_provider import LocalFileSystemKeyProviderFactory
from test.cluster.util import (check_token_ring_and_group0_consistency,
                               commitlog_sector_has_data, corrupt_commitlog_segment,
                               create_new_test_keyspace, get_commitlog_segment_id,
                               get_topology_coordinator, keyspace_has_tablets)


logger = logging.getLogger(__name__)


async def get_metric(client: ScyllaMetricsClient, server_ip: IPAddress, metric_name: str,
                     shard: int | None = None) -> float | None:
    metrics = await client.query(server_ip)
    labels = {"shard": str(shard)} if shard is not None else {}
    return metrics.get(metric_name, labels=labels)


async def get_hint_metrics(client: ScyllaMetricsClient, server_ip: IPAddress,
                           metric_name: str, shard: int | None = None):
    return await get_metric(client, server_ip, f"scylla_hints_manager_{metric_name}", shard)


async def get_all_hint_metrics(client: ScyllaMetricsClient, server_ip: IPAddress,
                               shard: int | None = None) -> dict:
    metrics = await client.query(server_ip)
    labels = {"shard": str(shard)} if shard is not None else {}

    def resolve_metric(name: str):
        return metrics.get(f"scylla_hints_manager_{name}", labels=labels) or 0.0

    metric_names = [
        "size_of_hints_in_progress",
        "written",
        "errors",
        "dropped",
        "sent_total",
        "sent_bytes_total",
        "discarded",
        "send_errors",
        "corrupted_files",
        "discarded_segments",
        "pending_drains",
        "pending_sends"]

    return {name: resolve_metric(name) for name in metric_names}


# Hint segments live in <workdir>/hints/<shard>/<target host id>/HintsLog-*.log.
async def get_hints_dir(manager: ScyllaClusterManager, server: ServerInfo) -> str:
    return os.path.join(await manager.server_get_workdir(server.server_id), "hints")


def hint_dir_exists(hints_dir: str, target_host_id: str, shard: int | None = None) -> bool:
    shard_glob = "*" if shard is None else str(shard)
    return len(glob.glob(os.path.join(hints_dir, shard_glob, str(target_host_id)))) > 0


def list_hint_target_dirs(hints_dir: str) -> set[str]:
    return {os.path.basename(path) for path in glob.glob(os.path.join(hints_dir, "*", "*"))}


def list_hint_segments(hints_dir: str, target_host_id: str, shard: int | None = None) -> tuple[list[str], list[str]]:
    shard_glob = "*" if shard is None else str(shard)
    # Sorted, so that the results of different scans can be compared.
    segments = sorted(glob.glob(os.path.join(hints_dir, shard_glob, str(target_host_id), "HintsLog-*.log")))
    encrypted, unencrypted = [], []
    for segment in segments:
        sidecar = os.path.join(os.path.dirname(segment), "." + os.path.basename(segment))
        if os.path.exists(sidecar):
            encrypted.append(segment)
        else:
            unencrypted.append(segment)
    return encrypted, unencrypted


def count_hint_segments(hints_dir: str, target_host_id: str, shard: int | None = None) -> int:
    encrypted, unencrypted = list_hint_segments(hints_dir, target_host_id, shard)
    return len(encrypted) + len(unencrypted)


def get_hint_segment_id(path: str) -> int:
    filename = os.path.basename(path)
    return get_commitlog_segment_id(filename)


async def wait_for_hint_dir_removed(hints_dir: str, target_host_id: str,
                                    shard: int | None = None, timeout: int = 120):
    async def check_directory_gone():
        return True if (not hint_dir_exists(hints_dir, target_host_id, shard)) else None
    await wait_for(check_directory_gone, time.time() + timeout)


async def wait_until_hint_writing_settled(manager: ScyllaClusterManager, servers: list[ServerInfo],
                                          timeout: float = 180) -> None:
    async def check():
        all_metrics = await gather_safely(*[get_all_hint_metrics(manager.metrics, srv.ip_addr) for srv in servers])
        logger.debug(f"Waiting for hint writing to settle. Metric snapshot: {all_metrics}")
        in_progress = sum([metrics["size_of_hints_in_progress"] for metrics in all_metrics])
        return True if in_progress == 0 else None
    await wait_for(check, time.time() + timeout)


async def wait_until_hints_are_sent_from(manager: ScyllaClusterManager, servers: list[ServerInfo],
                                         expected_count: float, timeout: float = 180) -> None:
    """
    Wait until `expected_count` hints have been sent on `servers`.
    """
    async def check():
        all_metrics = await gather_safely(*[get_all_hint_metrics(manager.metrics, srv.ip_addr) for srv in servers])
        logger.debug(f"Waiting for {expected_count} hints in total to be sent. Metric snapshot: {all_metrics}")
        sent = sum([metrics["sent_total"] for metrics in all_metrics])
        return True if sent >= expected_count else None
    await wait_for(check, time.time() + timeout)


async def pause_servers(manager: ScyllaClusterManager, servers: list[ServerInfo], observers: list[ServerInfo]) -> None:
    """
    Make `servers` unresponsive and wait until `observers` consider them dead. From the point of view
    of the observers, it's the same as stopping the servers, but pausing and unpausing the processes
    is much faster than shutting them down and starting them again.

    `observers` must be running and must not be paused.
    """
    host_ids = await gather_safely(*[manager.get_host_id(server.server_id) for server in servers])
    await gather_safely(*[manager.server_pause(server.server_id) for server in servers])
    await gather_safely(*[manager.api.convict(observer.ip_addr, host_id)
                          for observer in observers for host_id in host_ids])
    await gather_safely(*[manager.server_not_sees_other_server(observer.ip_addr, server.ip_addr)
                          for observer in observers for server in servers])


async def unpause_servers(manager: ScyllaClusterManager, servers: list[ServerInfo], observers: list[ServerInfo]) -> None:
    """
    Resume servers paused with `pause_servers()` and wait until each of them and `observers` see each other.
    """
    await gather_safely(*[manager.server_unpause(server.server_id) for server in servers])
    await gather_safely(*[manager.server_sees_other_server(observer.ip_addr, server.ip_addr)
                          for observer in observers for server in servers],
                        *[manager.server_sees_other_server(server.ip_addr, observer.ip_addr)
                          for observer in observers for server in servers])


async def create_sync_point(client: TCPRESTClient, server_ip: IPAddress, target_hosts=None) -> str:
    params = {"target_hosts": target_hosts} if target_hosts else None
    response = await client.post_json(
        "/hinted_handoff/sync_point",
        host=server_ip,
        port=10_000,
        params=params)
    return response


async def await_sync_point(client: TCPRESTClient, server_ip: IPAddress, sync_point: str, timeout: int) -> bool:
    params = {
        "id": sync_point,
        "timeout": str(timeout)
    }

    response = await client.get_json("/hinted_handoff/sync_point", host=server_ip, port=10_000, params=params)
    match response:
        case "IN_PROGRESS":
            return False
        case "DONE":
            return True
        case _:
            pytest.fail(f"Unexpected response from the server: {response}")


async def discard_hint_segments(client: TCPRESTClient, server_ip: IPAddress, sync_point: str) -> None:
    """
    Make the regular hint managers on `server_ip` discard all hint segments
    containing hints at or below the replay positions of `sync_point`.
    The segments are discarded asynchronously.

    Only available in non-release modes.
    """
    params = {"id": sync_point}
    await client.post("/hinted_handoff_test/discard_segments", host=server_ip, port=10_000, params=params)


async def flush_hints(client: TCPRESTClient, server_ip: IPAddress) -> None:
    """
    Make the regular hint managers on `server_ip` close the hint segments
    currently being written to. The closed segments are queued for replay
    once the hint senders are done with the segments they're
    already replaying.

    Only available in non-release modes.
    """
    await client.post("/hinted_handoff_test/flush", host=server_ip, port=10_000)


async def settle_and_flush_hints(manager: ScyllaClusterManager, servers: list[ServerInfo]) -> None:
    """
    Wait until the hints being written on `servers` have settled and close the segments they're
    written to. Otherwise, hint senders would only learn about them after the periodic flush.

    Only available in non-release modes.
    """
    await wait_until_hint_writing_settled(manager, servers)
    await gather_safely(*[flush_hints(manager.api.client, srv.ip_addr) for srv in servers])


async def update_hh_enabled_via_http_api(manager: ScyllaClusterManager, server: ServerInfo, new_value: str) -> None:
    """Change hint generation options at runtime and verify the change is visible."""
    if new_value in ("true", "false"):
        endpoint = "/storage_proxy/hinted_handoff_enabled"
        params = {"enable": new_value}
        expected = new_value == "true"
    else:
        endpoint = "/storage_proxy/hinted_handoff_enabled_by_dc"
        params = {"dcs": new_value}
        expected = sorted(new_value.split(","))

    logger.info(f"Setting hint generation options on {server.ip_addr} to {new_value} via {endpoint}")
    await manager.api.client.post(endpoint, host=server.ip_addr, params=params)

    response = await manager.api.client.get_json(endpoint, host=server.ip_addr)
    # The list of DCs may come back in a different order than the one we requested.
    if isinstance(response, list):
        response = sorted(response)
    assert response == expected


async def get_stored_keys(manager: ScyllaClusterManager, server: ServerInfo, table: str, pk: str) -> set:
    """
    Return the partition keys of the rows of `table` stored on `server`.

    The rows are read with MUTATION_FRAGMENTS, which only looks at the data the coordinator holds, through
    the shared driver session with `server` as the coordinator. So the other nodes can be up and running,
    and it doesn't matter if some of them are dead or paused.
    """
    cql = manager.get_cql()
    [host] = await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)
    rows = await cql.run_async(f"SELECT {pk}, mutation_fragment_kind FROM MUTATION_FRAGMENTS({table})", host=host)
    # A partition holds a partition start and a partition end fragment even
    # if it carries nothing but a tombstone, so only a clustering row tells
    # us that a row is really stored.
    return set(getattr(row, pk) for row in rows if row.mutation_fragment_kind == "clustering row")


async def get_stored_keys_on_any(manager: ScyllaClusterManager, servers: list[ServerInfo], table: str, pk: str) -> set:
    """
    Return the partition keys of the rows of `table` stored on any of `servers`, read with `get_stored_keys()`.

    The servers are read one by one, and each of them only returns the rows of the tablets it currently
    serves reads for. Tablets must not migrate between `servers` in the meantime (e.g. disable tablet
    balancing): the servers switch to the new read replica at slightly different times, so for a moment
    each of them may consider the other one the read replica, and the rows of the tablet would be missed.
    """
    return set().union(*await gather_safely(*[get_stored_keys(manager, server, table, pk) for server in servers]))


async def assert_rows_present(manager: ScyllaClusterManager, servers: list[ServerInfo], table: str, pk: str,
                              keys) -> None:
    """
    Check that each of the rows with the given partition keys is stored on some of `servers`.
    """
    stored = await get_stored_keys_on_any(manager, servers, table, pk)
    missing = set(keys) - stored
    assert not missing, f"Rows missing from {[server.ip_addr for server in servers]}: {sorted(missing)}"


async def assert_rows_not_present(manager: ScyllaClusterManager, servers: list[ServerInfo], table: str, pk: str,
                                  keys) -> None:
    """
    Check that none of the rows with the given partition keys is stored on any of `servers`.
    """
    stored = await get_stored_keys_on_any(manager, servers, table, pk)
    unexpected = set(keys) & stored
    assert not unexpected, f"Unexpected rows on {[server.ip_addr for server in servers]}: {sorted(unexpected)}"


# Write with RF=1 and CL=ANY to a dead node should write hints and succeed
@pytest.mark.skip_mode(mode="release", reason="the hinted handoff test API isn't available in release mode")
async def test_write_cl_any_to_dead_node_generates_hints(manager: ScyllaClusterManager):
    node_count = 2
    cmdline = ["--logger-log-level", "hints_manager=trace"]
    servers = await manager.servers_add(node_count, cmdline=cmdline)

    cql = manager.get_cql()
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    uses_tablets = await keyspace_has_tablets(manager, ks)
    # If the keyspace uses tablets, let's explicitly require the table to use multiple tablets.
    # Otherwise, it could happen that all mutations would target servers[0] only, which would
    # ultimately lead to a test failure here. We rely on the assumption that mutations will be
    # distributed more or less uniformly!
    extra_opts = "WITH tablets = {'min_tablet_count': 16}" if uses_tablets else ""
    table = f"{ks}.tbl"
    await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v int) {extra_opts}")

    await manager.server_stop_gracefully(servers[1].server_id)

    hints_before = await get_hint_metrics(manager.metrics, servers[0].ip_addr, "written")

    stmt = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ANY

    # Some of the inserts will be targeted to the dead node.
    # The coordinator doesn't have live targets to send the write to, but it should write a hint.
    await gather_safely(*[cql.run_async(stmt, (i, i + 1)) for i in range(30)])

    # Verify hints are written
    await settle_and_flush_hints(manager, [servers[0]])
    assert await get_hint_metrics(manager.metrics, servers[0].ip_addr, "written") > hints_before


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_limited_concurrency_of_writes(manager: ScyllaClusterManager):
    """
    We want to verify that Scylla correctly limits the concurrency of writing hints to disk.
    To do that, we leverage error injections decreasing the threshold when hints should start
    being rejected, and we expect to receive an exception indicating that a node is overloaded.
    """
    node1 = await manager.server_add(config={
        "error_injections_at_startup": ["decrease_max_size_of_hints_in_progress"]
    }, property_file = {"dc":"dc1", "rack":"rack1"})
    node2 = await manager.server_add(property_file = {"dc":"dc1", "rack":"rack2"})

    cql = await manager.get_cql_exclusive(node1)
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    table = f"{ks}.tbl"
    await cql.run_async(f"CREATE TABLE {table} (pk int primary key, v int)")

    await manager.server_stop_gracefully(node2.server_id)

    async with inject_error(manager.api, node1.ip_addr, "slow_down_writing_hints"):
        try:
            for i in range(100):
                await cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES ({i}, {i})", consistency_level=ConsistencyLevel.ONE))
            pytest.fail("The coordinator node has not been overloaded, which indiciates that the concurrency of writing hints is NOT limited")
        except (NoHostAvailable, OverloadedErrorMessage) as e:
            errors = e.errors.values() if isinstance(e, NoHostAvailable) else (e,)
            assert errors
            for err in errors:
                assert err.summary == "Coordinator node overloaded" and re.match(r"Too many in flight hints: \d+", err.message)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_counter_update_overloaded_by_in_flight_hints(manager: ScyllaClusterManager):
    """
    Reproduces SCYLLADB-4381. We keep hints in flight with slow_down_writing_hints until the
    coordinator rejects counter updates with "Too many in flight hints". The coordinator is the
    counter leader, and we verify that it didn't apply the rejected update.
    """
    coordinator, replica = await manager.servers_add(2, config={
        "error_injections_at_startup": ["decrease_max_size_of_hints_in_progress"]
    }, auto_rack_dc="dc1")

    cql = await manager.get_cql_exclusive(coordinator)
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    table = f"{ks}.tbl"
    await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, c counter)")
    update = SimpleStatement(f"UPDATE {table} SET c = c + 1 WHERE pk = 0", consistency_level=ConsistencyLevel.ONE)

    await manager.server_stop_gracefully(replica.server_id)
    await manager.server_not_sees_other_server(coordinator.ip_addr, replica.ip_addr)

    acknowledged = 0
    async with inject_error(manager.api, coordinator.ip_addr, "slow_down_writing_hints"):
        # We update until the in-flight hints exceed the 1000-byte limit, which takes 6 updates as of writing.
        for _ in range(100):
            try:
                await cql.run_async(update)
                acknowledged += 1
            except (NoHostAvailable, OverloadedErrorMessage) as e:
                errors = e.errors.values() if isinstance(e, NoHostAvailable) else (e,)
                assert errors
                for err in errors:
                    assert err.summary == "Coordinator node overloaded" and re.match(r"Too many in flight hints: \d+", err.message)
                break
        else:
            pytest.fail(f"The coordinator was not overloaded after {acknowledged} updates with hints in flight")

        read = SimpleStatement(f"SELECT c FROM {table} WHERE pk = 0", consistency_level=ConsistencyLevel.ONE)
        [row] = await cql.run_async(read)

    assert row.c == acknowledged, f"counter is {row.c} after {acknowledged} acknowledged updates and a rejected one"


@pytest.mark.skip_mode(mode='release', reason='error injections and the hinted handoff test API are not available in release mode')
async def test_sync_point(manager: ScyllaClusterManager):
    """
    We want to verify that the sync point API is compliant with its design.
    This test concerns one particular aspect of it: Scylla should create a sync point
    for ALL nodes if the parameter `target_hosts` of a request is empty, not just
    live nodes.
    """
    node_count = 3
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    [node1, node2, node3] = await manager.servers_add(node_count, config=config, auto_rack_dc="dc1")

    cql = await manager.get_cql_exclusive(node1)
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}")
    table = f"{ks}.tbl"
    await cql.run_async(f"CREATE TABLE {table} (pk int primary key, v int)")

    await pause_servers(manager, [node2, node3], [node1])

    mutation_count = 5
    await gather_safely(*[cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES ({primary_key}, {primary_key})", consistency_level=ConsistencyLevel.ONE))
                          for primary_key in range(mutation_count)])
    await settle_and_flush_hints(manager, [node1])
    # Every write generates two hints: towards node 2 and node 3.
    assert await get_hint_metrics(manager.metrics, node1.ip_addr, "written") == 2 * mutation_count

    sync_point1 = await create_sync_point(manager.api.client, node1.ip_addr)

    await unpause_servers(manager, [node2], [node1])

    assert not (await await_sync_point(manager.api.client, node1.ip_addr, sync_point1, 3))

    await unpause_servers(manager, [node3], [node1])

    assert await await_sync_point(manager.api.client, node1.ip_addr, sync_point1, 30)


@pytest.mark.skip_mode(
    mode="release",
    reason="the hinted handoff test API and error injections aren't available in release mode")
async def test_discard_hint_segments_up_to_sync_point(manager: ScyllaClusterManager):
    """
    Verify that discarding hint segments up to a sync point:

    - Drops the hints written before the sync point was created, including
      those from older segments.
    - Drops whole segments, i.e. even if a hint was written after a sync point
      was created, as long as it landed in the same segment, it's also discarded.
    - Drops the hints even if the target node is down.
    - Dropping the hints resolves the corresponding sync points just like
      they would be resolved if the hints were sent normally.
    - Dropping the hints doesn't affect newer segments.
    """

    # Use one shard so that we can control which hints go into which segment.
    cmdline = ["--smp", "1", "--logger-log-level", "hints_manager=debug"]
    config = {
        "error_injections_at_startup": [
            # Disable automatic flushing so we have full control over which hints
            # land in which segment.
            "hinted_handoff_skip_periodic_flush",
            # Make hint sender refresh faster to speed up the test.
            "decrease_hints_flush_period"
        ]
    }
    node1, node2 = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc1")

    cql = await manager.get_cql_exclusive(node1)
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', "
                        "'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.tbl (pk int PRIMARY KEY, v int)")

    await pause_servers(manager, [node2], [node1])

    stmt = cql.prepare("INSERT INTO ks.tbl (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ONE

    async def write_rows_and_wait_for_hints(keys: range) -> None:
        await gather_safely(*[cql.run_async(stmt, (key, key)) for key in keys])
        await wait_until_hint_writing_settled(manager, [node1])
        assert await get_hint_metrics(manager.metrics, node1.ip_addr, "written") == keys.stop

    # These hints are going to be in an older segment than the one
    # corresponding to the sync point, so they're going to be discarded too.
    keys1 = range(0, 10)
    await write_rows_and_wait_for_hints(keys1)
    sync_point1 = await create_sync_point(manager.api.client, node1.ip_addr)
    wait_task1 = asyncio.create_task(await_sync_point(manager.api.client, node1.ip_addr,
                                                      sync_point1, timeout=120))

    # Move on to the next segment.
    await flush_hints(manager.api.client, node1.ip_addr)

    # These keys are going to be covered by the sync point itself,
    # so they're going to be discarded.
    keys2 = range(10, 20)
    await write_rows_and_wait_for_hints(keys2)
    sync_point2 = await create_sync_point(manager.api.client, node1.ip_addr)
    wait_task2 = asyncio.create_task(await_sync_point(manager.api.client, node1.ip_addr,
                                                      sync_point2, timeout=120))

    # These hints are going to land in the same segment as keys2,
    # so they're going to be discarded as well.
    keys3 = range(20, 30)
    await write_rows_and_wait_for_hints(keys3)

    # Move on to the next segment.
    await flush_hints(manager.api.client, node1.ip_addr)

    # These keys are going to land in a new segment.
    keys4 = range(30, 40)
    await write_rows_and_wait_for_hints(keys4)

    # Schedule discarding the hints.
    await discard_hint_segments(manager.api.client, node1.ip_addr, sync_point2)
    # Close the segment.
    await flush_hints(manager.api.client, node1.ip_addr)

    discarded_keys = list(itertools.chain(keys1, keys2, keys3))
    preserved_keys = list(keys4)

    # Now that all of the segments are in place, allow hint sender to
    # refresh its state.
    await manager.api.disable_injection(node1.ip_addr, "hinted_handoff_skip_periodic_flush")

    # The discarded hints count as replayed, so the sync points should
    # resolve even though node 2 is still down.
    assert await wait_task1
    assert await wait_task2
    metrics = await get_all_hint_metrics(manager.metrics, node1.ip_addr)
    assert metrics["discarded_segments"] == 2, f"Unexpected number of discarded segments: {metrics}"
    assert metrics["sent_total"] == 0, f"Some hints have been sent: {metrics}"

    sync_point = await create_sync_point(manager.api.client, node1.ip_addr)

    await unpause_servers(manager, [node2], [node1])
    assert await await_sync_point(manager.api.client, node1.ip_addr, sync_point, timeout=120)

    metrics = await get_all_hint_metrics(manager.metrics, node1.ip_addr)
    # No new segment should be discarded.
    assert metrics["discarded_segments"] == 2, f"Unexpected number of discarded segments: {metrics}"
    # Inequality in case there are some retries.
    assert metrics["sent_total"] >= len(preserved_keys), f"Too few hints have been sent: {metrics}"

    # Hints are the only way the written rows could have reached node2.
    await assert_rows_not_present(manager, [node2], "ks.tbl", "pk", discarded_keys)
    await assert_rows_present(manager, [node2], "ks.tbl", "pk", preserved_keys)


@pytest.mark.skip_mode(
    mode="release",
    reason="the hinted handoff test API and error injections aren't available in release mode")
async def test_discard_hint_segments_only_for_sync_point_hosts(manager: ScyllaClusterManager):
    """
    Verify that discarding hint segments up to a sync point only affects hints
    towards the hosts the sync point was created for.
    """

    # Use one shard so that we can control which hints go into which segment.
    cmdline = ["--smp", "1", "--logger-log-level", "hints_manager=debug"]
    config = {
        "error_injections_at_startup": [
            # Disable automatic flushing so we have full control over which hints
            # land in which segment.
            "hinted_handoff_skip_periodic_flush",
            # Make hint sender refresh faster to speed up the test.
            "decrease_hints_flush_period"
        ]
    }

    node1, node2, node3 = await manager.servers_add(3, cmdline=cmdline, config=config, auto_rack_dc="dc1")

    cql = await manager.get_cql_exclusive(node1)
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', "
                        "'replication_factor': 3}")
    await cql.run_async("CREATE TABLE ks.tbl (pk int PRIMARY KEY, v int)")

    await pause_servers(manager, [node2, node3], [node1])

    stmt = cql.prepare("INSERT INTO ks.tbl (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ONE

    keys = range(0, 10)
    await gather_safely(*[cql.run_async(stmt, (key, key)) for key in keys])
    await wait_until_hint_writing_settled(manager, [node1])
    # Every write generates two hints: towards node 2 and node 3.
    assert await get_hint_metrics(manager.metrics, node1.ip_addr, "written") == 2 * len(keys)

    node2_sync_point = await create_sync_point(manager.api.client, node1.ip_addr,
                                               target_hosts=node2.ip_addr)
    sync_point = await create_sync_point(manager.api.client, node1.ip_addr)
    await discard_hint_segments(manager.api.client, node1.ip_addr, node2_sync_point)

    # Close the segments so that the hint senders can process them.
    await flush_hints(manager.api.client, node1.ip_addr)
    # All segments are in place now, so let the hint sender refresh freely.
    await manager.api.disable_injection(node1.ip_addr, "hinted_handoff_skip_periodic_flush")

    await unpause_servers(manager, [node2, node3], [node1])
    await manager.servers_see_each_other([node1, node2, node3])
    assert await await_sync_point(manager.api.client, node1.ip_addr, sync_point, timeout=120)

    metrics = await get_all_hint_metrics(manager.metrics, node1.ip_addr)
    # Only the segment with hints towards node 2 should have been discarded.
    assert metrics["discarded_segments"] == 1, f"Unexpected number of discarded segments: {metrics}"
    # The hints towards node 3 should be sent normally.
    # We use the inequality here because some hints may be retried.
    assert metrics["sent_total"] >= len(keys), f"Too few hints have been sent: {metrics}"

    # Hints are the only way the written rows could have reached node 2 and node 3.
    await assert_rows_not_present(manager, [node2], "ks.tbl", "pk", keys)
    await assert_rows_present(manager, [node3], "ks.tbl", "pk", keys)


@pytest.mark.skip_mode(mode='release', reason="error injections aren't enabled in release mode")
async def test_hints_consistency_during_decommission(manager: ScyllaClusterManager):
    """
    This test reproduces the failure observed in scylladb/scylla-dtest#4582
    in a more reliable way than the test_hintedhandoff_decom dtest.

    We want to make sure that data stored in hints will not get lost if hints replay
    happens in parallel to streaming during decommission.

    The test is vnodes-specific.
    """
    (server1, server2, server3) = await manager.servers_add(3, config={
        "error_injections_at_startup": ["decrease_hints_flush_period"]
    })
    # All writes go through node 1, so all hints are stored there.
    cql = await manager.get_cql_exclusive(server1)

    logger.info("Creatting a keyspace with RF=1 and a table")
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = { 'enabled': false }")
    table = f"{ks}.tbl"
    await cql.run_async(f"CREATE TABLE {table} (pk int primary key, v int)")

    logger.info("Pausing node 3")
    await pause_servers(manager, [server3], [server1, server2])

    # Write 50 rows with CL=ANY. Some of the rows will only be stored as hints because of RF=1
    logger.info("Writing 50 rows with CL=ANY")
    await gather_safely(*[cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES ({i}, {i + 1})", consistency_level=ConsistencyLevel.ANY))
                          for i in range(50)])
    await settle_and_flush_hints(manager, [server1])

    # Temporarily pause hints replay, we will unpause it after decommission starts and streaming is done,
    # but before switching to writing to new nodes
    logger.info("Pause hints replay on node 1")
    await manager.api.enable_injection(server1.ip_addr, "hinted_handoff_pause_hint_replay", one_shot=False)

    # Resume the node
    logger.info("Unpause node 3")
    await unpause_servers(manager, [server3], [server1, server2])
    await manager.servers_see_each_other([server1, server2, server3])

    # Record the current position of hints so that we can wait for them later
    sync_point = await create_sync_point(manager.api.client, server1.ip_addr)

    async with asyncio.TaskGroup() as tg:
        coord = await get_topology_coordinator(manager)
        coord_srv = await manager.find_server_by_host_id([server1, server2, server3], coord)

        # Make sure topology coordinator will pause right after streaming
        logger.info("Enabling injection on the topology coordinator that will tell it to pause streaming")
        await manager.api.enable_injection(coord_srv.ip_addr, "topology_coordinator_pause_after_streaming", one_shot=False)
        coord_log = await manager.server_open_log(coord_srv.server_id)
        coord_mark = await coord_log.mark()

        # Start decommission - it will get stuck on error injection so do it in the background
        logger.info("Starting decommission in the background")
        decommission_result = tg.create_task(manager.decommission_node(server3.server_id))

        # Wait until streaming ends
        logger.info("Wait until decomission finishes streaming")
        await coord_log.wait_for(f'decommissioning: streaming completed for node', from_mark=coord_mark)

        # Now, unpause hints and let them be replayed
        logger.info("Unpause hints replay on node 1")
        await manager.api.disable_injection(server1.ip_addr, "hinted_handoff_pause_hint_replay")

        logger.info("Wait until hints are replayed from node 1")
        assert await await_sync_point(manager.api.client, server1.ip_addr, sync_point, timeout=30), \
            "Hints were not replayed before streaming was unpaused"

        # Unpause streaming and let decommission finish
        logger.info("Unpause streaming")
        await manager.api.disable_injection(coord_srv.ip_addr, "topology_coordinator_pause_after_streaming")

        logger.info("Wait until decomission finishes")
        await decommission_result

    # Verify that no data has been lost - if the hints replay only sent the hints to the original destination (server3),
    # then they will be only present on server3 which already left the cluster
    logger.info("Verify that no data stored in hints have been lost")
    rows = await cql.run_async(f"SELECT pk, v FROM {table}")
    assert {(row.pk, row.v) for row in rows} == {(i, i + 1) for i in range(50)}


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_hints_consistency_during_replace(manager: ScyllaClusterManager):
    """
    Reproducer for https://github.com/scylladb/scylladb/issues/24980
    In this test, we stop a node, then write some data with CL=ANY and RF=1
    to generate hints, and then replace the stopped node with a new one.
    After completing hint replay, all rows should be present on the cluster.
    """
    servers = await manager.servers_add(3, config={
        "error_injections_at_startup": ["decrease_hints_flush_period"]
    })
    cql = await manager.get_cql_exclusive(servers[0])

    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    table = f"{ks}.tbl"
    await cql.run_async(f"CREATE TABLE {table} (pk int primary key, v int)")

    await manager.server_stop_gracefully(servers[2].server_id)
    await manager.others_not_see_server(servers[2].ip_addr)

    # Write 50 rows with CL=ANY. Some of the rows will only be stored as hints because of RF=1
    await gather_safely(*[cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES ({i}, {i + 1})", consistency_level=ConsistencyLevel.ANY))
                          for i in range(50)])
    await settle_and_flush_hints(manager, [servers[0]])

    sync_point = await create_sync_point(manager.api.client, servers[0].ip_addr)

    await manager.server_add(replace_cfg=ReplaceConfig(replaced_id = servers[2].server_id, reuse_ip_addr = False, use_host_id = True))

    assert await await_sync_point(manager.api.client, servers[0].ip_addr, sync_point, 30)
    # Verify that all rows were recovered by the hint replay
    rows = await cql.run_async(f"SELECT pk, v FROM {table}")
    assert {(row.pk, row.v) for row in rows} == {(i, i + 1) for i in range(50)}


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_draining_hints(manager: ScyllaClusterManager):
    """
    This test verifies that all hints are drained when a node is being decommissioned.
    """
    # s1 and s2 share a rack, so s2 takes over s1's replicas when s1 leaves.
    # The topology coordinator may move to s2 when it restarts. Its first load
    # stats are then incomplete, and the load balancer won't drain s1 before
    # the next refresh, which by default comes after the decommission times out.
    s1, s2, s3 = await manager.servers_add(3, config={'tablet_load_stats_refresh_interval_in_seconds': 1}, property_file=[
        {"dc": "dc1", "rack": "rack1"},
        {"dc": "dc1", "rack": "rack1"},
        {"dc": "dc1", "rack": "rack2"},
    ])

    # All writes go through s1, so all hints are stored there.
    cql = await manager.get_cql_exclusive(s1)

    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2']}")
    # A row is hinted towards s2 only if s2 is its rack1 replica. With enough
    # tablets, the load balancer places some of rack1's replicas on s2.
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int) WITH tablets = {'min_tablet_count': 8}")

    await pause_servers(manager, [s2], [s1, s3])

    await gather_safely(*[cql.run_async(SimpleStatement(f"INSERT INTO ks.t (pk, v) VALUES ({i}, {i + 1})", consistency_level=ConsistencyLevel.ANY))
                          for i in range(100)])
    await wait_until_hint_writing_settled(manager, [s1])
    assert await get_hint_metrics(manager.metrics, s1.ip_addr, "written") > 0

    await manager.api.enable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay", one_shot=False)
    await unpause_servers(manager, [s2], [s1, s3])

    s1_log = await manager.server_open_log(s1.server_id)
    s1_mark = await s1_log.mark()
    async with asyncio.TaskGroup() as tg:
        _ = tg.create_task(manager.decommission_node(s1.server_id, timeout=60))
        await s1_log.wait_for("DECOMMISSIONING: draining hints", from_mark=s1_mark, timeout=60)
        await manager.api.disable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay")

    await assert_rows_present(manager, [s2], "ks.t", "pk", range(100))

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_failed_hint_draining_does_not_block_decommission(manager: ScyllaClusterManager):
    """
    This test verifies that a decommission finishes even if draining hints fails.
    """
    s1, _, _ = await manager.servers_add(3, auto_rack_dc="dc")

    await manager.api.enable_injection(s1.ip_addr, "hinted_handoff_drain_fail", one_shot=False)

    s1_log = await manager.server_open_log(s1.server_id)
    s1_mark = await s1_log.mark()
    await manager.decommission_node(s1.server_id, timeout=60)
    await s1_log.wait_for("DECOMMISSIONING: draining hints failed", from_mark=s1_mark, timeout=60)
    await check_token_ring_and_group0_consistency(manager)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_canceling_hint_draining(manager: ScyllaClusterManager):
    """
    This test verifies that draining hints is canceled as soon as we issue a shutdown,
    but it's resumed after starting the node again.
    """
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    # s2 and s3 share a rack, so s3 takes over s2's replicas when s2 is removed.
    s1, s2, s3 = await manager.servers_add(3, config=config, property_file=[
        {"dc": "dc1", "rack": "rack1"},
        {"dc": "dc1", "rack": "rack2"},
        {"dc": "dc1", "rack": "rack2"},
    ])

    # All writes go through s1, so all hints are stored there.
    cql = await manager.get_cql_exclusive(s1)
    host_id2 = await manager.get_host_id(s2.server_id)

    await manager.api.set_logger_level(s1.ip_addr, "hints_manager", "trace")

    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2']}")
    # A row is hinted towards s2 only if s2 is its rack2 replica. With enough
    # tablets, the load balancer places some of rack2's replicas on s2.
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int) WITH tablets = {'min_tablet_count': 8}")

    await manager.server_stop_gracefully(s2.server_id)
    await manager.others_not_see_server(s2.ip_addr)

    await gather_safely(*[cql.run_async(SimpleStatement(f"INSERT INTO ks.t (pk, v) VALUES ({i}, {i + 1})", consistency_level=ConsistencyLevel.ANY))
                          for i in range(100)])
    await settle_and_flush_hints(manager, [s1])
    assert await get_hint_metrics(manager.metrics, s1.ip_addr, "written") > 0

    sync_point = await create_sync_point(manager.api.client, s1.ip_addr)

    await manager.api.enable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay", False, {})

    await manager.remove_node(s1.server_id, s2.server_id)
    await manager.server_stop_gracefully(s1.server_id)

    s1_log = await manager.server_open_log(s1.server_id)
    s1_mark = await s1_log.mark()

    await manager.server_update_cmdline(s1.server_id, ["--logger-log-level", "hints_manager=trace"])
    await manager.server_start(s1.server_id)

    s1_log = await manager.server_open_log(s1.server_id)

    # Make sure the node still knows about the decommissioned node and does start draining for it.
    await s1_log.wait_for(f"Draining starts for {host_id2}", from_mark=s1_mark)

    # Make sure draining finishes successfully.
    assert await await_sync_point(manager.api.client, s1.ip_addr, sync_point, 60)
    await s1_log.wait_for(f"Removed hint directory for {host_id2}")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_hint_to_pending(manager: ScyllaClusterManager):
    """
    This test reproduces the scenario where sending a hint to a pending replica is needed
    for consistency as in https://github.com/scylladb/scylladb/issues/19835.
    In the test, we have 2 servers and a table with RF=1. One server is stopped, and we
    perform a write generating a hint to it. Then, we start the stopped server again and
    immediately request a tablet migration from that server. The hint is sent after the
    tablet migration performs streaming but before it completes. The order of operations
    is induced using error injections.
    At the end, we verify that the hint was successfully applied.
    """
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    servers = await manager.servers_add(2, config=config, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r1"},
    ])
    cql = await manager.get_cql_exclusive(servers[0])
    await manager.disable_tablet_balancing()

    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}")
    table = f"{ks}.tbl"
    await cql.run_async(f"CREATE TABLE {table} (pk int primary key, v int)")
    replica = (await get_tablet_replicas(manager, servers[0], ks, "tbl", 0))[0]
    host_ids = await gather_safely(*[manager.get_host_id(server.server_id) for server in servers])
    # We'll use server 0 as the source of the hint, so the tablet replica needs to be on server 1.
    # The servers are configured identically, so it's enough to swap their roles.
    if replica[0] != host_ids[1]:
        servers.reverse()
        host_ids.reverse()
        cql = await manager.get_cql_exclusive(servers[0])

    await pause_servers(manager, [servers[1]], [servers[0]])

    await cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES (0, 0)", consistency_level=ConsistencyLevel.ANY))
    await settle_and_flush_hints(manager, [servers[0]])

    await manager.api.enable_injection(servers[0].ip_addr, "hinted_handoff_pause_hint_replay", False)
    await unpause_servers(manager, [servers[1]], [servers[0]])
    sync_point = await create_sync_point(manager.api.client, servers[0].ip_addr)

    await manager.api.enable_injection(servers[0].ip_addr, "pause_after_streaming_tablet", False)
    tablet_migration = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, "tbl", host_ids[1], replica[1], host_ids[0], 0, 0))

    async def migration_reached_streaming():
        stages = await cql.run_async(f"SELECT stage FROM system.tablets WHERE keyspace_name='{ks}' ALLOW FILTERING")
        logger.info(f"Current stages: {[row.stage for row in stages]}")
        return set(["streaming"]) == set([row.stage for row in stages]) or None
    await wait_for(migration_reached_streaming, time.time() + 60)

    await manager.api.disable_injection(servers[0].ip_addr, "hinted_handoff_pause_hint_replay")
    assert await await_sync_point(manager.api.client, servers[0].ip_addr, sync_point, 30)

    await manager.api.message_injection(servers[0].ip_addr, "pause_after_streaming_tablet")
    done, pending = await asyncio.wait([tablet_migration])
    for task in pending:
        task.cancel()
    for task in done:
        task.result()

    assert list(await cql.run_async(f"SELECT v FROM {table} WHERE pk = 0")) == [(0,)]


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_hint_to_leaving_when_reducing_rf(manager: ScyllaClusterManager):
    '''
    This test checks if hint_sender sends a mutation to a leaving replica if the mutation
    belongs to a tablet which is being removed due to RF--. This is needed to improve
    consistency. https://scylladb.atlassian.net/browse/SCYLLADB-287
    '''
    # We have only one shard to force the two sets of hints to the same shard and avoid
    # the problem with waiting for hint sync point timing out when the only hint on a shard has been dropped
    # https://scylladb.atlassian.net/browse/SCYLLADB-1192
    cmdline = ['--smp=1', "--logger-log-level", "hints_manager=trace"]
    # Re-enabling stream_tablet_wait raises no topology event; the coordinator resumes on the
    # load stats refresh tick, which is 60s by default. Hint replay runs once per flush period (10s).
    config = {'tablet_load_stats_refresh_interval_in_seconds': 1,
              'error_injections_at_startup': ['decrease_hints_flush_period']}
    servers = await manager.servers_add(3, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
    ], cmdline=cmdline, config=config)
    cql = await manager.get_cql_exclusive(servers[0])
    await manager.disable_tablet_balancing()

    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r2', 'r3']}")
    table = f"{ks}.tbl"
    await cql.run_async(f"CREATE TABLE {table} (pk int primary key, v int) WITH tablets = {{'min_tablet_count': 1}}")
    host_ids = await gather_safely(*[manager.get_host_id(server.server_id) for server in servers])

    # Pause the servers with replicas
    await pause_servers(manager, servers[1:], [servers[0]])

    # This will cause the hint for host_ids[1] to be dropped
    await manager.api.enable_injection(servers[0].ip_addr, 'drop_hint_for_host', one_shot=False, parameters={'hint_host_dst': host_ids[1]})

    # This will attempt to write the hints for both replicas, but only the write for the hint for host_ids[2] will succeed
    await cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES (0, 0)", consistency_level=ConsistencyLevel.ANY))

    # Write another record, but this time disable dropping the hint. This is needed to get around the problem
    # where waiting for the hint sync point times out when we only have a single hint which was dropped
    # https://scylladb.atlassian.net/browse/SCYLLADB-1192
    await manager.api.disable_injection(servers[0].ip_addr, 'drop_hint_for_host')
    await cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES (1, 1)", consistency_level=ConsistencyLevel.ANY))
    await settle_and_flush_hints(manager, [servers[0]])

    await manager.api.enable_injection(servers[0].ip_addr, "hinted_handoff_pause_hint_replay", one_shot=False)
    await unpause_servers(manager, servers[1:], [servers[0]])
    await manager.servers_see_each_other(servers)

    coord = await get_topology_coordinator(manager)
    coord_serv = await manager.find_server_by_host_id(servers, coord)
    await manager.api.enable_injection(coord_serv.ip_addr, "stream_tablet_wait", one_shot=False)

    alter_rf_fut = cql.run_async(f"ALTER KEYSPACE {ks} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'dc1': ['r2']}}")

    async def migration_reached_streaming():
        stages = await cql.run_async(f"SELECT stage FROM system.tablets WHERE keyspace_name='{ks}' ALLOW FILTERING")
        logger.info(f"Current stages: {[row.stage for row in stages]}")
        return set(["streaming"]) == set([row.stage for row in stages]) or None
    await wait_for(migration_reached_streaming, time.time() + 60)

    sync_point = await create_sync_point(manager.api.client, servers[0].ip_addr)

    # Complete hints handoff
    await manager.api.disable_injection(servers[0].ip_addr, "hinted_handoff_pause_hint_replay")
    assert await await_sync_point(manager.api.client, servers[0].ip_addr, sync_point, 30)

    await manager.api.disable_injection(coord_serv.ip_addr, "stream_tablet_wait")

    await alter_rf_fut

    assert list(await cql.run_async(f"SELECT v FROM {table} WHERE pk = 0")) == [(0,)]


@pytest.mark.skip_mode(mode="release", reason="error injections aren't enabled in release mode")
async def test_hints_rebalance(manager: ScyllaClusterManager):
    """
    Verify that hint segments are rebalanced evenly across shards when the shard count changes,
    that the hint directories of shards which no longer exist are removed, and that the hints
    are still delivered afterwards.
    """
    config = {"error_injections_at_startup": [
        # Segments are only closed by explicit flushes, so we decide how many of them there are.
        "hinted_handoff_skip_periodic_flush",
        # Make the hint sender notice the closed segments faster.
        "decrease_hints_flush_period"
    ]}
    servers = await manager.servers_add(2, cmdline=["--smp", "1"], config=config, auto_rack_dc="dc1")
    s1, s2 = servers

    # Disable tablet load balancing so that tablets don't migrate out of shard 0. The cluster
    # starts with a single shard, so with balancing disabled every tablet replica stays on
    # shard 0 and reducing the shard count later in the test remains legal
    # (https://github.com/scylladb/scylladb/issues/16739).
    await manager.disable_tablet_balancing()

    s1_hints_dir = await get_hints_dir(manager, s1)
    s2_host_id = await manager.get_host_id(s2.server_id)

    cql = await manager.get_cql_exclusive(s1)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")

    await manager.server_stop_gracefully(s2.server_id)
    await manager.others_not_see_server(s2.ip_addr)

    # We cannot rely on glob listing the segments as some of them
    # may get removed by commitlog if they're redundant.
    async def populate_segments(segment_count: int) -> int:
        # Closing the segment we're writing to after each batch makes
        # every batch land in a segment of its own.
        inserts_per_segment = 10
        insert_count = inserts_per_segment * segment_count

        insert_stmt = cql.prepare("INSERT INTO ks.t (pk, v) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ONE

        for segment_idx in range(segment_count):
            begin, end = segment_idx * inserts_per_segment, (segment_idx + 1) * inserts_per_segment
            await gather_safely(*[cql.run_async(insert_stmt, (pk, pk)) for pk in range(begin, end)])
            await settle_and_flush_hints(manager, [s1])

        dropped = await get_hint_metrics(manager.metrics, s1.ip_addr, "dropped")
        errors = await get_hint_metrics(manager.metrics, s1.ip_addr, "errors")
        assert dropped == 0, f"{s1.ip_addr} dropped hints count: {dropped}"
        assert errors == 0, f"{s1.ip_addr} error count: {errors}"

        return insert_count

    # Three segments should be enough to get confident rebalancing works
    # after changing SMP: 1 -> 3 -> 2.
    expected_rows = await populate_segments(3)

    async def restart_with_smp(server_id, smp: int, hinted_handoff_enabled: bool):
        await manager.server_stop_gracefully(server_id)
        await manager.server_update_cmdline(server_id, [f"--smp={smp}"])
        hh_enabled = "true" if hinted_handoff_enabled else "fake_dc"
        await manager.server_update_config(server_id, "hinted_handoff_enabled", hh_enabled)
        await manager.server_start(server_id)

    async def check_balanced(hints_dir, num_shards: int) -> None:
        async def check():
            counts = [count_hint_segments(hints_dir, s2_host_id, shard) for shard in range(num_shards)]
            logger.info(f"Hint segments per shard: {counts}")
            # If there are no directories, the test verifies nothing.
            # Let's not silently pass.
            if max(counts) == 0:
                return None
            if max(counts) - min(counts) <= 1:
                return True
            logger.info(f"hint segments are not evenly balanced across shards: {counts}")
            return None
        await wait_for(check, time.time() + 120)

    logger.info("Restarting s1 with 3 shards and hinted handoff disabled")
    await restart_with_smp(s1.server_id, smp=3, hinted_handoff_enabled=False)
    await check_balanced(s1_hints_dir, num_shards=3)

    logger.info("Restarting s1 with 2 shards and hinted handoff disabled")
    await restart_with_smp(s1.server_id, smp=2, hinted_handoff_enabled=False)
    await check_balanced(s1_hints_dir, num_shards=2)

    # Check that shard 2 directories are gone.
    await wait_for_hint_dir_removed(s1_hints_dir, s2_host_id, shard=2)

    await manager.server_start(s2.server_id)
    # Re-enable hinted handoff.
    await update_hh_enabled_via_http_api(manager, s1, "true")
    await wait_until_hints_are_sent_from(manager, [s1], expected_rows)

    await assert_rows_present(manager, [s2], "ks.t", "pk", list(range(expected_rows)))


@pytest.mark.skip_mode(mode="release", reason="error injections aren't enabled in release mode")
async def test_hints_encrypted_segments_after_rebalancing(manager: ScyllaClusterManager, tmpdir):
    """
    Verify that after rebalancing, encrypted hint segments are still readable
    and can be replayed.

    Refs: SCYLLADB-4295.
    """
    shard_count = 3
    # The shard that disappears after decreasing the shard count.
    highest_shard = shard_count - 1
    cmdline = ["--smp", str(shard_count)]
    config = {
        "error_injections_at_startup": ["decrease_hints_flush_period"],
        "system_info_encryption": {
            "enabled": True,
            "key_provider": "LocalFileSystemKeyProviderFactory",
        }
    } | LocalFileSystemKeyProviderFactory(tmpdir).configuration_parameters()
    s1 = await manager.server_add(cmdline=cmdline, config=config, property_file={"dc": "dc1", "rack": "r1"})
    s2 = await manager.server_add(property_file={"dc": "dc1", "rack": "r2"})

    s1_hints_dir = await get_hints_dir(manager, s1)
    s2_host_id = await manager.get_host_id(s2.server_id)

    cql = await manager.get_cql_exclusive(s1)
    # Use vnodes: with tablets, decreasing the shard count isn't allowed if a tablet replica
    # is on the shard that disappears (https://github.com/scylladb/scylladb/issues/16739).
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} "
                        "AND tablets = {'enabled': false}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")

    await manager.server_stop_gracefully(s2.server_id)
    await manager.others_not_see_server(s2.ip_addr)

    stmt = cql.prepare("INSERT INTO ks.t (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ONE

    # It's virtually impossible that no hint will be stored on highest_shard
    # if we send 100 mutations.
    row_count = 100
    await gather_safely(*[cql.run_async(stmt, (i, i)) for i in range(row_count)])
    await wait_until_hint_writing_settled(manager, [s1])
    written_highest_shard = await get_hint_metrics(manager.metrics, s1.ip_addr, "written", shard=highest_shard)
    assert written_highest_shard > 0, f"No hint was written for shard {highest_shard}"

    written_total = await get_hint_metrics(manager.metrics, s1.ip_addr, "written")

    await manager.server_stop_gracefully(s1.server_id)

    # Sanity check: there must be hint segments on the highest shard, and they must be encrypted.
    # Otherwise, something's very wrong.
    encrypted, unencrypted = list_hint_segments(s1_hints_dir, s2_host_id, shard=highest_shard)
    assert encrypted, f"No encrypted hint segments on shard {highest_shard}"
    assert not unencrypted, f"Unexpected unencrypted hint segments: {unencrypted}"

    # Decrease the shard count to enforce segment movement.
    await manager.server_update_cmdline(s1.server_id, ["--smp", str(shard_count - 1)])
    await gather_safely(*[
        asyncio.create_task(manager.server_start(s1.server_id)),
        asyncio.create_task(manager.server_start(s2.server_id))])

    await wait_until_hints_are_sent_from(manager, [s1], expected_count=written_total)

    # Every write generated exactly one hint, so the hints must have delivered all of the rows.
    assert written_total == row_count
    await assert_rows_present(manager, [s2], "ks.t", "pk", list(range(row_count)))


@pytest.mark.skip_mode(mode="release", reason="error injections aren't enabled in release mode")
async def test_hints_after_enabling_commitlog_encryption(manager: ScyllaClusterManager, tmpdir):
    """
    Verify that enabling commitlog encryption on a node that stores hints doesn't affect them:
    the hints written before are stored in unencrypted segments, the ones written after that
    in encrypted segments, and all of them must be delivered.

    Note that disabling commitlog encryption is not supported in general: encrypted segments
    can't be read without it.
    """
    cmdline = ["--smp", "1"]
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    s1, s2 = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc1")

    s1_hints_dir = await get_hints_dir(manager, s1)
    s2_host_id = await manager.get_host_id(s2.server_id)

    cql = await manager.get_cql_exclusive(s1)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")

    await manager.server_stop_gracefully(s2.server_id)
    await manager.others_not_see_server(s2.ip_addr)

    async def write_hints(keys) -> None:
        stmt = cql.prepare("INSERT INTO ks.t (pk, v) VALUES (?, ?)")
        stmt.consistency_level = ConsistencyLevel.ONE
        await gather_safely(*[cql.run_async(stmt, (pk, pk)) for pk in keys])
        await wait_until_hint_writing_settled(manager, [s1])
        assert await get_hint_metrics(manager.metrics, s1.ip_addr, "dropped") == 0
        assert await get_hint_metrics(manager.metrics, s1.ip_addr, "errors") == 0

    row_count = 20
    await write_hints(range(row_count))

    logger.info("Restarting s1 with commitlog encryption enabled")
    await manager.server_stop_gracefully(s1.server_id)
    encrypted1, unencrypted1 = list_hint_segments(s1_hints_dir, s2_host_id)
    assert unencrypted1, "No unencrypted hint segments"
    assert not encrypted1, f"Unexpected encrypted hint segments: {encrypted1}"
    await manager.server_update_config(s1.server_id, config_options={
        "system_info_encryption": {
            "enabled": True,
            "key_provider": "LocalFileSystemKeyProviderFactory",
        },
    } | LocalFileSystemKeyProviderFactory(tmpdir).configuration_parameters())
    await manager.server_start(s1.server_id)
    cql = await manager.get_cql_exclusive(s1)

    await write_hints(range(row_count, 2 * row_count))

    # Stop s1 to check which hint segments store the hints.
    await manager.server_stop_gracefully(s1.server_id)
    encrypted2, unencrypted2 = list_hint_segments(s1_hints_dir, s2_host_id)
    assert unencrypted2, "The unencrypted hint segments are gone"
    assert encrypted2, "No encrypted hint segments"
    assert unencrypted1 == unencrypted2, "The set of unencrypted segments has changed"

    await manager.server_start(s1.server_id)
    await manager.server_start(s2.server_id)
    await wait_until_hints_are_sent_from(manager, [s1], 2 * row_count)

    await assert_rows_present(manager, [s2], "ks.t", "pk", list(range(2 * row_count)))


@pytest.mark.skip_mode(mode="release", reason="error injections and the hinted handoff test API aren't available in release mode")
async def test_hints_removenode(manager: ScyllaClusterManager):
    """
    Hints addressed to a node that is removed from the cluster with removenode must be drained
    to the new owners of the data instead of being dropped.
    """
    cmdline = ["--logger-log-level", "hints_manager=trace"]
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    s1, _, s3 = await manager.servers_add(3, cmdline=cmdline, config=config, property_file={"dc": "dc1", "rack": "rack1"})

    s3_host_id = await manager.get_host_id(s3.server_id)
    s1_hints_dir = await get_hints_dir(manager, s1)

    cql = await manager.get_cql_exclusive(s1)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")

    await manager.server_stop_gracefully(s3.server_id)
    await manager.others_not_see_server(s3.ip_addr)

    row_count = 50
    stmt = cql.prepare("INSERT INTO ks.t (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ANY
    await gather_safely(*[cql.run_async(stmt, (pk, pk + 1)) for pk in range(row_count)])

    await settle_and_flush_hints(manager, [s1])
    written = await get_hint_metrics(manager.metrics, s1.ip_addr, "written")
    assert written > 0

    await manager.remove_node(s1.server_id, s3.server_id)
    await wait_until_hints_are_sent_from(manager, [s1], written)

    await wait_for_hint_dir_removed(s1_hints_dir, s3_host_id)

    rows = await cql.run_async("SELECT * FROM ks.t")
    results = set((row.pk, row.v) for row in rows)
    expected = set((pk, pk + 1) for pk in range(row_count))
    assert results == expected, f"Mismatch: {results} vs. {expected}"


@pytest.mark.skip_mode(mode="release", reason="error injections aren't enabled in release mode")
async def test_hints_basic_check(manager: ScyllaClusterManager):
    """
    The most basic scenario: a write performed while a replica is down must reach that replica
    once it comes back, and it must reach it through a hint - which is verified by reading the
    row from that replica alone.
    """
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    s1, s2 = await manager.servers_add(2, config=config, auto_rack_dc="dc1")

    s1_hints_dir = await get_hints_dir(manager, s1)
    s2_host_id = await manager.get_host_id(s2.server_id)

    cql = await manager.get_cql_exclusive(s1)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")

    await pause_servers(manager, [s2], [s1])

    await cql.run_async(SimpleStatement("INSERT INTO ks.t (pk, v) VALUES (0, 1)",
                                        consistency_level=ConsistencyLevel.ONE))
    await settle_and_flush_hints(manager, [s1])
    assert hint_dir_exists(s1_hints_dir, s2_host_id)

    written = await get_hint_metrics(manager.metrics, s1.ip_addr, "written")
    assert written > 0

    await unpause_servers(manager, [s2], [s1])
    await wait_until_hints_are_sent_from(manager, [s1], written)

    cql = await manager.get_cql_exclusive(s2)
    await manager.server_stop_gracefully(s1.server_id)

    rows = list(await cql.run_async(SimpleStatement("SELECT v FROM ks.t WHERE pk = 0",
                                                    consistency_level=ConsistencyLevel.ONE)))
    assert rows == [(1,)], "The hint was not replayed to the node that was down"


@pytest.mark.skip_mode(mode="release", reason="error injections aren't enabled in release mode")
async def test_hints_counter(manager: ScyllaClusterManager):
    """
    Counter updates must be replayed correctly from hints, both when the hint's target is still
    a replica for the mutation ("regular" hints) and when a topology change has made it stop
    being one ("orphaned" hints) - the two use different code paths when being sent. Counters
    are not idempotent, so an incorrectly replayed hint is immediately visible in the values.
    """
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    s1, s2 = await manager.servers_add(2, config=config, auto_rack_dc="dc1")

    cql = await manager.get_cql_exclusive(s1)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', "
                        "'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.tbl (pk int PRIMARY KEY, c counter) WITH speculative_retry = 'NONE'")

    await pause_servers(manager, [s2], [s1])

    # Counter updates need at least CL=ONE, they can't use CL=ANY.
    stmt = cql.prepare("UPDATE ks.tbl SET c = c + ? WHERE pk = ?")
    stmt.consistency_level = ConsistencyLevel.ONE
    expected = {pk: 100 * pk for pk in range(100)}
    await gather_safely(*[cql.run_async(stmt, (value, pk)) for pk, value in expected.items()])
    await settle_and_flush_hints(manager, [s1])

    await manager.api.enable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay", one_shot=False)

    logger.info("Unpausing s2...")
    await unpause_servers(manager, [s2], [s1])

    # The new node makes some of the stored hints orphaned.
    logger.info("Adding s3...")
    s3 = await manager.server_add(property_file=s2.property_file())

    logger.info("Restarting s1 with hinted handoff enabled...")
    await manager.api.disable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay")
    await manager.servers_see_each_other([s1, s2, s3])

    async def hints_sent() -> bool | None:
        sent = await get_hint_metrics(manager.metrics, s1.ip_addr, "sent_total")
        return True if sent and sent >= len(expected) else None
    await wait_for(hints_sent, time.time() + 60)

    # We want to check that hints for counters are sent correctly.
    # At this point, there should be 100 hints sent from node1 and node2.
    # There was a topology change between hints storing and sending, so
    # node2 might no longer be a replica for some of them (those hints are
    # orphaned in a sense). Non-orphaned and orphaned hints use a slightly
    # different code path for sending and we want to test them both.
    #
    # We can check if values written by both paths have sensible values
    # by stopping node1 and reading with CL=ONE.
    # - Rows with nodes 1 & 2 as replicas were written to node2
    #   by non-orphaned hints. We will read those rows from node2 only,
    #   because node1 is down.
    # - Rows with nodes 1 & 3 as replicas were written to node3
    #   by orphaned hints. If they were sent incorrectly, they
    #   will overwrite what node3 previously had. We will read
    #   those rows from node3 only, because node1 is down.
    # - Rows with nodes 2 & 3 as replicas will be read from either node2
    #   or node3. They should have correct value, but it won't be obvious
    #   from which node the value came if it is incorrect.
    await manager.server_stop_gracefully(s1.server_id)

    cql = await manager.get_cql_exclusive(s3)
    rows = await cql.run_async(SimpleStatement(
        "SELECT * FROM ks.tbl",
        consistency_level=ConsistencyLevel.ONE))
    result = {row.pk: row.c for row in rows}
    assert result == expected


@pytest.mark.skip_mode(mode="release", reason="error injections and the hinted handoff test API aren't available in release mode")
async def test_hints_decom(manager: ScyllaClusterManager):
    """
    Verify that hints are drained when a target for hints is decommissioned.
    """
    cmdline = ["--logger-log-level", "hints_manager=trace:storage_proxy=trace"]
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    s1, s2, s3 = await manager.servers_add(3, cmdline=cmdline, config=config, property_file={"dc": "dc1", "rack": "r1"})

    # The rows are checked on s1 and s2 one by one, so tablets mustn't migrate
    # between them. Decommission still drains the tablets of s3.
    await manager.disable_tablet_balancing()

    s1_hints_dir = await get_hints_dir(manager, s1)
    s2_hints_dir = await get_hints_dir(manager, s2)
    s3_host_id = await manager.get_host_id(s3.server_id)

    cql = await manager.get_cql_exclusive(s1)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', "
                        "'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks.tbl (pk int PRIMARY KEY, v int)")

    await pause_servers(manager, [s3], [s1, s2])

    row_count = 50
    await gather_safely(*[cql.run_async(SimpleStatement(
        f"INSERT INTO ks.tbl (pk, v) VALUES ({i}, {i + 1})",
        consistency_level=ConsistencyLevel.ANY
    )) for i in range(row_count)])

    await settle_and_flush_hints(manager, [s1])
    written = await get_hint_metrics(manager.metrics, s1.ip_addr, "written")
    assert written > 0

    log = await manager.server_open_log(s1.server_id)
    mark = await log.mark()

    await unpause_servers(manager, [s3], [s1, s2])
    await manager.servers_see_each_other([s1, s2, s3])

    await manager.decommission_node(s3.server_id)
    await log.wait_for(f"Draining starts for {s3_host_id}", from_mark=mark)
    await wait_until_hints_are_sent_from(manager, [s1], written)
    await log.wait_for(f"drain_for: finished draining {s3_host_id}", from_mark=mark)

    # Make sure all rows are present.
    await assert_rows_present(manager, [s1, s2], "ks.tbl", "pk", list(range(row_count)))

    await gather_safely(wait_for_hint_dir_removed(s1_hints_dir, s3_host_id),
                        wait_for_hint_dir_removed(s2_hints_dir, s3_host_id))


@pytest.mark.skip_mode(mode="release", reason="error injections and the hinted handoff test API aren't available in release mode")
async def test_hints_dont_revive(manager: ScyllaClusterManager):
    """
    A hint carries the timestamp of the original write, so replaying it after the row has been
    deleted must not resurrect the row.
    """
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    s1, s2 = await manager.servers_add(2, config=config, auto_rack_dc="dc1")

    cql = await manager.get_cql_exclusive(s1)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")

    await manager.server_stop_gracefully(s2.server_id)
    await manager.others_not_see_server(s2.ip_addr)

    await cql.run_async(SimpleStatement("INSERT INTO ks.t (pk, v) VALUES (0, 1)",
                                        consistency_level=ConsistencyLevel.ONE))
    await settle_and_flush_hints(manager, [s1])
    s1_written = await get_hint_metrics(manager.metrics, s1.ip_addr, "written")
    assert s1_written > 0

    await manager.server_stop_gracefully(s1.server_id)
    await manager.server_start(s2.server_id)

    cql = await manager.get_cql_exclusive(s2)
    await cql.run_async(SimpleStatement("DELETE FROM ks.t WHERE pk = 0",
                                        consistency_level=ConsistencyLevel.ONE))
    await settle_and_flush_hints(manager, [s2])
    s2_written = await get_hint_metrics(manager.metrics, s2.ip_addr, "written")
    assert s2_written > 0

    await manager.server_start(s1.server_id)
    await wait_until_hints_are_sent_from(manager, [s1], s1_written)
    await wait_until_hints_are_sent_from(manager, [s2], s2_written)

    await manager.server_stop_gracefully(s1.server_id)
    results = await cql.run_async(SimpleStatement(
        "SELECT * FROM ks.t WHERE pk = 0",
        consistency_level=ConsistencyLevel.ONE))
    assert len(results) == 0

    await manager.server_stop_gracefully(s2.server_id)
    await manager.server_start(s1.server_id)

    cql = await manager.get_cql_exclusive(s1)
    results = await cql.run_async(SimpleStatement(
        "SELECT * FROM ks.t WHERE pk = 0",
        consistency_level=ConsistencyLevel.ONE))
    assert len(results) == 0


async def validate_max_hinted_handoff_concurrency(manager: ScyllaClusterManager, server: ServerInfo,
                                                  expected_value: int) -> None:
    value = await manager.api.client.get_json("/v2/config/max_hinted_handoff_concurrency",
                                              host=server.ip_addr, port=10_000)
    assert int(value) == expected_value, \
        f"expected max_hinted_handoff_concurrency to be {expected_value} on {server.ip_addr}, got {value}"


@pytest.mark.skip_mode(mode="release", reason="error injections and the hinted handoff test API aren't available in release mode")
@pytest.mark.parametrize("max_hinted_handoff_concurrency,cmdline", [
    (0, None),
    (64, None),
    (128, ["--max-hinted-handoff-concurrency=128"]),
])
async def test_support_max_hh_concurrency_param(manager: ScyllaClusterManager,
                                                max_hinted_handoff_concurrency: int,
                                                cmdline: list[str] | None):
    """
    The max_hinted_handoff_concurrency option must be readable through the config REST API
    whether it's left at its default, set in scylla.yaml, or passed on the command line, and
    hints must still be delivered when the concurrency is capped.
    """
    # 0 is the default and means "8 * shard_count", so it's deliberately left unset.
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    if cmdline is None and max_hinted_handoff_concurrency != 0:
        config["max_hinted_handoff_concurrency"] = max_hinted_handoff_concurrency

    servers = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc1")
    s1, s2 = servers

    await gather_safely(*[validate_max_hinted_handoff_concurrency(manager, srv, max_hinted_handoff_concurrency) for srv in servers])

    cql = await manager.get_cql_exclusive(s2)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")

    await pause_servers(manager, [s1], [s2])

    row_count = 100
    stmt = cql.prepare("INSERT INTO ks.t (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ONE
    await gather_safely(*[cql.run_async(stmt, (pk, pk + 1)) for pk in range(row_count)])
    await settle_and_flush_hints(manager, [s2])

    await unpause_servers(manager, [s1], [s2])

    await wait_until_hints_are_sent_from(manager, [s2], expected_count=row_count)

    await assert_rows_present(manager, [s1], "ks.t", "pk", range(row_count))


async def test_ignore_invalid_hint_directories(manager: ScyllaClusterManager):
    """
    A directory whose name is invalid must be ignored by the hint manager - both
    by the periodic scan and when the host filter changes - and it must be left
    untouched on disk.
    """
    hint_dir_name = "gibberish_name"

    server = await manager.server_add(cmdline=["--logger-log-level", "hints_resource_manager=trace"])
    hints_dir = await get_hints_dir(manager, server)

    artificial_dir = os.path.join(hints_dir, "0", hint_dir_name)
    os.makedirs(artificial_dir, exist_ok=True)
    with open(os.path.join(artificial_dir, "gibberish_hint_file"), "w") as f:
        f.write("Some random content for the file")

    log = await manager.server_open_log(server.server_id)

    await log.wait_for(f"Encountered a hint directory of invalid name while scanning: {hint_dir_name}", timeout=60)
    assert list_hint_target_dirs(hints_dir) == {hint_dir_name}

    # Changing the DCs hints may be sent to forces the shard hint managers to redo their scan.
    mark = await log.mark()
    await update_hh_enabled_via_http_api(manager, server, "some_dc")
    await log.wait_for(f"Encountered a hint directory of invalid name while changing the host filter: "
                       f"{hint_dir_name}", from_mark=mark, timeout=60)
    assert list_hint_target_dirs(hints_dir) == {hint_dir_name}


@pytest.mark.skip_mode(mode="release", reason="error injections and the hinted handoff test API aren't available in release mode")
async def test_hints_switch_config_in_runtime_via_http_api(manager: ScyllaClusterManager):
    """
    Enabling, disabling and DC-filtering hinted handoff through the HTTP API must take effect
    at runtime, on every shard.
    Ref: https://github.com/scylladb/scylla/issues/5634
    """
    # Hinted handoff must not be set on the command line: a command line option always overrides
    # the configuration file and would prevent the option from being reloaded at runtime.
    # Multiple shards are used so that we also check that the filtering is updated on all of them.
    cmdline = ["--smp", "3", "--logger-log-level", "hints_manager=trace"]
    config = {"hinted_handoff_enabled": "false",
              "error_injections_at_startup": ["decrease_hints_flush_period"]}
    s1, s2, s3 = await manager.servers_add(3, cmdline=cmdline, config=config, property_file=[
        {"dc": "dc1", "rack": "rack1"},
        {"dc": "dc2", "rack": "rack1"},
        {"dc": "dc3", "rack": "rack1"}])

    keys_enabled = list(range(50))
    keys_disabled = list(range(50, 100))
    keys_dc3_only = list(range(100, 150))
    expected_hints = 0

    cql = await manager.get_cql_exclusive(s1)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = "
                        "{'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 1, 'dc3': 1}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")

    await pause_servers(manager, [s2, s3], [s1])

    stmt = cql.prepare("INSERT INTO ks.t (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ONE

    async def insert(keys) -> None:
        await gather_safely(*[cql.run_async(stmt, (key, key + 1)) for key in keys])

    await update_hh_enabled_via_http_api(manager, s1, "true")
    await insert(keys_enabled)
    # Each write generates a hint for the dc2 replica and one for the dc3 replica.
    expected_hints += 2 * len(keys_enabled)

    await update_hh_enabled_via_http_api(manager, s1, "false")
    await insert(keys_disabled)
    # No hints should be generated at all.

    # The extra dummy DCs also exercise the parsing of the comma-separated list.
    await update_hh_enabled_via_http_api(manager, s1, ",".join([s3.datacenter, "some-dc", "some-other-dc"]))
    await insert(keys_dc3_only)
    expected_hints += len(keys_dc3_only)
    await settle_and_flush_hints(manager, [s1])

    await unpause_servers(manager, [s2, s3], [s1])

    await update_hh_enabled_via_http_api(manager, s1, "true")
    await wait_until_hints_are_sent_from(manager, [s1], expected_hints)

    await assert_rows_present(manager, [s2], "ks.t", "pk", keys_enabled)
    await assert_rows_not_present(manager, [s2], "ks.t", "pk", keys_disabled)
    await assert_rows_not_present(manager, [s2], "ks.t", "pk", keys_dc3_only)

    await assert_rows_present(manager, [s3], "ks.t", "pk", keys_enabled)
    await assert_rows_not_present(manager, [s3], "ks.t", "pk", keys_disabled)
    await assert_rows_present(manager, [s3], "ks.t", "pk", keys_dc3_only)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_hintedhandoff_sync_point_api(manager: ScyllaClusterManager):
    """
    Tests the HTTP API for hint sync points.
    Hint sync points allow to wait until all current hints are sent
    between two specified sets of nodes: sources and destinations.

    There are four subtests:
    - Check that waiting for a point finishes after all waited on hints are replayed
    - Check that waiting for a point aborts when the waiting node shuts down, and that the point
      still works after the node is restarted with a different number of shards
    - Check that waiting for a point created on another node is forbidden
    - Check that waiting for a point works when the waiting node is being decommissioned
    """

    async def get_sync_point() -> str:
        await settle_and_flush_hints(manager, [s1])
        sync_point_id = await create_sync_point(manager.api.client, s1.ip_addr, target_hosts=s2.ip_addr)
        assert isinstance(sync_point_id, str)
        logger.info(f"Created a sync point on {s1.server_id} / {s1.ip_addr}: {sync_point_id}")
        return sync_point_id

    async def wait_for_sync_point(server: ServerInfo, sync_point_id: str, timeout: int, expect: str) -> None:
        logger.info(f"Waiting for a sync point on {server.server_id} / {server.ip_addr}: {sync_point_id}")
        params = {"id": sync_point_id, "timeout": str(timeout)}

        status = None
        try:
            status = await manager.api.client.get_json("/hinted_handoff/sync_point", host=server.ip_addr,
                                                       port=10_000, params=params)
            if expect == "FAILED":
                pytest.fail(f"Expected waiting for the sync point to fail, but got: {status}")
            assert status == expect
            logger.debug(f"Got status {status}, which was expected")
        except HTTPError as e:
            if expect == "FAILED":
                logger.debug(f"Got the expected failure: {e}")
            else:
                pytest.fail(f"Got unexpected failure: {e}")

    config = {"error_injections_at_startup": ["decrease_hints_flush_period"],
              # The load balancer doesn't know the capacity of a restarted node until the next refresh
              # of the load stats. Until then, it can't drain the node being decommissioned (60s by default).
              "tablet_load_stats_refresh_interval_in_seconds": 1}
    s1, s2 = await manager.servers_add(2, cmdline=["--smp", "2", "--logger-log-level", "hints_manager=trace"],
                                       config=config, property_file={"dc": "dc1", "rack": "r1"})

    # The rows are checked on s1 and s2 one by one, so tablets mustn't migrate
    # between them. Decommission still drains the tablets of s2 in subtest 4.
    await manager.disable_tablet_balancing()

    # We are using RF=1, so roughly half of the writes will be written as hints
    keys1 = list(range(50))
    keys2 = list(range(50, 100))
    # Nothing is written for subtest 3
    keys4 = list(range(100, 150))

    cql = await manager.get_cql_exclusive(s1)
    logger.info("Creating a keyspace...")
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")

    logger.info("Creating a table...")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")

    stmt = cql.prepare("INSERT INTO ks.t (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ANY

    async def insert(keys) -> None:
        await gather_safely(*[cql.run_async(stmt, (key, key + 1)) for key in keys])

    logger.info("SUBTEST 1: Create a hint sync point, unpause hint replay and wait until they are replayed to the end")

    logger.info("Pausing s2...")
    await pause_servers(manager, [s2], [s1])

    logger.info("Pause hint replay on s1")
    await manager.api.enable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay", one_shot=False)

    logger.info(f"Inserting {len(keys1)} keys...")
    await insert(keys1)

    logger.info("Unpausing s2...")
    await unpause_servers(manager, [s2], [s1])

    logger.info("Create hint sync point")
    sync_point_id = await get_sync_point()

    logger.info("Check that the sync point is not immediately resolved (because hint replay is paused)")
    await wait_for_sync_point(s1, sync_point_id, 0, expect="IN_PROGRESS")

    logger.info("Start waiting for the point, asynchronously, with infinite timeout")
    fut = asyncio.create_task(wait_for_sync_point(s1, sync_point_id, -1, expect="DONE"))

    logger.info("Unpause hint replay on s1")
    await manager.api.disable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay")

    # Waiting should resolve soon - successfully
    logger.info("Join with the future waiting for the point")
    await asyncio.wait_for(fut, timeout=60)

    logger.info("Check that the sync point still returns success")
    await wait_for_sync_point(s1, sync_point_id, 0, expect="DONE")

    logger.info("Verifying that hints replayed all of the data...")
    await assert_rows_present(manager, [s1, s2], "ks.t", "pk", keys1)

    logger.info("SUBTEST 2: Create a hint sync point, shutdown the waiting node and observe the failure, "
                "then restart the node with a different shard count and wait until hints are replayed")

    logger.info("Pausing s2...")
    await pause_servers(manager, [s2], [s1])

    logger.info("Pause hint replay on s1")
    await manager.api.enable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay", one_shot=False)

    logger.info(f"Inserting {len(keys2)} keys...")
    await insert(keys2)

    logger.info("Unpausing s2...")
    await unpause_servers(manager, [s2], [s1])

    logger.info("Create hint sync point...")
    sync_point_id = await get_sync_point()

    # Asynchronously wait, indefinitely
    logger.info("Start waiting for the point, asynchronously, with infinite timeout")
    fut = asyncio.create_task(wait_for_sync_point(s1, sync_point_id, -1, expect="FAILED"))

    logger.info("Stopping s1...")
    await manager.server_stop_gracefully(s1.server_id)

    logger.info("Join with the future waiting for the point")
    await asyncio.wait_for(fut, timeout=60)

    # Reducing the shard count with tablets isn't supported yet (#16739), so increase it.
    logger.info("Starting s1 with SMP=3...")
    await manager.server_update_cmdline(s1.server_id, ["--smp", "3", "--logger-log-level", "hints_manager=trace"])
    await manager.server_start(s1.server_id)
    await manager.servers_see_each_other([s1, s2])
    cql = await manager.get_cql_exclusive(s1)
    # We need to re-prepare the statement after restarting the node.
    stmt = cql.prepare("INSERT INTO ks.t (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ANY

    # Error injections are reset on restart, so hint replay is unpaused at this point.

    logger.info("Wait until all hints are successfully replayed...")
    await wait_for_sync_point(s1, sync_point_id, 60, expect="DONE")

    logger.info("Verifying that hints replayed all of the data...")
    await assert_rows_present(manager, [s1, s2], "ks.t", "pk", keys2)

    logger.info("SUBTEST 3: Create a hint sync point and try to use it on another node - should fail")

    logger.info("Create hint sync point on s1")
    sync_point_id = await get_sync_point()

    logger.info("Try waiting for the point on s2 - should fail")
    await wait_for_sync_point(s2, sync_point_id, 0, expect="FAILED")

    logger.info("SUBTEST 4: Create a hint sync point and decommission the target node - waiting should succeed")

    logger.info("Pausing s2...")
    await pause_servers(manager, [s2], [s1])

    logger.info("Pause hint replay on s1")
    await manager.api.enable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay", one_shot=False)

    logger.info(f"Inserting {len(keys4)} keys...")
    await insert(keys4)

    logger.info("Unpausing s2...")
    await unpause_servers(manager, [s2], [s1])

    logger.info("Create hint sync point on s1")
    sync_point_id = await get_sync_point()

    logger.info("Decommissioning s2...")
    await manager.decommission_node(s2.server_id)

    logger.info("Check that the sync point is not yet resolved (because hint replay is paused)")
    await wait_for_sync_point(s1, sync_point_id, 0, expect="IN_PROGRESS")

    logger.info("Start waiting for the point, asynchronously, with infinite timeout")
    fut = asyncio.create_task(wait_for_sync_point(s1, sync_point_id, -1, expect="DONE"))

    logger.info("Unpause hint replay on s1")
    await manager.api.disable_injection(s1.ip_addr, "hinted_handoff_pause_hint_replay")

    # Waiting should resolve soon - successfully
    logger.info("Join with the future waiting for the point")
    await asyncio.wait_for(fut, timeout=60)

    logger.info("Verifying that hints replayed all of the data...")
    # s2 is gone, so all of the rows must have ended up on s1.
    await assert_rows_present(manager, [s1], "ks.t", "pk", keys4)


@pytest.mark.skip_mode(mode="release", reason="error injections and the hinted handoff test API aren't available in release mode")
async def test_hint_storage_proxy_metrics(manager: ScyllaClusterManager):
    """
    The hint metrics of the sender and of the receiver must agree: what the sender counts as
    sent must be what the receiver counts as received, both in hints and in bytes.
    """
    sent_total_metric = "scylla_hints_manager_sent_total"
    sent_bytes_total_metric = "scylla_hints_manager_sent_bytes_total"
    received_total_metric = "scylla_storage_proxy_replica_received_hints_total"
    received_bytes_total_metric = "scylla_storage_proxy_replica_received_hints_bytes_total"

    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    s1, s2 = await manager.servers_add(2, config=config, auto_rack_dc="dc1")

    cql = await manager.get_cql_exclusive(s1)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")

    await pause_servers(manager, [s2], [s1])

    await cql.run_async(SimpleStatement("INSERT INTO ks.t (pk, v) VALUES (0, 1)",
                                        consistency_level=ConsistencyLevel.ONE))
    await settle_and_flush_hints(manager, [s1])
    written = await get_hint_metrics(manager.metrics, s1.ip_addr, "written")
    assert written > 0

    await unpause_servers(manager, [s2], [s1])
    await wait_until_hints_are_sent_from(manager, [s1], written)

    sent = await get_hint_metrics(manager.metrics, s1.ip_addr, "sent_total")

    async def metrics_agree():
        received = await get_metric(manager.metrics, s2.ip_addr, received_total_metric)
        return True if sent == received else None
    await wait_for(metrics_agree, time.time() + 60)

    [sent_total, sent_bytes_total, received_total, received_bytes_total] = await gather_safely(*[
        get_metric(manager.metrics, s1.ip_addr, sent_total_metric),
        get_metric(manager.metrics, s1.ip_addr, sent_bytes_total_metric),
        get_metric(manager.metrics, s2.ip_addr, received_total_metric),
        get_metric(manager.metrics, s2.ip_addr, received_bytes_total_metric)
    ])

    logger.info(f"Sent hint count     : {sent_total}")
    logger.info(f"Sent hint size      : {sent_bytes_total}")
    logger.info(f"Received hint count : {received_total}")
    logger.info(f"Received hint size  : {received_bytes_total}")

    assert sent_total is not None and sent_total > 0
    assert sent_bytes_total is not None and sent_bytes_total > 0

    assert sent_total == received_total
    assert sent_bytes_total == received_bytes_total


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_hint_retransmission_keeps_column_mappings(manager: ScyllaClusterManager):
    """
    This test reproduces: https://github.com/scylladb/scylladb/issues/4122.

    A commitlog segment encodes the schema - and with it the column mapping - only in the
    *first* entry written for a given schema version, see `_known_schema_versions` in
    db/commitlog/commitlog.cc. When sending a segment fails partway through, `hint_sender`
    remembers the position of the first hint that failed and retries the segment from there
    (`_last_not_complete_rp`). The entries it re-reads carry no column mapping of their own,
    so the mapping learnt during the previous attempt must survive the retry in
    `_last_schema_ver_to_column_mapping`. Before the fix that cache was dropped between
    attempts, `get_column_mapping()` threw `no_column_mapping`, and the affected hints were
    silently dropped and only accounted for in `scylla_hints_manager_discarded`.

    Reproducing that requires the segment to be retransmitted from a position *past* the
    entry holding the column mapping, i.e. some hints of the segment must be applied before
    the rest fail. The test arranges exactly that:
      1. node2 is paused and hints for it accumulate on node1 while replay is paused,
      2. node2 is unpaused with hint application blocked on an error injection, so that we
         decide which hints get applied,
      3. the first hint of the segment - the one whose entry carries the column mapping - is
         let through,
      4. applying a hint is then made to fail on node2, which aborts the segment and makes
         node1 record a resume position in the middle of it,
      5. hints are let through again and the segment is retransmitted from that position.

    Hint replay is paused while node2's injection is reconfigured. That does not stop a hint
    that is already past the pause check, so the prefix let through in step 3 may be one hint
    longer than intended, but the send concurrency of 1 keeps it at that.
    """
    # Enough hints for the segment to still hold unsent ones once the first ones are applied.
    row_count = 50

    # A single shard means a single hint_sender, so the segment we interrupt is the one that
    # gets retransmitted.
    cmdline = ["--smp=1", "--logger-log-level", "hints_manager=trace"]
    config = {
        # This test relies on the fact that hinted handoff limits the number
        # of hints that can be sent at a time. Set it explicitly.
        #
        # We set it to 1 to avoid problems with mixed results: if we set
        # concurrency to, say, 10, some of the sent hints could succeed,
        # while others fail. If the first hint in the segment failed,
        # then when we started retrying to send the hints, we'd read the
        # segment from the very beginning. That would defeat the point.
        "max_hinted_handoff_concurrency": 1,
        # Make hints replayable quickly.
        "error_injections_at_startup": ["decrease_hints_flush_period"]
    }
    node1, node2 = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc")

    table = "ks.tbl"
    ks_name, cf_name = table.split(".")

    cql = await manager.get_cql_exclusive(node1)
    await cql.run_async(f"CREATE KEYSPACE {ks_name} WITH replication = "
                        f"{{'class': 'NetworkTopologyStrategy', 'replication_factor': 2}}")
    await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v int)")

    logger.info("Pausing node 2 so that every write stores a hint on node 1")
    await pause_servers(manager, [node2], [node1])

    # Replay must not start before we are able to control which hints get applied.
    await manager.api.enable_injection(node1.ip_addr, "hinted_handoff_pause_hint_replay", one_shot=False)

    logger.info(f"Writing {row_count} rows with CL=ONE")
    stmt = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ONE
    await gather_safely(*(cql.run_async(stmt, [i, i + 1]) for i in range(row_count)))

    await settle_and_flush_hints(manager, [node1])
    written = await get_hint_metrics(manager.metrics, node1.ip_addr, "written")
    assert written > 0

    logger.info("Unpausing node 2 with hint application blocked on an injection")
    await unpause_servers(manager, [node2], [node1])
    await manager.api.enable_injection(node2.ip_addr, "database_apply", one_shot=False,
                                       parameters={"ks_name": ks_name, "cf_name": cf_name, "what": "wait"})

    node1_log, node2_log = await gather_safely(*[
        asyncio.create_task(manager.server_open_log(node1.server_id)),
        asyncio.create_task(manager.server_open_log(node2.server_id))])
    node2_mark = await node2_log.mark()

    logger.info("Resuming hint replay")
    await manager.api.disable_injection(node1.ip_addr, "hinted_handoff_pause_hint_replay")

    # The first hint is the one that carries the column mapping.
    logger.info("Waiting for the first hint to reach node 2")
    await node2_log.wait_for("database_apply: wait", from_mark=node2_mark)

    # Pause the sender again. The injection is checked once per hint, right before it's sent,
    # so this does not stop the hints that are already past that check: the first one is
    # blocked on node 2, and the second one may already be waiting for the send budget the
    # first one holds. It does stop the third one: the budget is not released until the
    # second hint has been sent, and by then this injection is enabled again.
    await manager.api.enable_injection(node1.ip_addr, "hinted_handoff_pause_hint_replay", one_shot=False)

    node2_mark = await node2_log.mark()
    logger.info("Letting the hint that carries the column mapping through")
    await manager.api.disable_injection(node2.ip_addr, "database_apply")
    await node2_log.wait_for("database_apply: done", from_mark=node2_mark)

    # The first hint - the one whose entry carries the column mapping - has been sent by now.
    # The second one may have been sent too, as described above, but nothing beyond it, so
    # the segment still holds hints that have to be retransmitted.
    await wait_until_hints_are_sent_from(manager, [node1], expected_count=1)
    sent = await get_hint_metrics(manager.metrics, node1.ip_addr, "sent_total")
    assert sent <= 2, f"More hints were sent than expected: {sent}"

    # From now on applying a hint fails on node2, so the rest of the segment cannot be sent.
    logger.info("Making the remaining hints fail on node 2")
    await manager.api.enable_injection(node2.ip_addr, "database_apply", one_shot=False,
                                       parameters={"ks_name": ks_name, "cf_name": cf_name, "what": "throw"})

    node1_mark = await node1_log.mark()
    await manager.api.disable_injection(node1.ip_addr, "hinted_handoff_pause_hint_replay")

    # hint_sender logs this when it gives up on a segment and records where to resume it.
    logger.info("Waiting for the segment to be aborted mid-way")
    await node1_log.wait_for("Error while sending hints from", from_mark=node1_mark)

    logger.info("Letting hints through again - the segment is retransmitted from the recorded position")
    await manager.api.disable_injection(node2.ip_addr, "database_apply")

    await wait_until_hints_are_sent_from(manager, [node1], expected_count=written)

    discarded = await get_hint_metrics(manager.metrics, node1.ip_addr, "discarded")
    assert discarded == 0, f"{discarded} hints were discarded while retransmitting the segment"

    # The metric above is the direct regression check. Verify the data as well so that the
    # test keeps its meaning if hints ever get lost without being accounted as discarded.
    logger.info("Verifying that node 2 received all the rows")
    await manager.server_stop_gracefully(node1.server_id)
    cql = await manager.get_cql_exclusive(node2)
    rows = await cql.run_async(SimpleStatement(f"SELECT pk, v FROM {table}",
                                                consistency_level=ConsistencyLevel.ONE))
    assert sorted((row.pk, row.v) for row in rows) == [(i, i + 1) for i in range(row_count)]


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_corrupted_segment(manager: ScyllaClusterManager):
    """
    A corrupted segment is detected and removed. Hints that can be delivered
    are still delivered.
    """
    # Use one shard so that all hints land in the same segment.
    cmdline = ["--smp=1", "--logger-log-level", "hints_manager=debug"]
    # Speed up the test.
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    node1, node2 = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc1")

    hints_dir = await get_hints_dir(manager, node1)
    host_id = await manager.get_host_id(node2.server_id)

    cql = await manager.get_cql_exclusive(node1)
    await cql.run_async("CREATE KEYSPACE ks WITH replication = "
                        "{'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.tbl (pk int PRIMARY KEY, v int)")

    await manager.server_stop_gracefully(node2.server_id)
    await manager.others_not_see_server(node2.ip_addr)

    stmt = cql.prepare("INSERT INTO ks.tbl (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ONE

    # This should be enough to generate at least two sectors.
    row_count = 1000
    await gather_safely(*[cql.run_async(stmt, (key, key)) for key in range(row_count)])
    await wait_until_hint_writing_settled(manager, [node1])
    written = await get_hint_metrics(manager.metrics, node1.ip_addr, "written")
    assert written > 0, "No hints have been written"

    await manager.server_stop_gracefully(node1.server_id)
    _, segments = list_hint_segments(hints_dir, host_id)
    assert len(segments) > 0, "No segments present on disk"

    # Pick the first segment to be replayed.
    segments = sorted(segments, key=get_hint_segment_id)
    logger.info(f"Found {len(segments)} segments: {segments}")
    # The segment must contain enough data. Otherwise, corrupting it could be
    # useless for the purpose of this test.
    eligible_segments = [segment for segment in segments if commitlog_sector_has_data(segment, 1)]
    assert len(eligible_segments) > 0, "No segment has enough data"

    victim_segment = eligible_segments[0]
    corrupt_commitlog_segment(victim_segment)

    # Remove other segments. There's no point in trying to send them.
    # Note that a hint cannot span multiple segments.
    redundant_segments = [segment for segment in segments if segment != victim_segment]
    if len(redundant_segments) > 0:
        logger.info(f"Removing redundant segments: {redundant_segments}. Leaving: {victim_segment}")
        for segment in redundant_segments:
            os.remove(segment)
        logger.info(f"All redundant segments removed: {redundant_segments}")
    else:
        logger.info(f"No redundant segments. Working with: {victim_segment}")

    await manager.server_start(node1.server_id)

    log = await manager.server_open_log(node1.server_id)
    mark = await log.mark()

    await manager.server_start(node2.server_id)

    # Wait for hint sender to notice the corruption.
    victim_filename = re.escape(os.path.basename(victim_segment))
    await log.wait_for(f"Segment error in .*{victim_filename}",
                       f"Corrupted segment .*{victim_filename} has been deleted",
                       from_mark=mark)

    all_metrics = await get_all_hint_metrics(manager.metrics, node1.ip_addr)
    corrupted_files = all_metrics["corrupted_files"]
    sent_total = all_metrics["sent_total"]
    send_errors = all_metrics["send_errors"]
    assert corrupted_files == 1, f"Unexpected value of corrupted_files metric: {corrupted_files}"
    assert sent_total > 0, "No hint has been sent"

    # Make sure the segment is really gone.
    assert not os.path.isfile(victim_segment)

    # Verify that node 2 received the hints that node 1 sent.
    row_count = len(await get_stored_keys(manager, node2, "ks.tbl", "pk"))

    if send_errors == 0:
        assert row_count == sent_total, f"Unexpected number of rows: {row_count} vs. {sent_total}"
    else:
        # If sending a hint failed, hint sender retried the segment starting from that hint,
        # so some of the hints following it might have been sent twice and counted
        # in sent_total twice.
        assert 0 < row_count <= sent_total, \
            f"Unexpected number of rows: {row_count} vs. {sent_total} ({send_errors} send errors)"


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_corrupted_segment_hint_fails_before_corruption(manager: ScyllaClusterManager):
    """
    Reproducer of SCYLLADB-4294.

    If sending a hint fails before hint_sender runs into the corruption of its segment,
    the hint must be retried. hint_sender used to remove the segment instead, dropping
    the hint and all the hints following it that could still be read from the segment.
    """
    # Use one shard so that all hints land in the same segment.
    cmdline = ["--smp=1", "--logger-log-level", "hints_manager=debug"]
    injections = ["decrease_hints_flush_period"]
    config = {
        # Send one hint at a time. hint_sender can only read further than the second hint
        # once the first one has finished, so the failure of the first one is always recorded
        # before hint_sender runs into the corruption.
        "max_hinted_handoff_concurrency": 1,
        "error_injections_at_startup": injections
    }
    node1, node2 = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc1")

    hints_dir = await get_hints_dir(manager, node1)
    host_id = await manager.get_host_id(node2.server_id)

    cql = await manager.get_cql_exclusive(node1)
    await cql.run_async("CREATE KEYSPACE ks WITH replication = "
                        "{'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.tbl (pk int PRIMARY KEY, v int)")

    await manager.server_stop_gracefully(node2.server_id)
    await manager.others_not_see_server(node2.ip_addr)

    stmt = cql.prepare("INSERT INTO ks.tbl (pk, v) VALUES (?, ?)")
    stmt.consistency_level = ConsistencyLevel.ONE

    # This should be enough to generate at least two sectors.
    row_count = 1000
    await gather_safely(*[cql.run_async(stmt, (key, key)) for key in range(row_count)])
    await wait_until_hint_writing_settled(manager, [node1])
    written = await get_hint_metrics(manager.metrics, node1.ip_addr, "written")
    assert written > 0, "No hints have been written"

    await manager.server_stop_gracefully(node1.server_id)
    _, segments = list_hint_segments(hints_dir, host_id)
    assert len(segments) > 0, "No segments present on disk"

    # Pick the first segment to be replayed.
    segments = sorted(segments, key=get_commitlog_segment_id)
    logger.info(f"Found {len(segments)} segments: {segments}")
    # The segment must contain enough data. Otherwise, corrupting it could be
    # useless for the purpose of this test.
    eligible_segments = [segment for segment in segments if commitlog_sector_has_data(segment, 1)]
    assert len(eligible_segments) > 0, "No segment has enough data"

    victim_segment = eligible_segments[0]
    corrupt_commitlog_segment(victim_segment)

    # Remove other segments. There's no point in trying to send them.
    # Note that a hint cannot span multiple segments.
    redundant_segments = [segment for segment in segments if segment != victim_segment]
    if len(redundant_segments) > 0:
        logger.info(f"Removing redundant segments: {redundant_segments}. Leaving: {victim_segment}")
        for segment in redundant_segments:
            os.remove(segment)
        logger.info(f"All redundant segments removed: {redundant_segments}")
    else:
        logger.info(f"No redundant segments. Working with: {victim_segment}")

    injections = [
        *injections,
        # Only the first hint fails. Hint sender may run into the corruption
        # (in the second sector) after this failure, or while the first hint is
        # still blocked: the reader parses the next entry before it waits for the
        # first hint to finish, and if the first hint is alone in the first sector,
        # that entry is in the corrupted one. The segment must be kept either way.
        {"name": "hinted_handoff_fail_hint_send", "one_shot": True}]
    await manager.server_update_config(node1.server_id, "error_injections_at_startup", injections)
    await manager.server_start(node1.server_id)

    # Take the mark before hint sender can start: it may log the corruption
    # as soon as it starts processing the hints (see above).
    log = await manager.server_open_log(node1.server_id)
    mark = await log.mark()

    # Wait until hint sender starts processing the hints.
    await manager.server_start(node2.server_id)
    await manager.api.wait_for_injection_enter(node1.ip_addr, "hinted_handoff_fail_hint_send")

    # Prevent hint sender from trying to replay the segment again after it runs
    # into the corruption. Note that this doesn't prevent us from reaching it
    # in this first pass -- as soon as the first hint (which is already scheduled)
    # fails, we'll browse the rest of the segment regardless of this injection.
    # It will only become relevant in a new pass.
    await manager.api.enable_injection(node1.ip_addr, "hinted_handoff_pause_hint_replay",
                                       one_shot=False)
    # Unblock the failing hint.
    await manager.api.message_injection(node1.ip_addr, "hinted_handoff_fail_hint_send")
    # Wait for hint sender to notice the corruption and to finish the first pass.
    # The latter message is printed only once all of the hints from the pass
    # have finished, so the metrics we read below are final.
    victim_filename = re.escape(os.path.basename(victim_segment))
    await log.wait_for(f"Segment error in .*{victim_filename}",
                       f"Error while sending hints from .*{victim_filename}",
                       from_mark=mark)
    mark = await log.mark()

    # Despite the corruption, the segment should stay on disk. There are still
    # hints that can be sent over.
    all_metrics = await get_all_hint_metrics(manager.metrics, node1.ip_addr)
    corrupted_files = all_metrics["corrupted_files"]
    send_errors = all_metrics["send_errors"]
    assert corrupted_files == 1, f"Unexpected value of corrupted_files metric: {corrupted_files}"
    assert send_errors > 0, "No hints that failed to be sent"
    assert os.path.isfile(victim_segment), f"Victim segment {victim_segment} has been prematurely removed"

    sent_total = all_metrics["sent_total"]

    # Let hint sender process the segment again.
    await manager.api.disable_injection(node1.ip_addr, "hinted_handoff_pause_hint_replay")
    await log.wait_for(f"Corrupted segment .*{victim_filename} has been deleted", from_mark=mark)
    # The segment should still be reported only once.
    corrupted_files = await get_hint_metrics(manager.metrics, node1.ip_addr, "corrupted_files")
    assert corrupted_files == 1, f"Unexpected value of corrupted_files metric: {corrupted_files}"

    # Make sure the segment is really gone.
    assert not os.path.isfile(victim_segment)

    sent_total_after = await get_hint_metrics(manager.metrics, node1.ip_addr, "sent_total")
    expected_row_count = sent_total_after - sent_total
    assert expected_row_count > 0, \
        f"No hints sent during the second pass: {sent_total} == {sent_total_after}"

    send_errors_after = await get_hint_metrics(manager.metrics, node1.ip_addr, "send_errors")

    # Verify that node 2 received the sent hints.
    row_count = len(await get_stored_keys(manager, node2, "ks.tbl", "pk"))

    if send_errors_after == send_errors:
        assert row_count == expected_row_count, \
            f"Unexpected number of rows: {row_count} vs. {expected_row_count}"
    else:
        # If sending a hint failed after the first pass, hint sender retried the segment
        # starting from that hint, so some of the hints following it might have been sent
        # twice and counted in sent_total twice.
        assert 0 < row_count <= expected_row_count, \
            f"Unexpected number of rows: {row_count} vs. {expected_row_count} " \
            f"({send_errors_after - send_errors} send errors after the first pass)"


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_no_hints_after_max_hint_window_exceeded(manager: ScyllaClusterManager):
    """
    Hints must be generated for a node that has been dead for no longer than
    the configuration option max_hint_window_in_ms, and must not be generated
    once the node has been dead for longer than that.
    """

    # Use a single shard to make the test simpler. We wait for the configuration
    # to be updated, etc.
    cmdline = ["--smp", "1", "--logger-log-level", "hints_manager=trace"]
    # To speed up the test.
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    node1, node2 = await manager.servers_add(2, config=config, cmdline=cmdline,
                                             property_file={"dc": "dc1", "rack": "r1"})

    cql = await manager.get_cql_exclusive(node1)
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', "
                        "'replication_factor': 1}")
    await cql.run_async("CREATE TABLE ks.tbl (pk int, ck int, PRIMARY KEY(pk, ck))")
    # Pin the replica of the key below.
    await manager.disable_tablet_balancing()

    async def set_max_hint_window_in_ms(node: ServerInfo, log: ScyllaLogFile,
                                        mark: int, value: int) -> int:
        await manager.server_update_config(node.server_id, "max_hint_window_in_ms", value)
        # Both the regular and view hint manager are going to update their values.
        # That's why we need to wait for two copies of the logs.
        mark, _ = await log.wait_for(f"Updated max_hint_window to {value} ms", from_mark=mark)
        mark, _ = await log.wait_for(f"Updated max_hint_window to {value} ms", from_mark=mark)
        return mark

    async def confirm_written_count(expected_written: int):
        await wait_until_hint_writing_settled(manager, [node1])
        metrics = await get_all_hint_metrics(manager.metrics, node1.ip_addr)
        assert metrics["written"] == expected_written, f"Unexpected number of hints: {metrics}"

    # First, find the replica for the key. We're going to save hints for it.
    key = 17
    natural_endpoints = await manager.api.natural_endpoints(node1.ip_addr, "ks", "tbl", str(key))
    assert len(natural_endpoints) == 1, \
        f"Unexpected number of natural endpoints: {len(natural_endpoints)}"

    natural_endpoint = natural_endpoints[0]
    assert natural_endpoint in [node1.ip_addr, node2.ip_addr], \
        f"Unknown natural endpoint: {natural_endpoint} vs. [{node1.ip_addr}, {node2.ip_addr}]"

    if natural_endpoint == node1.ip_addr:
        logger.info("Swapping the nodes")
        node1, node2 = node2, node1
        cql = await manager.get_cql_exclusive(node1)

    logger.info(f"The natural endpoint for key={key} is: {node2.server_id} / {node2.ip_addr}")

    # Now that we know which node owns the partition, we can move on to the actual test.
    await pause_servers(manager, [node2], [node1])

    insert = cql.prepare("INSERT INTO ks.tbl (pk, ck) VALUES (?, ?)")
    insert.consistency_level = ConsistencyLevel.ANY

    log = await manager.server_open_log(node1.server_id)
    mark = await log.mark()

    # First set a relatively large window (1 hour) so that we can freely
    # write hints for the replica.
    mark = await set_max_hint_window_in_ms(node1, log, mark, 1000 * 60 * 60)
    await cql.run_async(insert, (key, 1))
    await confirm_written_count(1)

    # Next, reduce the window to a small value (100 ms) to force
    # a rejection of the write.
    mark = await set_max_hint_window_in_ms(node1, log, mark, 100)
    await asyncio.sleep(0.1)
    with pytest.raises(WriteFailure):
        await cql.run_async(insert, (key, 2))
    await confirm_written_count(1)

    # If we set the window to 0, it should also force a write to be rejected.
    mark = await set_max_hint_window_in_ms(node1, log, mark, 0)
    with pytest.raises(WriteFailure):
        await cql.run_async(insert, (key, 3))
    await confirm_written_count(1)

    # Set the window to a large value again and observe that a write is accepted.
    mark = await set_max_hint_window_in_ms(node1, log, mark, 1000 * 60 * 60)
    await cql.run_async(insert, (key, 4))
    await confirm_written_count(2)
    await flush_hints(manager.api.client, node1.ip_addr)

    # Confirm the coordinator is NOT a replica of any of the keys.
    await manager.api.enable_injection(node1.ip_addr, "hinted_handoff_pause_hint_replay",
                                       one_shot=False)
    await unpause_servers(manager, [node2], [node1])

    result = await cql.run_async("SELECT pk, ck FROM ks.tbl")
    rows = set((row.pk, row.ck) for row in result)
    assert rows == set()

    # Now confirm which hints were saved.
    await manager.api.disable_injection(node1.ip_addr, "hinted_handoff_pause_hint_replay")
    await wait_until_hints_are_sent_from(manager, [node1], expected_count=2)

    result = await cql.run_async("SELECT pk, ck FROM ks.tbl")
    rows = set((row.pk, row.ck) for row in result)
    assert rows == {(key, 1), (key, 4)}


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_hints_older_than_gc_grace_are_not_replayed(manager: ScyllaClusterManager):
    """
    Replaying a hint older than the table's gc_grace_seconds could resurrect data
    because a tombstone that shadows the hinted write may have already been purged
    on other replicas. The hint sender prevents that by dropping such hints, regardless
    of the table's tombstone_gc mode. Repair depends on this for tables with mode
    'repair': it creates a hint sync point and waits for it before proceeding, so
    the sync point must complete even when hints are dropped.

    For both the 'timeout' and 'repair' modes, check that hints of a table with
    a short gc_grace_seconds are skipped without blocking the sync point. As a control,
    hints of a table with a long gc_grace_seconds written at the same time must be
    delivered. The age of the hints is simulated with an error injection.
    """

    cmdline = [
        "--logger-log-level", "hints_manager=trace",
        # For simplicity: save all hints in the same place.
        "--smp", "1",
    ]
    # To speed up the test.
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    s1, s2 = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc1")

    cql = await manager.get_cql_exclusive(s1)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', "
                        "'replication_factor': 2}")

    gc_grace_seconds_long = 300
    gc_grace_seconds_short = 1

    table_specs = [
        ("short_gc_timeout", "timeout", gc_grace_seconds_short),
        ("long_gc_timeout", "timeout", gc_grace_seconds_long),
        ("short_gc_repair", "repair", gc_grace_seconds_short),
        ("long_gc_repair", "repair", gc_grace_seconds_long),
    ]

    for table_name, tombstone_gc_mode, gc_grace_seconds in table_specs:
        await cql.run_async(f"CREATE TABLE ks.{table_name} (pk int PRIMARY KEY, v int) "
                            f"WITH tombstone_gc = {{'mode': '{tombstone_gc_mode}'}} "
                            f"AND gc_grace_seconds = {gc_grace_seconds}")

    await pause_servers(manager, [s2], [s1])

    await gather_safely(*[cql.run_async(SimpleStatement(
        f"INSERT INTO ks.{table_name} (pk, v) VALUES (0, 1)",
        consistency_level=ConsistencyLevel.ONE)) for table_name, _, _ in table_specs])

    await settle_and_flush_hints(manager, [s1])
    written = await get_hint_metrics(manager.metrics, s1.ip_addr, "written")
    assert written >= len(table_specs)

    sync_point = await create_sync_point(manager.api.client, s1.ip_addr)

    # The hint sender drops a hint if it's *strictly older* than:
    #   gc_grace_seconds - manager::hints_flush_period
    # Although this expression is equal to 0 (for the tables with the smaller
    # gc_grace_seconds), the unit of time the hint sender uses is *second*.
    # If less than a second has elapsed since the segment was flushed, all
    # hints could pass and the test fail. Prevent this by making the segment
    # seem as if it were older by a second.
    await manager.api.enable_injection(s1.ip_addr, "hinted_handoff_make_segment_older",
                                       one_shot=False,
                                       parameters={"sec_count": 1})

    await unpause_servers(manager, [s2], [s1])
    # The skipped hint must not block the sync point.
    assert await await_sync_point(manager.api.client, s1.ip_addr, sync_point, 120)

    metrics = await get_all_hint_metrics(manager.metrics, s1.ip_addr)
    assert metrics["sent_total"] == 2, f"Unexpected number of sent hints: {metrics}"
    assert metrics["discarded"] == 2, f"Unexpected number of discarded hints: {metrics}"

    for table_name, _, gc_grace_seconds in table_specs:
        if gc_grace_seconds == gc_grace_seconds_short:
            # A hint to the table must not have been replayed.
            await assert_rows_not_present(manager, [s2], f"ks.{table_name}", "pk", [0])
        elif gc_grace_seconds == gc_grace_seconds_long:
            # A hint to the table must have been replayed.
            await assert_rows_present(manager, [s2], f"ks.{table_name}", "pk", [0])
        else:
            pytest.fail(f"Unknown gc_grace_seconds value for {table_name}: {gc_grace_seconds}")


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_hint_rejected_by_large_data_guardrail_is_discarded(manager: ScyllaClusterManager):
    """
    A replica rejects a write to a partition over a large data guardrail hard limit,
    and it rejects every later attempt to deliver a hint of that write the same way.
    The hint sender used to retry such a hint until it was older than gc_grace_seconds,
    blocking the hints written after it to the same replica, and every hint sync point,
    including the one repair waits for. It must discard the hint instead.

    s1 rejects a write that s2 accepts: s1 has an sstable recording that the partition
    is over the row count limit, while s2 has the same rows in a memtable, which the
    row count check does not consult. The write succeeds at CL=ONE through s2, which
    then hints s1, the replica that failed it. Check that the hint is discarded on its
    first rejection, not delivered, and does not hold back the sync point.

    Reproduces "Batchlog and hint replay are rejected by the large data guardrail
    forever, breaking repair".
    """
    cmdline = [
        "--logger-log-level", "hints_manager=trace",
        # For simplicity: keep the hint and its metrics on a single shard.
        "--smp", "1",
    ]
    config = {
        # Sstables record the row count of partitions with more rows than the warning threshold.
        "compaction_rows_count_warning_threshold": 10,
        "rows_count_fail_threshold": 10,
        # To speed up the test.
        "error_injections_at_startup": ["decrease_hints_flush_period"],
    }
    s1, s2 = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc1")

    cql = await manager.get_cql_exclusive(s2)
    await cql.run_async("CREATE KEYSPACE ks WITH REPLICATION = {'class': 'NetworkTopologyStrategy', "
                        "'replication_factor': 2}")
    await cql.run_async("CREATE TABLE ks.t (pk int, ck int, v int, PRIMARY KEY (pk, ck)) "
                        "WITH large_data_guardrails_enabled = true")

    insert = cql.prepare("INSERT INTO ks.t (pk, ck, v) VALUES (?, ?, ?)")
    insert.consistency_level = ConsistencyLevel.ALL
    for ck in range(20):
        await cql.run_async(insert, [0, ck, 0])
    await manager.api.keyspace_flush(s1.ip_addr, "ks", "t")

    await cql.run_async(SimpleStatement("INSERT INTO ks.t (pk, ck, v) VALUES (0, 100, 1)",
                                        consistency_level=ConsistencyLevel.ONE))

    # The write returns once node2 applies it, node1's rejection may come later.
    async def hint_written():
        metrics = await get_all_hint_metrics(manager.metrics, s2.ip_addr)
        return True if metrics["written"] >= 1 else None
    await wait_for(hint_written, time.time() + 60)

    sync_point = await create_sync_point(manager.api.client, s2.ip_addr)
    assert await await_sync_point(manager.api.client, s2.ip_addr, sync_point, 60), \
        "The hint rejected by the large data guardrail holds back the sync point"

    metrics = await get_all_hint_metrics(manager.metrics, s2.ip_addr)
    assert metrics["written"] == 1, f"Unexpected number of written hints: {metrics}"
    assert metrics["sent_total"] == 0, f"Unexpected number of sent hints: {metrics}"
    assert metrics["discarded"] == 1, f"Unexpected number of discarded hints: {metrics}"
    assert metrics["send_errors"] == 0, f"The hint was retried: {metrics}"


@pytest.mark.skip_mode(mode="release", reason="error injections aren't enabled in release mode")
async def test_idle_endpoint_manager_does_not_churn_segments(manager: ScyllaClusterManager):
    """
    Once hints are replayed, the periodic flush must stop re-creating the store (each re-creation
    churns a reserve segment file), without delaying sync points or hints written later.
    """
    config = {"error_injections_at_startup": ["decrease_hints_flush_period"]}
    cmdline = ["--smp", "2", "--logger-log-level", "commitlog=debug"]
    s1, s2 = await manager.servers_add(2, config=config, cmdline=cmdline, auto_rack_dc="dc1")
    s1_hints_dir = await get_hints_dir(manager, s1)
    s2_host_id = await manager.get_host_id(s2.server_id)

    cql = await manager.get_cql_exclusive(s1)
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    table = f"{ks}.tbl"
    await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v int)")

    async def write_hints(keys) -> float:
        await manager.server_stop_gracefully(s2.server_id)
        await manager.others_not_see_server(s2.ip_addr)
        for k in keys:
            await cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES ({k}, {k})",
                                                consistency_level=ConsistencyLevel.ONE))
        await wait_until_hint_writing_settled(manager, [s1])
        return await get_hint_metrics(manager.metrics, s1.ip_addr, "written")

    written = await write_hints(range(20))
    assert written >= 20
    # The driver picks the coordinator shard at random for these statements, so either shard may hold them.
    assert any(hint_dir_exists(s1_hints_dir, s2_host_id, shard) for shard in (0, 1))
    await manager.server_start(s2.server_id)
    await wait_until_hints_are_sent_from(manager, [s1], written)

    log = await manager.server_open_log(s1.server_id)
    churn = r"Created new segment HintsLog|Deleting segment file .*HintsLog"
    # Writing the hints created a segment, so a quiet window below is not a pattern that never matches.
    assert await log.grep(churn), "no hint segment activity logged at all"

    # The flushes that follow the replay still re-create the store; wait until they are done.
    # hints_flush_period is 1s here, so a 3s quiet window spans several flushes.
    async def settled():
        mark = await log.mark()
        await asyncio.sleep(3)
        return None if await log.grep(churn, from_mark=mark) else True
    await wait_for(settled, time.time() + 60, label="hint segment churn to stop")

    # A sync point on the idle store resolves right away.
    sync_point = await create_sync_point(manager.api.client, s1.ip_addr, target_hosts=s2.ip_addr)
    assert await await_sync_point(manager.api.client, s1.ip_addr, sync_point, 5)

    # The idle skip must not stick: a new hint is written, waited for and replayed.
    written2 = await write_hints([100])
    assert written2 > written
    sync_point = await create_sync_point(manager.api.client, s1.ip_addr, target_hosts=s2.ip_addr)
    assert not await await_sync_point(manager.api.client, s1.ip_addr, sync_point, 1)
    await manager.server_start(s2.server_id)
    await manager.servers_see_each_other([s1, s2])
    assert await await_sync_point(manager.api.client, s1.ip_addr, sync_point, 30)

    # The hint written after the idle period was replayed.
    await assert_rows_present(manager, [s2], table, "pk", [100])
