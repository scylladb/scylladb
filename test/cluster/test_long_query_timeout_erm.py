# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
from cassandra import ConsistencyLevel
from cassandra.policies import FallthroughRetryPolicy, WhiteListRoundRobinPolicy
from cassandra.protocol import ServerError
from cassandra.query import SimpleStatement
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.random_tables import RandomTables, Column, IntType
from test.pylib.rest_client import inject_error_one_shot, read_barrier
from test.pylib.tablets import get_all_tablet_replicas
from test.cluster.util import get_coordinator_host
from test.pylib.util import wait_for, wait_for_first_completed

import asyncio
from datetime import datetime, timedelta
import pytest
import logging
import time

logger = logging.getLogger(__name__)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("query_type,should_wait_for_timeout,shutdown_nodes", [
    ("SELECT", True, True),
    ("SELECT_COUNT", False, False),
    ("SELECT_COUNT_WHERE", True, False),
])
async def test_long_query_timeout_erm(request, manager: ScyllaClusterManager, query_type, should_wait_for_timeout, shutdown_nodes):
    """
    Test verifies that a query with long timeout doesn't block ERM on failure.

    The test is parametrized ("SELECT * ..." and "SELECT COUNT(*) ...") to verify both
    regular query execution and aggregate query that goes through mapreduce service.

    After an initial preparation, the test kills a node during the execution of
    a query with long timeout. The expectation is that:
      1) Due to scylladb#21831 fix, ERM will not be blocked for the timeout period.
      2) For non-mapreduce queries, due to scylladb#3699 fix, the query will not finish
         before the timeout passes.
      3) For mapreduce query, the query will fail promptly with "Operation failed for ..." error,
         because waiting with a hope for driver-side speculative retry (scylladb#3699 fix)
         is not needed for an aggregate query.

    Please note that "SELECT COUNT(*) FROM {} WHERE key = 0" is not a mapreduce query.

    One of the test scenarios sets shutdown_nodes=True, to verify that we are able to
    quickly shutdown nodes, even if query timeout is extremely long.
    """

    if query_type == "SELECT":
        query = "SELECT * FROM {}"
    elif query_type == "SELECT_COUNT":
        query = "SELECT COUNT(*) FROM {}"
    elif query_type == "SELECT_COUNT_WHERE":
        query = "SELECT COUNT(*) FROM {} WHERE key = 0"
    else:
        assert False # Invalid query type

    logger.info("Start four nodes cluster")
    # Override config:
    #  - rf_rack_valid_keyspaces=False to keep number of nodes small as in-rack redundancy is required
    #  - request_timeout_on_shutdown_in_seconds=10 to shorten waiting afters cylladb#24499 was implemented
    servers = await manager.servers_add(4, config={"rf_rack_valid_keyspaces": False, "enforce_rack_list": False, "request_timeout_on_shutdown_in_seconds": 10})

    selected_server = servers[0]
    logger.info(f"Creating a client with selected_server: {selected_server}")
    cql = await manager.get_cql_exclusive(selected_server)

    logger.info("Create a table")
    random_tables = RandomTables(request.node.name, manager, "ks", replication_factor=3, enable_tablets=True)
    table = await random_tables.add_table(pks=1, columns=[
        Column(name="key", ctype=IntType),
        Column(name="value", ctype=IntType)
    ])

    if "WHERE" in query:
        # For non-ranged queries, Scylladb-side speculative retries are disabled to enforce
        # conditions of scylladb#3699 fix.
        logger.info("Disabling speculative retries")
        cql.execute(f"ALTER TABLE {table} WITH speculative_retry = 'NONE'")

    logger.info(f"Created {table}, write some rows")
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {table} (key, value) VALUES ({i}, {i})") for i in range(256)])

    logger.info("Enable injected errors that stop reads")
    injected_handlers = {}
    for server in servers:
        injected_handlers[server.ip_addr] = await inject_error_one_shot(
            manager.api, server.ip_addr, 'storage_proxy::handle_read', parameters={'cf_name': table.name})

    query_timeout = 30
    if shutdown_nodes:
        query_timeout *= 100 # Will end test by shutting down nodes instead of finishing the query
    before_query = datetime.now()

    final_query = query.format(table)
    logger.info("Starting to execute query={final_query} with query_timeout={query_timeout}")
    query_future = cql.run_async(f"{final_query} USING TIMEOUT {query_timeout}s", timeout=2*query_timeout)

    logger.info("Confirm reads are waiting on the injected error")
    server_to_kill = None
    async def wait_for_enter_on_node(server):
        await manager.api.wait_for_injection_enter(server.ip_addr, "storage_proxy::handle_read")
        return server
    async with asyncio.TaskGroup() as tg:
        log_watch_tasks = [tg.create_task(wait_for_enter_on_node(server)) for server in servers if server != selected_server]
        done, pending = await asyncio.wait(log_watch_tasks, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        server_to_kill = done.pop().result()

    logger.info(f"Kill a node: {server_to_kill.ip_addr}")
    await manager.server_stop(server_to_kill.server_id, convict=True)

    logger.info("Unblock reads")
    for server in servers:
        if server != server_to_kill:
            await injected_handlers[server.ip_addr].message()

    logger.info("Remove the killed node, add a new one - ERM should not be blocked")
    await manager.server_not_sees_other_server(selected_server.ip_addr, server_to_kill.ip_addr)
    await manager.remove_node(selected_server.server_id, server_to_kill.server_id)

    expected_timeout_time = before_query + timedelta(seconds=query_timeout)
    if datetime.now() > expected_timeout_time:
        logger.warning("Too much time passed and query already might be timed-out")

    if shutdown_nodes:
        for server in servers:
            await manager.server_stop_gracefully(server.server_id)
    else:
        if should_wait_for_timeout:
            with pytest.raises(Exception, match="Operation time"):
                await query_future
            assert datetime.now() > expected_timeout_time
        else:
            with pytest.raises(Exception, match="Operation failed for"):
                await query_future

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("enable_tablets", [True, False])
async def test_long_query_timeout_without_failure_erm(request, manager: ScyllaClusterManager, enable_tablets):
    """
    Test verifies that a long mapreduce query does not block ERM.
    The query is long because it is blocked by an injected error
    that pauses reads during dispatching. When enable_tablet is False,
    old mapreduce algorithm blocks ERM, so topology changes are also blocked.
    When enable_tablets is True, the ERM is not blocked.
    """
    servers = await manager.servers_add(3)
    cql, hosts = await manager.get_ready_cql(servers)

    logger.info("Create a table with enable_tablets=%s", enable_tablets)
    random_tables = RandomTables(request.node.name, manager, "ks", replication_factor=1, enable_tablets=enable_tablets)
    table = await random_tables.add_table(pks=1, columns=[
        Column(name="key", ctype=IntType),
        Column(name="value", ctype=IntType)
    ])

    logger.info(f"Created {table}, write some rows")
    num_rows = 256
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {table} (key, value) VALUES ({i}, {i})") for i in range(num_rows)])

    logger.info("Enable injected errors that stop read before storage_proxy takes ERM")
    injected_handlers = {}
    for server in servers:
        injected_handlers[server.ip_addr] = await inject_error_one_shot(
            manager.api, server.ip_addr, 'mapreduce_pause_parallel_dispatch')

    query = "SELECT count(*) FROM {}".format(table)
    query_timeout = 300
    logger.info("Starting to execute query={query} with query_timeout={query_timeout}")
    query_future = cql.run_async(f"{query} USING TIMEOUT {query_timeout}s", timeout=2*query_timeout)

    logger.info("Confirm reads are waiting on the injected error")

    await wait_for_first_completed([
        manager.api.wait_for_injection_enter(server.ip_addr, "mapreduce_pause_parallel_dispatch")
        for server in servers
    ])

    if enable_tablets:
        logger.info("Add new node - ERM should not be blocked")
        await manager.server_add()

    logger.info("Unblock reads")
    for server in servers:
        await injected_handlers[server.ip_addr].message()

    res = await query_future
    assert res[0][0] == num_rows

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_long_mapreduce_scan_does_not_block_erm(request, manager: ScyllaClusterManager):
    """
    Test verifies that a mapreduce query doesn't block ERM while a replica is
    scanning a tablet.

    The coordinator used to keep its ERM until the replica returned the result
    for a whole tablet range, and the replica kept its own ERM for the whole
    scan of that range. A long scan of a large tablet therefore blocked
    topology changes until it finished. The scan is made long by an injected
    error that pauses it before fetching a page.

    One node is enough: it is both the coordinator and the replica of every
    tablet, and the range is still dispatched by the tablet algorithm.
    """
    server = await manager.server_add()
    cql, _ = await manager.get_ready_cql([server])

    random_tables = RandomTables(request.node.name, manager, "ks", replication_factor=1, enable_tablets=True)
    table = await random_tables.add_table(pks=1, columns=[
        Column(name="key", ctype=IntType),
        Column(name="value", ctype=IntType)
    ])

    logger.info(f"Created {table}, write some rows")
    num_rows = 256
    await asyncio.gather(*[cql.run_async(f"INSERT INTO {table} (key, value) VALUES ({i}, {i})") for i in range(num_rows)])

    logger.info("Enable an injected error that pauses the scan of a tablet")
    handler = await inject_error_one_shot(manager.api, server.ip_addr, 'mapreduce_pause_fetch_page')

    query_timeout = 300
    query_future = cql.run_async(f"SELECT count(*) FROM {table} USING TIMEOUT {query_timeout}s", timeout=2*query_timeout)

    logger.info("Confirm the scan is paused")
    await manager.api.wait_for_injection_enter(server.ip_addr, "mapreduce_pause_fetch_page")

    logger.info("Add a new node while the scan is paused - ERM should not be blocked")
    await asyncio.wait_for(manager.server_add(), timeout=query_timeout/4)

    logger.info("Unblock the scan")
    await handler.message()

    res = await query_future
    assert res[0][0] == num_rows

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mapreduce_scan_survives_decommission_of_scanned_node(manager: ScyllaClusterManager):
    """
    Test verifies that a mapreduce query succeeds when the node scanning a
    tablet for it is decommissioned, even if the coordinator of the query is
    the last node to learn about it.

    The scan doesn't block the decommission, so the leaving node can be banned
    by the tablet's new replica while it is still reading the tablet, and the
    coordinator then has to send the range to the new replica.
    """
    servers = await manager.servers_add(3, property_file=[{"dc": "dc1", "rack": rack} for rack in ("r1", "r2", "r2")])
    cql, hosts = await manager.get_ready_cql(servers)
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r2']} AND tablets = {'initial': 1}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY)")
    num_rows = 256
    await asyncio.gather(*[cql.run_async(f"INSERT INTO ks.t (pk) VALUES ({i})") for i in range(num_rows)])

    [tablet] = await get_all_tablet_replicas(manager, servers[0], "ks", "t")
    leaving_id = tablet.replicas[0][0]
    leaving_idx = 1 if await manager.get_host_id(servers[1].server_id) == leaving_id else 2
    leaving, new_replica = servers[leaving_idx], hosts[3 - leaving_idx]

    logger.info(f"Pause the scan of the only tablet on {leaving}")
    scan = await inject_error_one_shot(manager.api, leaving.ip_addr, "mapreduce_pause_fetch_page")
    # The default policy would hide a failure by sending the query again.
    query = SimpleStatement("SELECT count(*) FROM ks.t USING TIMEOUT 300s", retry_policy=FallthroughRetryPolicy())
    query_future = cql.run_async(query, host=hosts[0], timeout=600)
    await manager.api.wait_for_injection_enter(leaving.ip_addr, "mapreduce_pause_fetch_page")

    logger.info(f"Decommission {leaving} and keep its transport open")
    await manager.api.enable_injection(leaving.ip_addr, "stop_transport_pause", one_shot=False)
    topology_coordinator = await get_coordinator_host(manager)
    drained = await inject_error_one_shot(manager.api, topology_coordinator.ip_addr, "in_left_token_ring_transition")
    decommission_task = asyncio.create_task(manager.decommission_node(leaving.server_id))
    await manager.api.wait_for_injection_enter(topology_coordinator.ip_addr, "in_left_token_ring_transition")

    logger.info("Delay the removal of the node on the coordinator of the query")
    await manager.api.enable_injection(servers[0].ip_addr, "group0_state_machine::delay_apply", one_shot=False)
    await drained.message()

    async def removed_on_new_replica():
        rows = await cql.run_async(f"SELECT node_state FROM system.topology WHERE key = 'topology' AND host_id = {leaving_id}", host=new_replica)
        return rows[0].node_state == "left" or None
    await wait_for(removed_on_new_replica, time.time() + 120, backoff_factor=1)
    # The row is visible before the node has finished applying the change.
    await read_barrier(manager.api, new_replica.address)

    logger.info("Unblock the scan")
    await scan.message()
    await asyncio.wait([query_future])

    await manager.api.disable_injection(servers[0].ip_addr, "group0_state_machine::delay_apply")
    await manager.api.disable_injection(leaving.ip_addr, "stop_transport_pause")
    await decommission_task

    res = await query_future
    assert res[0][0] == num_rows

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mapreduce_scan_of_dropped_table(manager: ScyllaClusterManager):
    """
    Test verifies that a mapreduce query fails cleanly when its table is
    dropped during the scan. When the scan fails, the coordinator checks
    whether the range has to be sent to another replica, and must not use the
    dropped table for that.
    """
    server = await manager.server_add()
    cql, _ = await manager.get_ready_cql([server])
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY)")

    logger.info("Pause the scan and drop the table")
    scan = await inject_error_one_shot(manager.api, server.ip_addr, "mapreduce_pause_fetch_page")
    query = SimpleStatement("SELECT count(*) FROM ks.t", retry_policy=FallthroughRetryPolicy())
    query_future = cql.run_async(query)
    await manager.api.wait_for_injection_enter(server.ip_addr, "mapreduce_pause_fetch_page")
    await cql.run_async("DROP TABLE ks.t")

    logger.info("Unblock the scan")
    await scan.message()
    with pytest.raises(ServerError, match="Can't find a column family"):
        await query_future

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mapreduce_of_table_dropped_before_dispatch(manager: ScyllaClusterManager):
    """
    Test verifies that a mapreduce query fails cleanly when its table is
    dropped before the query's ranges are dispatched.

    The coordinator of the query used to keep a reference to the table, and
    used it after the table was destroyed (SCYLLADB-7342).
    """
    server = await manager.server_add()
    cql, _ = await manager.get_ready_cql([server])
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY)")

    logger.info("Pause the query before it dispatches its ranges and drop the table")
    pause = await inject_error_one_shot(manager.api, server.ip_addr, "mapreduce_pause_parallel_dispatch")
    query_future = cql.run_async(SimpleStatement("SELECT count(*) FROM ks.t", retry_policy=FallthroughRetryPolicy()))
    await manager.api.wait_for_injection_enter(server.ip_addr, "mapreduce_pause_parallel_dispatch")
    await cql.run_async("DROP TABLE ks.t")

    logger.info("Unblock the query")
    await pause.message()
    with pytest.raises(ServerError, match="Can't find a column family"):
        await query_future

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_read_with_failed_extra_target_releases_erm(manager: ScyllaClusterManager):
    """
    Test verifies that a read which reached its consistency level although one
    of its targets failed doesn't block ERM until its timeout.

    With speculative_retry = 'ALWAYS', a QUORUM read with RF=3 sends requests
    to all three replicas, so it succeeds when one of them fails (or when the
    request to it is cancelled after the read reaches its consistency level,
    before the replica could fail it). The read executor used to wait until
    the read's timeout for a response from the failed replica, holding its ERM
    and so blocking topology changes, which wait for all older token metadata
    versions to be released.
    Reproduces SCYLLADB-6015.
    """
    servers = await manager.servers_add(3, config={"rf_rack_valid_keyspaces": False, "enforce_rack_list": False})
    cql = await manager.get_cql_exclusive(servers[0])
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int) WITH speculative_retry = 'ALWAYS'")
    await cql.run_async(SimpleStatement("INSERT INTO ks.t (pk, v) VALUES (0, 0)", consistency_level=ConsistencyLevel.ALL))

    read_errors, cancelled_reads, _ = await get_read_failures(manager, servers[0])

    logger.info("Make one replica fail the read")
    # Not one-shot: a one-shot injection is removed when it fires, together with
    # its enter count.
    await manager.api.enable_injection(servers[1].ip_addr, 'storage_proxy::handle_read', one_shot=False,
                                       parameters={'cf_name': 't', 'what': 'throw'})
    query_timeout = 600
    rows = await cql.run_async(SimpleStatement(f"SELECT * FROM ks.t WHERE pk = 0 USING TIMEOUT {query_timeout}s",
                                               consistency_level=ConsistencyLevel.QUORUM), timeout=2*query_timeout)
    assert [(r.pk, r.v) for r in rows] == [(0, 0)]

    # The coordinator cancels the requests which haven't replied as soon as
    # the read reaches its consistency level, so the request to the failing
    # replica may be cancelled before it is even sent, and the replica never
    # enters handle_read. So wait until the replica entered handle_read, or
    # the coordinator counted the request as a failed or a cancelled read.
    async def failed_target_outcome():
        if await manager.api.get_injection_enter_count(servers[1].ip_addr, 'storage_proxy::handle_read') > 0:
            return "failed by the replica"
        new_read_errors, new_cancelled_reads, _ = await get_read_failures(manager, servers[0])
        if new_read_errors > read_errors:
            return "failed by the replica"
        if new_cancelled_reads > cancelled_reads:
            return "cancelled by the coordinator"
        return None
    outcome = await wait_for(failed_target_outcome, time.time() + 60, label="failed target read done")
    logger.info(f"The request to the failing replica was {outcome}")

    logger.info("Add a new node - ERM should not be blocked")
    await asyncio.wait_for(manager.server_add(config={"rf_rack_valid_keyspaces": False, "enforce_rack_list": False}), timeout=query_timeout/4)
    await manager.api.disable_injection(servers[1].ip_addr, 'storage_proxy::handle_read')

async def get_read_failures(manager: ScyllaClusterManager, server):
    """Returns the coordinator's count of failed replica reads, of cancelled replica reads
    and of dropped read messages."""
    metrics = await manager.metrics.query(server.ip_addr)
    read_errors = metrics.get('scylla_storage_proxy_coordinator_read_errors') or 0
    cancelled_reads = metrics.get('scylla_storage_proxy_coordinator_cancelled_reads') or 0
    dropped = await manager.api.client.get_json('/messaging_service/messages/dropped_by_ver', host=server.ip_addr)
    dropped_reads = sum(d['count'] for d in dropped if d['verb'] in ('READ_DATA', 'READ_DIGEST'))
    return read_errors, cancelled_reads, dropped_reads


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.skip_mode(mode='debug', reason='adding a node must finish before the paused replica read times out')
async def test_read_with_stuck_extra_target_releases_erm(manager: ScyllaClusterManager):
    """
    Test verifies that a read which reached its consistency level while one of
    its targets is still processing the request doesn't block ERM until that
    target replies.

    With speculative_retry = 'ALWAYS', a QUORUM read with RF=3 sends requests
    to all three replicas, so it succeeds while one of them is paused. The read
    executor used to stay alive, holding its ERM and so blocking topology
    changes, until the paused replica replied.
    The paused replica read gives up after a minute, so adding the node must
    finish before that.
    The request to the paused replica is cancelled, so it must count as a
    cancelled read, not as a failed read or a dropped message.
    """
    servers = await manager.servers_add(3, config={"rf_rack_valid_keyspaces": False, "enforce_rack_list": False})
    cql = await manager.get_cql_exclusive(servers[0])
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int) WITH speculative_retry = 'ALWAYS'")
    await cql.run_async(SimpleStatement("INSERT INTO ks.t (pk, v) VALUES (0, 0)", consistency_level=ConsistencyLevel.ALL))

    read_failures = await get_read_failures(manager, servers[0])

    logger.info("Make one replica pause the read")
    handler = await inject_error_one_shot(manager.api, servers[1].ip_addr, 'storage_proxy::handle_read',
                                          parameters={'cf_name': 't'})
    # The coordinator cancels the requests which haven't replied as soon as
    # the read reaches its consistency level, and a request which wasn't sent
    # yet is then never sent. So also pause the read on servers[2] until
    # servers[1] has received its request: the read can't reach its
    # consistency level before that.
    other_handler = await inject_error_one_shot(manager.api, servers[2].ip_addr, 'storage_proxy::handle_read',
                                                parameters={'cf_name': 't'})
    query_timeout = 600
    read = cql.run_async(SimpleStatement(f"SELECT * FROM ks.t WHERE pk = 0 USING TIMEOUT {query_timeout}s",
                                         consistency_level=ConsistencyLevel.QUORUM), timeout=2*query_timeout)
    await manager.api.wait_for_injection_enter(servers[1].ip_addr, 'storage_proxy::handle_read')
    logger.info("Let the other replica reply")
    await other_handler.message()
    rows = await read
    assert [(r.pk, r.v) for r in rows] == [(0, 0)]

    logger.info("Add a new node while the replica is paused - ERM should not be blocked")
    await asyncio.wait_for(manager.server_add(config={"rf_rack_valid_keyspaces": False, "enforce_rack_list": False}), timeout=40)
    read_errors, cancelled_reads, dropped_reads = read_failures
    assert await get_read_failures(manager, servers[0]) == (read_errors, cancelled_reads + 1, dropped_reads)
    await handler.message()
    await other_handler.message()
