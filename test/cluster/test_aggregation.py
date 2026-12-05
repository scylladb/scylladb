#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import pytest
import time
import logging
import random

from cassandra.cluster import NoHostAvailable  # type: ignore

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import inject_error
from test.pylib.util import graceful_stop_timeout, wait_for, wait_for_cql_and_get_hosts
from test.cluster.util import new_test_keyspace, new_test_table, create_new_test_keyspace
from cassandra import ConsistencyLevel, ReadFailure  # type: ignore
from cassandra.protocol import ServerError  # type: ignore
from cassandra.policies import FallthroughRetryPolicy  # type: ignore
from cassandra.query import SimpleStatement  # type: ignore

logger = logging.getLogger(__name__)
pytestmark = pytest.mark.prepare_3_racks_cluster


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cancel_mapreduce(manager: ScyllaClusterManager, build_mode: str):
    """
    This test verifies that stopping the supercoordinator of a mapreduce task cancels
    outgoing queries to other nodes, which would otherwise prevent the shutdown.
    """

    running_servers = await manager.running_servers()
    assert len(running_servers) >= 2

    s1, s2 = running_servers[0], running_servers[1]
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, [s1, s2], time.time() + 30)

    await manager.api.set_logger_level(s1.ip_addr, "forward_service", "debug")

    [host1] = filter(lambda host: host.address == s1.ip_addr, hosts)
    host_id2 = await manager.get_host_id(s2.server_id)

    async with new_test_keyspace(manager, f"WITH REPLICATION = {{'class': 'NetworkTopologyStrategy', 'dc1': {[s2.rack]}}}") as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v int") as t:
            # Distribute data across the nodes.
            for _ in range(250):
                # Note: CQL int is a 32-bit integer.
                pk = random.randint(-2**30, 2**30)
                v = random.randint(-2**30, 2**30)
                await cql.run_async(f"INSERT INTO {t} (pk, v) VALUES ({pk}, {v})")

            s1_log = await manager.server_open_log(s1.server_id)

            s1_mark = await s1_log.mark()

            # Prevent finishing local mapreduce tasks on node 2.
            async with inject_error(manager.api, s2.ip_addr, "mapreduce_pause_dispatch_to_shards"):
                # For the test to be reliable the query cannot end on its own, so it has to
                # outlast the steps below. The longest of them is the graceful stop, whose
                # budget scales with the build mode, leaving at least 180s of headroom here.
                query_timeout = graceful_stop_timeout(build_mode) + 300

                async def do_select():
                    # Make node 1 the supercoordinator of the mapreduce task corresponding to aggregation.
                    try:
                        await cql.run_async(f"SELECT count(*) FROM {t} BYPASS CACHE"
                                            f" USING TIMEOUT {query_timeout}s", host=host1)
                        pytest.fail(f"Query finished, but it wasn't supposed to")
                    except NoHostAvailable:
                        pass

                async def wait_and_shutdown():
                    # Make sure node 1 is the supercoordinator and sends a mapreduce task to node 2.
                    await s1_log.wait_for(f"dispatching mapreduce_request=.* to address={host_id2}", from_mark=s1_mark, timeout=60)
                    # Make sure that node 2 is preventing its local mapreduce task from finishing.
                    await manager.api.wait_for_injection_enter(s2.ip_addr, "mapreduce_pause_dispatch_to_shards")
                    # Verify that the supercoordinator stops without an issue despite the ongoing mapreduce task.
                    await manager.server_stop_gracefully(s1.server_id)

                async with asyncio.TaskGroup() as tg:
                    _ = tg.create_task(do_select())
                    _ = tg.create_task(wait_and_shutdown())


async def run_count_while_replica_dies(manager: ScyllaClusterManager, rf):
    """
    Create a table with the given replication factor (on vnodes, as the
    dtest's), and run SELECT count(*)
    through node 1 (the supercoordinator of the aggregation). While node 2
    holds a mapreduce subquery from node 1, kill node 2, so that node 1 sees
    the connection to it closed. Returns the query result or raises its error.
    """
    s1, s2, _ = await manager.running_servers()
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, [s1, s2], time.time() + 30)
    [host1] = filter(lambda host: host.address == s1.ip_addr, hosts)
    host_id2 = await manager.get_host_id(s2.server_id)
    await manager.api.set_logger_level(s1.ip_addr, "forward_service", "debug")

    ks = await create_new_test_keyspace(cql, f"WITH REPLICATION = {{'class': 'NetworkTopologyStrategy', 'dc1': {rf}}} AND TABLETS = {{'enabled': false}}")
    # As the dtests' prepare(): drop the table if it exists, then create it,
    # and fill it with a prepared statement.
    await cql.run_async(f"DROP TABLE IF EXISTS {ks}.t")
    await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
    insert = cql.prepare(f"INSERT INTO {ks}.t (pk, v) VALUES (?, ?)")
    for pk in range(100):
        await cql.run_async(insert, (pk, pk))

    s1_log = await manager.server_open_log(s1.server_id)
    s1_mark = await s1_log.mark()
    await manager.api.enable_injection(s2.ip_addr, "mapreduce_pause_dispatch_to_shards", one_shot=True)
    # CL=ONE, so that one live replica is enough for the subqueries. Don't
    # let the driver retry the query, we want to see how it fails.
    select = asyncio.ensure_future(cql.run_async(SimpleStatement(f"SELECT count(*) FROM {ks}.t USING TIMEOUT 300s",
                                                                 consistency_level=ConsistencyLevel.ONE,
                                                                 retry_policy=FallthroughRetryPolicy()), host=host1))
    await s1_log.wait_for(f"dispatching mapreduce_request=.* to address={host_id2}", from_mark=s1_mark, timeout=60)
    await manager.api.wait_for_injection_enter(s2.ip_addr, "mapreduce_pause_dispatch_to_shards")
    await manager.server_stop(s2.server_id, convict=False)
    try:
        return (await select)[0].count
    finally:
        assert await s1_log.grep("retrying mapreduce_request=.* on a super-coordinator", from_mark=s1_mark)
        # As in the dtests, whose stopped node stays down while node 1 runs on,
        # node 1 marks node 2 down.
        await manager.others_not_see_server(s2.ip_addr)


@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize"], reason="scylla-dtest runs it nightly in release and debug modes only")
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mapreduce_retries_on_supercoordinator(manager: ScyllaClusterManager):
    """
    If a mapreduce subquery fails because the connection to the node it was
    sent to is closed, the supercoordinator retries it locally. Every node
    replicates all the data (the dtest's RF=2 on two nodes; RF=3 on this
    file's three), so the aggregation still returns the full count.
    """
    assert await run_count_while_replica_dies(manager, 3) == 100


@pytest.mark.tier3
@pytest.mark.skip_mode(mode=["dev", "sanitize"], reason="scylla-dtest runs it nightly in release and debug modes only")
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mapreduce_retry_on_non_replica_fails(manager: ScyllaClusterManager):
    """
    Like test_mapreduce_retries_on_supercoordinator, but with RF=1: node 2
    holds the only replica of its ranges. Retrying the subquery on the
    supercoordinator must not return a partial count - the query must fail
    instead.
    """
    # The local retry reads the data through the replicas (at the query's
    # CL), so it fails like a regular read with the only replica down.
    # (The read failure reaches the client as a generic server error.)
    with pytest.raises((ServerError, ReadFailure), match="0 responses and 1 failures"):
        count = await run_count_while_replica_dies(manager, 1)
        pytest.fail(f"aggregation returned {count} instead of failing")
