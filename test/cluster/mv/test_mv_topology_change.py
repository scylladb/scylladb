#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import logging
import re
import time

import pytest
import requests
from cassandra.cluster import ConnectionException, NoHostAvailable  # type: ignore
from cassandra.query import ConsistencyLevel, SimpleStatement

from test import DEBUG_MODES
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.mv.tablets.test_mv_tablets import get_tablet_replicas, pin_the_only_tablet
from test.cluster.util import new_test_keyspace, wait_for_token_ring_and_group0_consistency
from test.pylib.scylla_cluster import ReplaceConfig
from test.pylib.tablets import get_tablet_replica
from test.pylib.util import wait_for, wait_for_first_completed, wait_for_view


logger = logging.getLogger(__name__)

# This test reproduces issues #17786 and #18709
# In the test, we create a keyspace with a table and a materialized view.
# We then start writing to the table, causing the materialized view to be updated.
# While the writes are in progress, we add then decommission a node in the cluster.
# The test verifies that no node crashes as a result of the topology change combined
# with the writes.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mv_topology_change(manager: ScyllaClusterManager):
    cfg = {'tablets_mode_for_new_keyspaces': 'disabled',
           'error_injections_at_startup': ['delay_before_get_view_natural_endpoint']}

    servers = [await manager.server_add(config=cfg) for _ in range(3)]

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int primary key, v int)")
        await cql.run_async(f"CREATE materialized view {ks}.t_view AS select pk, v from {ks}.t where v is not null primary key (v, pk)")

        stop_event = asyncio.Event()
        concurrency = 10
        async def do_writes(start_it, repeat) -> int:
            iteration = start_it
            while not stop_event.is_set():
                start_time = time.time()
                try:
                    await cql.run_async(f"insert into {ks}.t (pk, v) values ({iteration}, {iteration})")
                except NoHostAvailable as e:
                    for _, err in e.errors.items():
                        # ConnectionException can be raised when the node is shutting down.
                        if not isinstance(err, ConnectionException):
                            logger.error(f"Write started {time.time() - start_time}s ago failed: {e}")
                            raise
                except Exception as e:
                    logger.error(f"Write started {time.time() - start_time}s ago failed: {e}")
                    raise
                iteration += concurrency
                if not repeat:
                    break
                await asyncio.sleep(0.01)
            return iteration


        # to hit the issue #18709 it's enough to start one batch of writes, the effective
        # replication maps for base and view will change after the writes start but before they finish
        tasks = [asyncio.create_task(do_writes(i, repeat=False)) for i in range(concurrency)]

        server = await manager.server_add()

        await asyncio.gather(*tasks)

        [await manager.api.disable_injection(s.ip_addr, "delay_before_get_view_natural_endpoint") for s in servers]

        # to hit the issue #17786 we need to run multiple batches of writes, so that some write is processed while the 
        # effective replication maps for base and view are different
        tasks = [asyncio.create_task(do_writes(i, repeat=True)) for i in range(concurrency)]
        await manager.decommission_node(server.server_id)

        stop_event.set()
        await asyncio.gather(*tasks)


# Reproduces #19152
# Verify a pending replica is not doing unnecessary work of building and sending view updates.
# 1) we have a table with a materialized view with RF=1.
#    the base and view tablets start on node 1.
# 2) start migrating a base-table tablet from node 1 to node 2
# 3) while node 2 is a pending replica, write to the table
# 4) complete migration
# 5) verify node 2 did not build view updates
# With the parameter intranode=True it's the same except the tablet
# is migrating between two shards on the same node.
@pytest.mark.parametrize("intranode", [True, False])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mv_update_on_pending_replica(manager: ScyllaClusterManager, intranode):
    cfg = {'tablets_mode_for_new_keyspaces': 'enabled'}
    cmd = ['--smp', '2']
    servers = [await manager.server_add(config=cfg, cmdline=cmd)]

    await manager.disable_tablet_balancing()

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv1 AS SELECT * FROM {ks}.test WHERE pk IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, pk);")

        table_id = await manager.get_table_id(ks, 'test')

        servers.append(await manager.server_add(config=cfg, cmdline=cmd))

        key = 7 # Whatever
        tablet_token = 0 # Doesn't matter since there is one tablet
        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({key}, 0)")

        replica = await get_tablet_replica(manager, servers[0], ks, 'test', tablet_token)
        s0_host_id = await manager.get_host_id(servers[0].server_id)
        s1_host_id = await manager.get_host_id(servers[1].server_id)
        src_shard = replica[1]
        dst_shard = 1-replica[1]
        assert replica[0] == s0_host_id

        if intranode:
            dst_host = s0_host_id
            dst_ip = servers[0].ip_addr
            streaming_wait_injection = "intranode_migration_streaming_wait"
        else:
            dst_host = s1_host_id
            dst_ip = servers[1].ip_addr
            streaming_wait_injection = "stream_mutation_fragments"

        await manager.api.enable_injection(dst_ip, streaming_wait_injection, one_shot=True)

        migration_task = asyncio.create_task(
            manager.api.move_tablet(servers[0].ip_addr, ks, "test", s0_host_id, src_shard, dst_host, dst_shard, tablet_token))

        async def tablet_is_streaming():
            res = await cql.run_async(f"SELECT stage FROM system.tablets WHERE table_id={table_id}")
            stage = res[0].stage
            return stage == 'streaming' or None

        await wait_for(tablet_is_streaming, time.time() + 60)

        await cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({key}, {1})")

        # Release abandoned streaming
        await manager.api.message_injection(dst_ip, streaming_wait_injection)

        logger.info("Waiting for migration to finish")
        await migration_task
        logger.info("Migration done")

        def get_view_updates_on_wrong_node_count(server):
            metrics = requests.get(f"http://{server.ip_addr}:9180/metrics").text
            pattern = re.compile("^scylla_database_total_view_updates_on_wrong_node")
            for metric in metrics.split('\n'):
                if pattern.match(metric) is not None:
                    return int(float(metric.split()[1]))

        assert all(map(lambda x: x is None or x == 0, [get_view_updates_on_wrong_node_count(server) for server in servers]))

        res = await cql.run_async(f"SELECT c FROM {ks}.test WHERE pk={key}")
        assert [1] == [x.c for x in res]
        res = await cql.run_async(f"SELECT c FROM {ks}.mv1 WHERE pk={key} ALLOW FILTERING")
        assert [1] == [x.c for x in res]

# Reproduces issue #19529
# Write to a table with MV while one node is stopped, and verify
# it doesn't cause MV write timeouts or preventing topology changes.
# The writes that are targeted to the stopped node are with CL=ANY so
# they should store a hint and then complete successfuly.
# If the MV write handler is not completed after storing the hint, as in
# issue #19529, it remains active until it timeouts, preventing topology changes
# during this time.
@pytest.mark.skip_mode(mode=DEBUG_MODES, reason='the test requires a short timeout for remove_node, but it is unpredictably slow in debug')
async def test_mv_write_to_dead_node(manager: ScyllaClusterManager):
    servers = await manager.servers_add(4, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r3"},
        {"dc": "dc1", "rack": "r3"}
    ])

    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int primary key, v int)")
        await cql.run_async(f"CREATE materialized view {ks}.t_view AS select pk, v from {ks}.t where v is not null primary key (v, pk)")

        await manager.server_stop_gracefully(servers[-1].server_id)

        # Do inserts. some should generate MV writes to the stopped node
        for i in range(100):
            await cql.run_async(f"insert into {ks}.t (pk, v) values ({i}, {i+1})")

        # Remove the node to trigger a topology change.
        # If the MV write is not completed, as in issue #19529, the topology change
        # will be held for long time until the write timeouts.
        # Otherwise, it is expected to complete in short time.
        await manager.remove_node(servers[0].server_id, servers[-1].server_id, timeout=180)


class StaleViewWriteStall(AssertionError):
    pass


# Reproduces SCYLLADB-6303
# A remote view update has a 5 minute timeout, and its write response handler
# pins the token_metadata version of its effective_replication_map until the
# view replica answers. barrier_and_drain waits for stale versions, so a view
# replica which does not answer must not block a topology change that long.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.xfail(reason="SCYLLADB-6303", raises=StaleViewWriteStall)
async def test_unanswered_view_write_during_topology_change(manager: ScyllaClusterManager):
    config = {"write_request_timeout_in_ms": 5000}
    servers = await manager.servers_add(2, config=config)
    cql, hosts = await manager.get_ready_cql(servers)
    base_host = next(h for h in hosts if h.address == str(servers[0].rpc_address))

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.t_view AS SELECT pk, v FROM {ks}.t WHERE v IS NOT NULL AND pk IS NOT NULL PRIMARY KEY (v, pk)")
        await wait_for_view(cql, "t_view", 2)

        # The base replica is on servers[0] and the view replica on servers[1],
        # so the view update is remote.
        await pin_the_only_tablet(manager, ks, "t", servers[0])
        await pin_the_only_tablet(manager, ks, "t_view", servers[1])

        await manager.api.enable_injection(servers[1].ip_addr, "storage_proxy_write_response_pause", one_shot=False)
        await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk, v) VALUES (1, 2)", consistency_level=ConsistencyLevel.ONE), host=base_host)
        await manager.api.wait_for_injection_enter(servers[1].ip_addr, "storage_proxy_write_response_pause")

        add_node_task = asyncio.create_task(manager.server_add(config=config))
        try:
            # Generous relative to the 5 s write timeout, and well below the
            # 5 minute timeout of the view update.
            await asyncio.wait_for(asyncio.shield(add_node_task), timeout=150)
        except asyncio.TimeoutError:
            raise StaleViewWriteStall("The topology change did not complete within 150 s: "
                                      "an unanswered view update pinned a stale token_metadata version")
        finally:
            await manager.api.disable_injection(servers[1].ip_addr, "storage_proxy_write_response_pause")
            await manager.api.message_injection(servers[1].ip_addr, "storage_proxy_write_response_pause")
            await add_node_task

async def test_mv_pairing_during_replace(manager: ScyllaClusterManager):
    servers = await manager.servers_add(3, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"}
    ])
    cql = manager.get_cql()
    await cql.run_async("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2};")
    await cql.run_async("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")
    await cql.run_async("CREATE MATERIALIZED VIEW ks.t_view AS SELECT pk, v FROM ks.t WHERE v IS NOT NULL PRIMARY KEY (v, pk)")

    stop_event = asyncio.Event()
    async def do_writes() -> int:
        i = 0
        while not stop_event.is_set():
            start_time = time.time()
            try:
                await cql.run_async(SimpleStatement(f"INSERT INTO ks.t (pk, v) VALUES ({i}, {i+1})", consistency_level=ConsistencyLevel.ONE))
            except NoHostAvailable as e:
                for _, err in e.errors.items():
                    # ConnectionException can be raised when the node is shutting down.
                    if not isinstance(err, ConnectionException):
                        logger.error(f"Write started {time.time() - start_time}s ago failed: {e}")
                        raise
            except Exception as e:
                logger.error(f"Write started {time.time() - start_time}s ago failed: {e}")
                raise
            i += 1
            await asyncio.sleep(0.1)

    write_task = asyncio.create_task(do_writes())
    metrics_before = await manager.metrics.query(servers[2].ip_addr)
    failed_pairing_before = metrics_before.get('scylla_database_total_view_updates_failed_pairing')

    await manager.server_stop_gracefully(servers[1].server_id)
    await manager.others_not_see_server(server_ip=servers[1].ip_addr)
    replace_cfg = ReplaceConfig(replaced_id = servers[1].server_id, reuse_ip_addr = False, use_host_id = True)
    await manager.server_add(replace_cfg=replace_cfg, property_file={"dc": "dc1", "rack": "r1"},)
    stop_event.set()
    await write_task
    metrics_after = await manager.metrics.query(servers[2].ip_addr)
    failed_pairing_after = metrics_after.get('scylla_database_total_view_updates_failed_pairing')
    assert failed_pairing_before == failed_pairing_after
# Reproduces https://github.com/scylladb/scylladb/issues/21492
# In this test we perform a write that generates a view update while the replication
# factor of the keyspace is being changed and the corresponding base tablet finishes
# the migration at a different time the view tablet does.
@pytest.mark.parametrize("delayed_replica", ["base", "mv"])
@pytest.mark.parametrize("altered_dc", ["dc1", "dc2"])
# FIXME: The test relies on cross-rack tablet migrations. They're forbidden when the configuration option
# `rf_rack_valid_keyspaces` is enabled. On the other hand, materialized views in tablet-based keyspaces
# require the configuration option to be used.
# Hence, we need to rewrite this test.
@pytest.mark.skip_bug(
    link="https://github.com/scylladb/scylladb/issues/26540",
    reason="Test doesn't work with the configuration option rf_rack_valid_keyspaces",
)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mv_rf_change(manager: ScyllaClusterManager, delayed_replica: str, altered_dc: str):
    servers = []
    servers.append(await manager.server_add(config={'rf_rack_valid_keyspaces': False}, property_file={'dc': f'dc1', 'rack': 'myrack1'}))
    servers.append(await manager.server_add(config={'rf_rack_valid_keyspaces': False}, property_file={'dc': f'dc1', 'rack': 'myrack2'}))
    servers.append(await manager.server_add(config={'rf_rack_valid_keyspaces': False}, property_file={'dc': f'dc2', 'rack': 'myrack1'}))
    servers.append(await manager.server_add(config={'rf_rack_valid_keyspaces': False}, property_file={'dc': f'dc2', 'rack': 'myrack2'}))

    cql = manager.get_cql()
    await cql.run_async("CREATE KEYSPACE IF NOT EXISTS ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 1} AND tablets = {'initial': 1}")
    await cql.run_async("CREATE TABLE ks.base (pk int, ck int, PRIMARY KEY (pk, ck))")
    await cql.run_async("CREATE MATERIALIZED VIEW ks.mv AS SELECT pk, ck FROM ks.base WHERE ck IS NOT NULL PRIMARY KEY (ck, pk)")
    await wait_for_view(cql, "mv", 4)

    # We'll wait for a specific tablet migration later in the test, so now wait until
    # the base and view tablets are balanced. There are 4 nodes and 4 tablets, so
    # each replica should have 1 tablet.
    async def replicas_balanced():
        base_replicas = [replica[0] for replica in await get_tablet_replicas(manager, servers[0], "ks", "base", 0)]
        view_replicas = [replica[0] for replica in await get_tablet_replicas(manager, servers[0], "ks", "mv", 0)]
        return len(set(base_replicas) & set(view_replicas)) == 0 or None
    await wait_for(replicas_balanced, time.time() + 60)

    # Insert a row so that there's data to be streamed during tablet migration
    await cql.run_async("INSERT INTO ks.base (pk,ck) VALUES (0,0)")

    # Block (on streaming) the base or view tablet migrations, so that one table will have
    # temporarily more replicas (that aren't pending) than the other.
    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, f"block_tablet_streaming", False, parameters={'keyspace': 'ks', 'table': delayed_replica}) for s in servers])
    ks_fut = cql.run_async(f"ALTER KEYSPACE ks WITH replication = {{'class': 'NetworkTopologyStrategy', '{altered_dc}':2}}")

    # Wait until the not blocked migration finishes before performing a write
    async def first_migration_done():
        stages = await cql.run_async(f"SELECT stage FROM system.tablets WHERE keyspace_name='ks' ALLOW FILTERING")
        logger.info(f"Current stages: {[row.stage for row in stages]}")
        return set([None, "streaming"]) == set([row.stage for row in stages]) or None
    await wait_for(first_migration_done, time.time() + 60)

    async def get_replica_mismatches():
        metrics = await asyncio.gather(*[manager.metrics.query(s.ip_addr) for s in servers])
        if delayed_replica == "base":
            return sum([server_metrics.get('scylla_database_total_view_updates_due_to_replica_count_mismatch') or 0 for server_metrics in metrics])
        else:
            return sum([server_metrics.get('scylla_database_total_view_updates_failed_pairing') or 0 for server_metrics in metrics])
    replica_mismatches_before = await get_replica_mismatches()

    # If the base was delayed, there may be just 1 base replica in the DC even though RF is now 2, so use cl=TWO, one from each DC
    await cql.run_async(SimpleStatement("INSERT INTO ks.base (pk,ck) VALUES (1,1)", consistency_level=ConsistencyLevel.TWO))

    # Unblock the tablet migration to allow the RF change to complete
    await asyncio.gather(*[manager.api.message_injection(s.ip_addr, f"block_tablet_streaming") for s in servers])
    await ks_fut

    # Confirm that the problematic scenario occurred
    replica_mismatches = await get_replica_mismatches()
    assert replica_mismatches == replica_mismatches_before + 1

    # Confirm the content of the view after the migration has finished
    async def migrations_done():
        stages = await cql.run_async(f"SELECT stage FROM system.tablets WHERE keyspace_name='ks' ALLOW FILTERING")
        return [row.stage for row in stages] == [None, None] or None
    await wait_for(migrations_done, time.time() + 60)

    res = await cql.run_async(SimpleStatement(f"SELECT * FROM ks.mv", consistency_level=ConsistencyLevel.ONE))
    assert len(res) == 2

# The same scenario as in the test above, but the RF change affects the first replica in a DC
@pytest.mark.parametrize("delayed_replica", ["base", "mv"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mv_first_replica_in_dc(manager: ScyllaClusterManager, delayed_replica: str):
    servers = []
    # If we run the test with more than 1 shard and the tablet for the view table gets allocated on the same shard as the tablet of the base table,
    # we'll perform an intranode migration of one of these tablets to the other shard. This migration can be confused with the migration to the
    # new dc in the "first_migration_done()" below. To avoid this, run servers with only 1 shard.
    servers.append(await manager.server_add(cmdline=['--smp', '1'], config={"rf_rack_valid_keyspaces": "false"}, property_file={'dc': f'dc1', 'rack': 'myrack1'}))
    servers.append(await manager.server_add(cmdline=['--smp', '1'], property_file={'dc': f'dc2', 'rack': 'myrack1'}))

    cql = manager.get_cql()
    await cql.run_async("CREATE KEYSPACE IF NOT EXISTS ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1} AND tablets = {'initial': 1}")
    await cql.run_async("CREATE TABLE ks.base (pk int, ck int, PRIMARY KEY (pk, ck))")
    await cql.run_async("CREATE MATERIALIZED VIEW ks.mv AS SELECT pk, ck FROM ks.base WHERE ck IS NOT NULL PRIMARY KEY (ck, pk)")
    await wait_for_view(cql, "mv", 2)

    # Insert a row so that there's data to be streamed during tablet migration
    await cql.run_async("INSERT INTO ks.base (pk,ck) VALUES (0,0)")

    # Block (on streaming) the base or view tablet migrations, so that one table will have
    # temporarily more replicas (that aren't pending) than the other.
    await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, f"block_tablet_streaming", False, parameters={'keyspace': 'ks', 'table': delayed_replica}) for s in servers])
    ks_fut = cql.run_async(f"ALTER KEYSPACE ks WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 1}}")

    # Wait until the not blocked migration finishes before performing a write
    async def first_migration_done():
        stages = await cql.run_async(f"SELECT stage FROM system.tablets WHERE keyspace_name='ks' ALLOW FILTERING")
        logger.info(f"Current stages: {[row.stage for row in stages]}")
        return set([None, "streaming"]) == set([row.stage for row in stages]) or None
    await wait_for(first_migration_done, time.time() + 60)

    async def get_replica_mismatches():
        metrics = await asyncio.gather(*[manager.metrics.query(s.ip_addr) for s in servers])
        if delayed_replica == "base":
            return sum([server_metrics.get('scylla_database_total_view_updates_due_to_replica_count_mismatch') or 0 for server_metrics in metrics])
        else:
            return sum([server_metrics.get('scylla_database_total_view_updates_failed_pairing') or 0 for server_metrics in metrics])
    replica_mismatches_before = await get_replica_mismatches()

    await cql.run_async(SimpleStatement("INSERT INTO ks.base (pk,ck) VALUES (1,1)", consistency_level=ConsistencyLevel.ONE))

    # Unblock the tablet migration to allow the RF change to complete
    await asyncio.gather(*[manager.api.message_injection(s.ip_addr, f"block_tablet_streaming") for s in servers])
    await ks_fut

    # Confirm that the problematic scenario occurred
    replica_mismatches = await get_replica_mismatches()
    assert replica_mismatches == replica_mismatches_before + 1

    # Confirm the content of the view after the migration has finished
    async def migrations_done():
        stages = await cql.run_async(f"SELECT stage FROM system.tablets WHERE keyspace_name='ks' ALLOW FILTERING")
        return [row.stage for row in stages] == [None, None] or None
    await wait_for(migrations_done, time.time() + 60)

    res = await cql.run_async(SimpleStatement(f"SELECT * FROM ks.mv", consistency_level=ConsistencyLevel.ONE))
    assert len(res) == 2

# Write to a table with MV with RF=1, generating view updates, while data is migrating
# either by tablet migration (tablets cases) or by bootstrapping a new node (vnodes case), and
# verify all expected rows appear in the MV eventually.
# Checks for issues of view update generation during migration.
# Reproduces #24292
@pytest.mark.parametrize("migration_type", ["tablets_internode", "tablets_intranode", "vnodes"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mv_write_during_migration(manager: ScyllaClusterManager, migration_type: str):
    # RF=1 and fast boot options with streaming don't play well together, so force RBNO for bootstrap
    cmdline = ['--smp', '2', '--logger-log-level', 'raft_topology=debug', "--allowed-repair-based-node-ops", "replace,removenode,rebuild,bootstrap,decommission"]

    servers = await manager.servers_add(3, cmdline=cmdline)
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()

    tablets_enabled = migration_type.startswith("tablets")
    if tablets_enabled:
        keyspace_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'initial': 4}"
    else:
        keyspace_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets={'enabled': false}"

    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (id int primary key, v int)")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.t_by_v AS SELECT * FROM t WHERE v IS NOT NULL AND id IS NOT NULL PRIMARY KEY (v, id)")

        stmt = cql.prepare(f"INSERT INTO {ks}.t(id, v) VALUES(?, ?)")

        stop_event = asyncio.Event()

        async def do_inserts():
            i = 0
            while not stop_event.is_set():
                await asyncio.gather(*[cql.run_async(stmt, [k, -k]) for k in range(i, i + 100)])
                i += 100
                await asyncio.sleep(0.01)
            return i

        async def do_migration():
            try:
                if tablets_enabled:
                    tablet_token = 0
                    replica = await get_tablet_replica(manager, servers[0], ks, 't', tablet_token)
                    src_host = replica[0]
                    src_shard = replica[1]

                    if migration_type == "tablets_internode":
                        # Find a different node to migrate to
                        all_host_ids = [await manager.get_host_id(server.server_id) for server in servers]
                        dst_host = next(host_id for host_id in all_host_ids if host_id != src_host)
                        dst_shard = 0
                    else: # migration_type == "tablets_intranode"
                        # Move to a different shard on the same node
                        dst_host = src_host
                        dst_shard = 1 - src_shard  # Switch between shard 0 and 1

                    await manager.api.move_tablet(servers[0].ip_addr, ks, "t", src_host, src_shard, dst_host, dst_shard, tablet_token)
                else:  # vnodes
                    # bootstrap a new node - token ranges will be migrated to it
                    await manager.server_add(cmdline=cmdline)
            finally:
                stop_event.set()

        insert_task, migration_task = await asyncio.gather(
            asyncio.create_task(do_inserts()),
            asyncio.create_task(do_migration()),
            return_exceptions=True
        )

        # Check for exceptions
        if isinstance(insert_task, Exception):
            raise insert_task
        if isinstance(migration_task, Exception):
            raise migration_task

        actual_inserts = insert_task

        async def all_rows_found():
            rows = await cql.run_async(f"SELECT COUNT(*) AS cnt FROM {ks}.t_by_v")
            if len(rows) == 1 and rows[0].cnt == actual_inserts:
                return True
        try:
            await wait_for(all_rows_found, time.time() + 60)
        except Exception:
            table_rows = await cql.run_async(f"SELECT id, token(id) AS tk FROM {ks}.t")
            id_to_token = {row.id: row.tk for row in table_rows}
            mv_rows = await cql.run_async(f"SELECT * FROM {ks}.t_by_v")
            missing_id = id_to_token.keys() - {row.id for row in mv_rows}
            for mid in missing_id:
                logger.error("Missing MV row for id %s base token %s", mid, id_to_token[mid])
            logger.error(f"Expected {actual_inserts} rows, got {len(mv_rows)} in MV")
            raise

# Reproduces #26976
# Write to a table with MV while a new node is joining, right after the join is completed
# on the topology coordinator, but the joining node is delayed in applying the group0 state.
# The joining node receives base mutations from the other nodes to apply as the new replica,
# and it also should generate view updates for them while in a joining state.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mv_write_during_node_join(manager: ScyllaClusterManager):
    cmdline = ['--logger-log-level', 'storage_service=debug', '--logger-log-level', 'raft_topology=debug']
    servers = await manager.servers_add(1, cmdline=cmdline)
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (id int PRIMARY KEY, val int)")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.t_by_v AS SELECT * FROM {ks}.t WHERE val IS NOT NULL PRIMARY KEY (val, id)")

        log0 = await manager.server_open_log(servers[0].server_id)
        m = await log0.mark()

        # Add a new node with delayed group0 apply
        logger.info("Adding a new node")
        server_add_task = asyncio.create_task(manager.server_add(
            config={'error_injections_at_startup': ['group0_state_machine::delay_apply']}, cmdline=cmdline))

        await log0.wait_for("has joined the cluster", from_mark=m, timeout=60)

        # Write while the coordinator has finished the node join and sees it as a normal replica, but the new node
        # is in an older state (preferably before write_both_read_new for the test).
        logger.info("Writing rows to the table")
        N = 100
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.t (id, val) VALUES ({i}, {i+1})") for i in range(N)])

        await server_add_task

        logger.info("Verifying rows in the materialized view")
        async def all_rows_found():
            rows = await cql.run_async(f"SELECT COUNT(*) AS cnt FROM {ks}.t_by_v")
            if len(rows) == 1 and rows[0].cnt == N:
                return True
        await wait_for(all_rows_found, time.time() + 60)

# In this test we stop the server shortly after starting generating a view update.
# The view update is delayed, so the cleanup code processed after the update executes
# while we're already shutting down. This code should not reference any objects destroyed
# earlier in the shutdown sequence. The test passes if the server doesn't crash during shutdown.
# Reproduces issue SCYLLADB-2301
@pytest.mark.skip_mode(mode='release', reason="error injections aren't enabled in release mode")
async def test_no_crash_on_shutdown_with_pending_remote_view_update(manager: ScyllaClusterManager) -> None:
    node_count = 2
    servers = await manager.servers_add(node_count, config={'tablets_mode_for_new_keyspaces': 'enabled'})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        # await cql.run_async(f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} AND tablets = {{'initial': 1}}")
        await cql.run_async(f"CREATE TABLE {ks}.tab (key int, c int, PRIMARY KEY (key, c))")
        await cql.run_async(f"CREATE MATERIALIZED VIEW {ks}.mv AS SELECT * FROM {ks}.tab "
                        "WHERE c IS NOT NULL and key IS NOT NULL PRIMARY KEY (c, key)")

        await wait_for_view(cql, 'mv', node_count)

        # Pin base and view on different servers to ensure remote view updates
        await pin_the_only_tablet(manager, ks, "tab", servers[0])
        await pin_the_only_tablet(manager, ks, "mv", servers[1])

        # delay_before_remote_view_update delays remote view updates by 500ms.
        # This ensures the update is still in-flight when we stop the server.
        await manager.api.enable_injection(servers[0].ip_addr, "delay_before_remote_view_update", one_shot=False)

        # Insert a row — this triggers a fire-and-forget remote view update
        # that will be delayed 500ms by the injection.
        await cql.run_async(f"INSERT INTO {ks}.tab (key, c) VALUES (1, 1)")

        # Stop the server immediately. The remote view update is still pending
        # (held by the 500ms injection sleep). During shutdown, VUG is destroyed
        # while the detached continuation still references it.
        # Without the fix, this crashes with exit code -11 (SIGSEGV).
        await manager.server_stop_gracefully(servers[0].server_id)
        # Start the server again for clean test shutdown
        await manager.server_start(servers[0].server_id)


@pytest.mark.parametrize(
    ("tablets_enabled", "enable_repair_based_node_ops"),
    [
        pytest.param(True, None, id="tablets"),
        pytest.param(False, True, id="vnodes_with_rbno"),
        pytest.param(False, False, id="vnodes_without_rbno"),
    ],
)
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_mv_resurrected_rows_after_decommission_interrupt(
        manager: ScyllaClusterManager, tablets_enabled: bool, enable_repair_based_node_ops: bool | None) -> None:
    """Verify an interrupted decommission cannot resurrect base or MV rows (SCYLLADB-3805).

    Decommission writes streamed data to its future owners before the topology transition
    commits. If it is interrupted at that point, those nodes temporarily contain data they
    do not own. Cleanup must remove those copies so they cannot reappear after tombstone GC
    and a later removenode operation.
    """
    config = {'tablets_mode_for_new_keyspaces': 'enabled' if tablets_enabled else 'disabled'}
    if enable_repair_based_node_ops is not None:
        config['enable_repair_based_node_ops'] = enable_repair_based_node_ops
    if enable_repair_based_node_ops is True:
        config['allowed_repair_based_node_ops'] = 'decommission'
    cmdline = ['--logger-log-level', 'repair=debug']

    property_file = [
        {'dc': 'dc1', 'rack': 'rack1'},
        {'dc': 'dc1', 'rack': 'rack2'},
        {'dc': 'dc1', 'rack': 'rack3'},
        {'dc': 'dc1', 'rack': 'rack3'}]

    servers = await manager.servers_add(4, config=config, cmdline=cmdline, property_file=property_file)
    cql = manager.get_cql()
    keyspace_options = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
    if tablets_enabled:
        keyspace_options += " AND tablets = {'initial': 1}"
        # Keep the explicitly selected tablet replicas stable until decommission starts.
        # Node operations can still migrate tablets while background balancing is disabled.
        await manager.disable_tablet_balancing()
    else:
        keyspace_options += " AND tablets = {'enabled': false}"

    async with new_test_keyspace(manager, keyspace_options) as ks:
        table = 'users'
        view = 'users_by_state'
        gc_grace_seconds = 1
        await cql.run_async(f"CREATE TABLE {ks}.{table} (username int PRIMARY KEY, state int) WITH gc_grace_seconds = {gc_grace_seconds}")
        await cql.run_async(
            f"CREATE MATERIALIZED VIEW {ks}.{view} AS SELECT * FROM {ks}.{table} "
            "WHERE state IS NOT NULL AND username IS NOT NULL PRIMARY KEY (state, username)"
        )
        await cql.run_async(f"ALTER MATERIALIZED VIEW {ks}.{view} WITH gc_grace_seconds = {gc_grace_seconds}")
        await wait_for_view(cql, view, len(servers))

        key = 0
        rack3_servers = [server for server in servers if server.rack == 'rack3']
        if tablets_enabled:
            # The base and view have different partition keys, so their tablet maps are
            # independent. Put the rack3 replica of both single-tablet maps on the same
            # node, ensuring that decommission streams both rows.
            decommissioned = rack3_servers[-1]
            decommissioned_host_id = await manager.get_host_id(decommissioned.server_id)
            servers_by_host_id = {await manager.get_host_id(server.server_id): server for server in servers}
            for table_name in (table, view):
                replicas = await get_tablet_replicas(manager, servers[0], ks, table_name, 0)
                if decommissioned_host_id not in [host_id for host_id, _ in replicas]:
                    source_host_id, source_shard = next(
                        replica for replica in replicas if servers_by_host_id[replica[0]].rack == decommissioned.rack)
                    await manager.api.move_tablet(
                        servers[0].ip_addr, ks, table_name,
                        source_host_id, source_shard, decommissioned_host_id, 0, 0)
        else:
            # Pick the rack3 node which owns this token instead of relying on a large
            # probabilistic set of rows to hit the node selected for decommission.
            base_endpoints = await manager.api.natural_endpoints(servers[0].ip_addr, ks, table, str(key))
            decommissioned = next(server for server in rack3_servers if server.ip_addr in base_endpoints)

        for table_name in (table, view):
            endpoints = await manager.api.natural_endpoints(servers[0].ip_addr, ks, table_name, str(key))
            assert decommissioned.ip_addr in endpoints, f"{decommissioned} does not own {table_name} row {key}"
        survivors = [server for server in servers if server != decommissioned]

        insert = cql.prepare(f"INSERT INTO {ks}.{table} (username, state) VALUES (?, ?)")
        insert.consistency_level = ConsistencyLevel.ALL
        await cql.run_async(insert, (key, key))

        # Put the original base and view data on disk before the topology change,
        # so cleanup and compaction exercise the SSTable resurrection path instead
        # of depending on incidental memtable flush timing.
        await asyncio.gather(*(manager.api.keyspace_flush(server.ip_addr, ks) for server in servers))

        # Both repair-based and legacy decommission reach this injection after all
        # streamed data is durable, but before reporting success to the topology
        # coordinator. Waiting here establishes the state required by this regression:
        # temporary data exists on future owners while decommission is still uncommitted.
        injection = 'decommission_streaming_done_wait'
        await manager.api.enable_injection(decommissioned.ip_addr, injection, one_shot=True)

        logs = [await manager.server_open_log(server.server_id) for server in servers]
        marks = [await log.mark() for log in logs]
        decommission_task = asyncio.create_task(manager.decommission_node(decommissioned.server_id))
        deadline = time.time() + 60
        await manager.api.wait_for_injection_enter(decommissioned.ip_addr, injection, deadline=deadline)
        assert not any([await log.grep("raft_topology - streaming completed", from_mark=mark) for log, mark in zip(logs, marks)]), "decommission streaming completed before the node was stopped"
        await manager.server_stop(decommissioned.server_id, convict=True)

        [decommission_result] = await asyncio.gather(decommission_task, return_exceptions=True)
        assert isinstance(decommission_result, Exception), "decommission unexpectedly completed after its node was stopped"

        await wait_for_first_completed([log.wait_for("raft_topology - rollback.*after decommissioning failure, moving transition state to rollback to normal",
                from_mark=mark, timeout=60) for log, mark in zip(logs, marks)], timeout=65)

        await manager.server_start(decommissioned.server_id)
        await wait_for_token_ring_and_group0_consistency(manager, time.time() + 60)
        cql = manager.get_cql()

        await asyncio.gather(*(manager.api.cleanup_keyspace(server.ip_addr, ks) for server in servers))

        delete = cql.prepare(f"DELETE FROM {ks}.{table} WHERE username = ?")
        delete.consistency_level = ConsistencyLevel.ALL
        await cql.run_async(delete, (key,))
        await asyncio.sleep(gc_grace_seconds + 1)
        await asyncio.gather(*(manager.api.keyspace_compaction(server.ip_addr, ks) for server in servers))

        await manager.server_stop(decommissioned.server_id, convict=True)
        await manager.remove_node(survivors[0].server_id, decommissioned.server_id)
        await wait_for_token_ring_and_group0_consistency(manager, time.time() + 60)
        await asyncio.gather(*(manager.api.drop_sstable_caches(server.ip_addr) for server in survivors))

        cql = manager.get_cql()
        base_rows = await cql.run_async(SimpleStatement(f"SELECT * FROM {ks}.{table}", consistency_level=ConsistencyLevel.ALL))
        view_rows = await cql.run_async(SimpleStatement(f"SELECT * FROM {ks}.{view}", consistency_level=ConsistencyLevel.ALL))
        assert list(base_rows) == []
        assert list(view_rows) == []
