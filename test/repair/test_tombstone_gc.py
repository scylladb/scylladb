#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
from datetime import datetime, timezone
from functools import partial
import json
import logging
import time
import pytest

from cassandra.query import SimpleStatement, ConsistencyLevel

from test import DEBUG_MODES
from test.cluster.cluster_specs import EmptyCluster, use_cluster
from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster import ScyllaCluster
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts
from test.cluster.util import delete_discovery_state_and_group0_id, delete_raft_group_data, disable_schema_agreement_wait, find_recovery_leader_after_apply_committed, new_test_keyspace, new_test_table, reconnect_driver

pytestmark = use_cluster(EmptyCluster)

logger = logging.getLogger(__name__)


def check_tombstone_gc_mode(cql, table, mode):
    s = list(cql.execute(f"DESC {table}"))[0].create_statement
    assert f"'mode': '{mode}'" in s


class TwoNodes(EmptyCluster):
    """Two nodes in dc1, on racks of their own, that tests of the module share.

    Each test that asks for them drops the keyspace it creates, so recycle() puts nothing back.
    """
    scope = "module"

    async def setup(self, cluster: ScyllaCluster) -> None:
        await cluster.servers_add(2, auto_rack_dc="dc1")


@use_cluster(TwoNodes)
@pytest.mark.parametrize("rf", [1, 2])
@pytest.mark.parametrize("tablets", [True, False])
async def test_default_tombstone_gc(manager: ScyllaClusterManager, rf: int, tablets: bool):
    cql = manager.get_cql()
    tablets_enabled = "true" if tablets else "false"
    async with new_test_keyspace(manager, f"with replication = {{ 'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} and tablets = {{ 'enabled': {tablets_enabled} }}") as keyspace:
        async with new_test_table(manager, keyspace, "p int primary key, x int") as table:
            check_tombstone_gc_mode(cql, table, "repair")


@use_cluster(TwoNodes)
@pytest.mark.parametrize("rf", [1, 2])
@pytest.mark.parametrize("tablets", [True, False])
async def test_default_tombstone_gc_does_not_override(manager: ScyllaClusterManager, rf: int, tablets: bool):
    cql = manager.get_cql()
    tablets_enabled = "true" if tablets else "false"
    async with new_test_keyspace(manager, f"with replication = {{ 'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} and tablets = {{ 'enabled': {tablets_enabled} }}") as keyspace:
        async with new_test_table(manager, keyspace, "p int primary key, x int", " with tombstone_gc = {'mode': 'disabled'}") as table:
            await cql.run_async(f"ALTER TABLE {table} add y int")
            check_tombstone_gc_mode(cql, table, "disabled")


async def test_group0_tombstone_gc(manager: ScyllaClusterManager):
    """
    Regression test for #15607.

    Test that the tombstones are being cleaned after the group 0 catching up.

    Test #1:
        Arrange:
            - start 3 nodes
        Act:
            - create new group0 tombstones by updating the schema (create/alter/delete randome tables)
        Assert:
            - the tombstones are cleaned up eventually

    Test #2:
        Arrange:
            - stop one of the nodes
        Act:
            - create new group0 tombstones by updating the schema (create/alter/delete randome tables)
        Assert:
            - the tombstones are not cleaned up (one of the nodes is down, so they can't catch up)

    Test #3:
        Arrange:
            - start the node again
        Act:
            - tombstones exist from the previous test
        Assert:
            - the tombstones are cleaned up eventually

    Test #4:
        Regression test for https://github.com/scylladb/scylladb/issues/26534

        Arrange:
            - kill one of the nodes
        Act:
            - create new group0 tombstones by updating the schema (create/alter/delete random tables),
            - perform the Raft-based recovery procedure, which creates a new group0
        Assert:
            - (4a) the tombstones are not cleaned up after both live nodes join the new group0 even though the killed
              node doesn't belong to it,
            - (4b) the tombstones are cleaned up after removing the killed node
    """
    cmdline = [
        # disabling caches as the tombstones still remain in the cache even after the compaction
        # (the alternative would be to drop the caches after the compaction or to filter the mutation fragments listing)
        '--enable-cache', '0',
    ]
    cfg = {
        'group0_tombstone_gc_refresh_interval_in_ms': 1000,  # this is 1 hour by default
    }
    servers = await manager.servers_add(3, cmdline=cmdline, config=cfg, property_file=[
        {"dc": "dc1", "rack": "r1"},
        {"dc": "dc1", "rack": "r2"},
        {"dc": "dc1", "rack": "r2"}])

    cql = manager.get_cql()
    hosts = [(await wait_for_cql_and_get_hosts(cql, [s], time.time() + 60))[0]
             for s in servers]

    host_primary = hosts[0]

    # create/alter/drop a few tables
    async def alter_system_schema(keyspace=None, table_count=3):
        if not keyspace:
            async with new_test_keyspace(manager, "with replication = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 2}", host=host_primary) as keyspace:
                await alter_system_schema(keyspace, table_count)
                return

        for _ in range(table_count):
            async with new_test_table(manager, keyspace, "p int primary key, x int", host=host_primary, reuse_tables=False) as table:
                await cql.run_async(f"ALTER TABLE {table} add y int")

    def get_tombstone(row):
        if row.metadata is None:
            return None
        metadata = json.loads(row.metadata)
        return metadata.get("tombstone")

    async def list_tombstones(tombstone_mark, host):
        tombstones = {}
        for tbl in ("tables", "columns"):
            res = list(cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS(system_schema.{tbl})", host=host))
            tombstones[tbl] = []
            for row in res:
                tombstone = get_tombstone(row)
                if tombstone and datetime.fromtimestamp(float(tombstone["timestamp"])/1_000_000, timezone.utc) < tombstone_mark:
                    tombstones[tbl].append(tombstone)
        return tombstones

    async def tombstone_gc_completed(tombstone_mark):
        # flush and compact the keyspace
        await asyncio.gather(*[manager.api.keyspace_flush(srv.ip_addr, "system_schema")
                               for srv in servers])
        await asyncio.gather(*[manager.api.keyspace_compaction(srv.ip_addr, "system_schema")
                               for srv in servers])

        # check the remanining tombstones
        tombstones_count_total = 0
        tombstones_per_host = await asyncio.gather(*[list_tombstones(tombstone_mark, host)
                                                     for host in hosts])
        for tombstones in tombstones_per_host:
            for tbl in tombstones.keys():
                tombstones_remaining = tombstones[tbl]
                tombstones_count = len(tombstones_remaining)
                tombstones_count_total += tombstones_count
                logger.info(f"{tbl} tombstones remaining: {tombstones_count}")
        if tombstones_count_total != 0:
            return None
        return True

    # should usually run much faster than 30s, but left some margin to avoid flakiness
    async def verify_tombstone_gc(tombstone_mark, timeout=30):
        # wait for 2 sec to let the current tombstones fully expire
        await asyncio.sleep(2)

        deadline = time.time() + timeout

        # perform a single change to generate a new state_id and set the previous tombstones to expire
        # (this is needed because we deduct 1s of the tombstone expiration time to account for the changes coming
        # in the same second)
        await alter_system_schema(table_count=1)

        await wait_for(partial(tombstone_gc_completed, tombstone_mark), deadline)

    with disable_schema_agreement_wait(cql):
        async with new_test_keyspace(manager, "with replication = { 'class': 'NetworkTopologyStrategy', 'replication_factor': 2}", host=host_primary) as keyspace:
            await alter_system_schema(keyspace)
            tombstone_mark = datetime.now(timezone.utc)

            # test #1: the tombstones are cleaned up eventually
            await verify_tombstone_gc(tombstone_mark)

            # shut down one server
            down_server = servers.pop()
            down_host = hosts.pop()
            await manager.server_stop_gracefully(down_server.server_id)
            await asyncio.gather(*[manager.server_not_sees_other_server(srv.ip_addr, down_server.ip_addr)
                                   for srv in servers])

            await alter_system_schema(keyspace)
            tombstone_mark = datetime.now(timezone.utc)

            # test #2: the tombstones are not cleaned up when one node is down
            with pytest.raises(AssertionError, match="timed out"):
                # waiting for shorter time (5s normally enough for a successful case, we expect the timeout here)
                await verify_tombstone_gc(tombstone_mark, timeout=5)

            # start the server again
            await manager.server_start(down_server.server_id)
            await asyncio.gather(*[manager.server_sees_other_server(srv.ip_addr, down_server.ip_addr)
                                   for srv in servers])

            servers.append(down_server)
            hosts.append(down_host)

            # make sure the hosts are available (avoid test flakiness because of ConnectionError)
            await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

            # test #3: the tombstones are cleaned up after the node is started again
            await verify_tombstone_gc(tombstone_mark)

            first_group0_id = (await cql.run_async(
                "SELECT value FROM system.scylla_local WHERE key = 'raft_group0_id'"))[0].value

            # Kill one server.
            await manager.server_stop(down_server.server_id, convict=True)
            servers.pop()

            await alter_system_schema(keyspace)
            tombstone_mark = datetime.now(timezone.utc)

            # Start the Raft-based recovery procedure.
            recovery_leader = await find_recovery_leader_after_apply_committed(manager, servers)

            hosts = [(await wait_for_cql_and_get_hosts(cql, [s], time.time() + 60))[0]
                     for s in servers]

            for h in hosts:
                await delete_discovery_state_and_group0_id(cql, h)

            recovery_leader_id = await manager.get_host_id(recovery_leader.server_id)

            async def set_recovery_leader(srv: ServerInfo):
                await manager.server_update_config(srv.server_id, 'recovery_leader', recovery_leader_id)

            # The recovery leader must be restarted first.
            restart_order = [recovery_leader] + [s for s in servers if s.server_id != recovery_leader.server_id]
            await manager.rolling_restart(restart_order, with_down=set_recovery_leader, wait_for_cql=False)

            # TODO: do not reconnect the driver once scylladb/python-driver#295 is fixed.
            # It doesn't go well with disable_schema_agreement_wait above.
            cql = await reconnect_driver(manager)
            cql.cluster.max_schema_agreement_wait = 0
            await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

            # test #4a: the tombstones are not cleaned up after both live nodes join the new group0
            with pytest.raises(AssertionError, match="timed out"):
                await verify_tombstone_gc(tombstone_mark, timeout=5)

            await manager.remove_node(servers[0].server_id, down_server.server_id)

            # test #4b: the tombstones are cleaned up after removing the killed node
            await verify_tombstone_gc(tombstone_mark)

            # Finish the Raft-based recovery procedure. We leave the cluster in a clean state for future tests.
            for srv in servers:
                await manager.server_remove_config_option(srv.server_id, 'recovery_leader')
            for h in hosts:
                await delete_raft_group_data(first_group0_id, cql, h)


@pytest.mark.skip_mode(mode='release', reason="test only needs to run once - allowing only the 'dev' mode")
@pytest.mark.skip_mode(mode=DEBUG_MODES, reason="test only needs to run once - allowing only the 'dev' mode")
async def test_group0_state_id_failure(manager: ScyllaClusterManager):
    """
    Issue #21117 regression test.

    Make sure that the "endpoint_state_map does not contain endpoint" warning is not triggered when the state_id is updated.

    Arrange:
        - start 1 node
    Act:
        - restart the node
    Assert:
        - the "endpoint_state_map does not contain endpoint" didn't appear in the log
    """

    # Start the node

    srv = await manager.server_add()

    # Restart the node

    await manager.server_restart(srv.server_id)

    # Check the log

    log = await manager.server_open_log(srv.server_id)
    matches = await log.grep(r"Fail to apply application_state.*endpoint_state_map does not contain endpoint .* application_states = {GROUP0_STATE_ID")

    assert not matches, "The 'endpoint_state_map does not contain endpoint' warning appeared in the log"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("tablets", (True, False))
async def test_tombstone_gc_rf_one(manager: ScyllaClusterManager, tablets: bool):
    """ Check Tombstone GC with RF=1

    In particular, check that:
    * All tables default to tombstone_gc mode 'repair', even with RF=1
    * When RF=1, tombtone-gc mode 'repair' works like tombstone-gc mode 'immediate'
    * When RF>1, tombstone-gc mode 'repair' works like normal repair-based tombstone gc
    * The above also holds during the RF increase process
    """
    servers = await manager.servers_add(2, auto_rack_dc="dc1", config={'enable_cache': False})

    cql, hosts = await manager.get_ready_cql(servers)

    if tablets:
        tablets_enabled = "true"
        rf1_replication = "['rack1']"
        rf2_replication = "['rack1', 'rack2']"
    else:
        tablets_enabled = "false"
        rf1_replication = "1"
        rf2_replication = "2"

    async def get_partition_tombstone_count(table: str, p: int):
        count = 0
        for host in hosts:
            mf_query = f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE p = {p} AND partition_region = 0 ALLOW FILTERING"
            res = list(await cql.run_async(mf_query.format(keyspace), host=host))
            logger.info(f"Host {host} returned {res}")
            count += len(res)
        return count

    async def check_tombstone_gc(table: str, p: int, rf: int, rf_inc_in_progress: bool):
        await manager.api.log(servers[0].ip_addr, f"check_tombstone_gc({table}, {p}, {rf}, {rf_inc_in_progress})")

        if rf_inc_in_progress:
            assert rf == 1
            consistency_level = ConsistencyLevel.ONE
        else:
            consistency_level = ConsistencyLevel.ALL

        def check_tombstone_count(tombstone_count: int):
            if rf_inc_in_progress:
                assert tombstone_count >= rf and tombstone_count <= rf + 1
            else:
                assert tombstone_count == rf

        await cql.run_async(SimpleStatement(f"DELETE FROM {table} WHERE p = {p}", consistency_level=consistency_level))

        check_tombstone_count(await get_partition_tombstone_count(table, p))

        await asyncio.sleep(1) # wait a bit to ensure the tombstone timestamp is in the past

        await asyncio.gather(*[manager.api.flush_all_keyspaces(srv.ip_addr) for srv in servers])
        await asyncio.gather(*[manager.api.keyspace_compaction(srv.ip_addr, keyspace) for srv in servers])

        tombstone_count = await get_partition_tombstone_count(table, p)
        if rf > 1 or rf_inc_in_progress:
            check_tombstone_count(tombstone_count)
        else:
            assert tombstone_count == 0

    async with new_test_keyspace(manager, f"with replication = {{ 'class': 'NetworkTopologyStrategy', 'dc1': {rf1_replication}}} and tablets = {{ 'enabled': {tablets_enabled} }}") as keyspace:
        async with new_test_table(manager, keyspace, "p int primary key") as table:
            # default should be repair, even with RF=1
            check_tombstone_gc_mode(cql, table, "repair")

            if tablets:
                # Insert some data, to have something to migrate to new replicas later
                await asyncio.gather(*[cql.run_async(f"INSERT INTO {table} (p) VALUES ({x})") for x in range(100, 120)])
                await asyncio.gather(*[manager.api.flush_keyspace(srv.ip_addr, keyspace) for srv in servers])

            await check_tombstone_gc(table, 1, 1, False)

            if tablets:
                log0 = await manager.server_open_log(servers[0].server_id)
                m = await log0.mark()

                # The injection takes the table's name without the keyspace
                await asyncio.gather(*[manager.api.enable_injection(s.ip_addr, f"block_tablet_streaming", False, parameters={'keyspace': keyspace, 'table': table.split('.')[1]}) for s in servers])

            rf_change_fut = cql.run_async(f"ALTER KEYSPACE {keyspace} WITH replication = {{ 'class': 'NetworkTopologyStrategy', 'dc1': {rf2_replication}}}")

            if tablets:
                await log0.wait_for("Initiating tablet streaming", from_mark=m, timeout=60)

                # While RF++ is in progress, tombstone GC should already switch
                # to proper repair mode, even though table still has RF=1
                await check_tombstone_gc(table, 2, 1, True)

                await asyncio.gather(*[manager.api.message_injection(s.ip_addr, f"block_tablet_streaming") for s in servers])

            await rf_change_fut

            await check_tombstone_gc(table, 3, 2, False)
