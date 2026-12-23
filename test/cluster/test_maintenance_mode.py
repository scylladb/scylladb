#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from cassandra.protocol import ConfigurationException
from cassandra.connection import UnixSocketEndPoint
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra.query import SimpleStatement, ConsistencyLevel

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.driver_utils import safe_driver_shutdown
from test.pylib.tablets import get_all_tablet_replicas
from test.pylib.util import gather_safely, wait_for_cql_and_get_hosts
from test.cluster.util import create_new_test_keyspace

import pytest
import logging
import socket
import time
from typing import TypeAlias

logger = logging.getLogger(__name__)

async def test_maintenance_mode(manager: ScyllaClusterManager):
    """
    The test checks that in maintenance mode server A is not available for other nodes and for clients.
    It is possible to connect by the maintenance socket to server A and perform local CQL operations.

    The test is run with multiple keyspaces with different configurations (replication strategy, RF, tablets enabled).
    It initially used only SimpleStrategy and RF=1, which hid https://github.com/scylladb/scylladb/issues/27988. To keep
    the test fast, the tasks for different keyspaces are performed concurrently, and server A is started in maintenance
    mode only once.
    """
    max_rf = 3
    servers = await manager.servers_add(max_rf, auto_rack_dc='dc1')
    server_a = servers[0]
    host_id_a = await manager.get_host_id(server_a.server_id)
    socket_endpoint = UnixSocketEndPoint(await manager.server_get_maintenance_socket_path(server_a.server_id))

    # For the move_tablet API.
    await manager.disable_tablet_balancing()

    # An exclusive connection to server A is needed for requests with LocalStrategy.
    cluster = manager.con_gen([server_a.ip_addr], load_balancing_policy=WhiteListRoundRobinPolicy([server_a.ip_addr]))
    cql = cluster.connect()

    # (replication strategy, Optional[replication factor], tablets enabled)
    KeyspaceOptions: TypeAlias = tuple[str, int | None, bool]
    keyspace_options: list[KeyspaceOptions] = []
    keyspace_options.append(('EverywhereStrategy', None, False))
    keyspace_options.append(('LocalStrategy', None, False))
    for rf in range(1, max_rf + 1):
        keyspace_options.append(('SimpleStrategy', rf, False))
        for tablets_enabled in [True, False]:
            keyspace_options.append(('NetworkTopologyStrategy', rf, tablets_enabled))

    key_on_server_a_per_table: dict[str, int] = dict()

    async def prepare_table(options: KeyspaceOptions):
        replication_strategy, rf, tablets_enabled = options
        rf_string = "" if rf is None else f", 'replication_factor': {rf}"
        ks = await create_new_test_keyspace(cql,
                f"""WITH REPLICATION = {{'class': '{replication_strategy}'{rf_string}}}
                AND tablets = {{'enabled': {str(tablets_enabled).lower()}, 'initial': 1}}""")
        rf_tag = "" if rf is None else f"rf{rf}"
        tablets_tag = "tablets" if tablets_enabled else "vnodes"
        table_suffix = f"{replication_strategy.lower()}_{rf_tag}_{tablets_tag}"
        table = f"{ks}.{table_suffix}"
        await cql.run_async(f"CREATE TABLE {table} (k int PRIMARY KEY, v int)")
        logger.info(f"Created table {table}")

        async def insert_one(cl: ConsistencyLevel):
            key = 1
            insert_stmt = SimpleStatement(f"INSERT INTO {table} (k, v) VALUES ({key}, {key})",
                                          consistency_level=cl)
            await cql.run_async(insert_stmt)
            key_on_server_a_per_table[table] = key

        if replication_strategy == 'LocalStrategy':
            await insert_one(ConsistencyLevel.ONE)
            return

        if tablets_enabled:
            await insert_one(ConsistencyLevel.ALL)

            logger.info(f"Ensuring that a tablet replica is on {server_a} for table {table}")
            [tablet] = await get_all_tablet_replicas(manager, server_a, ks, table_suffix)
            if host_id_a not in [r[0] for r in tablet.replicas]:
                assert rf < max_rf
                any_replica = tablet.replicas[0]
                logger.info(f"Moving tablet from {any_replica} to {server_a} for table {table}")
                await manager.api.move_tablet(server_a.ip_addr, ks, table_suffix,
                                              any_replica[0], any_replica[1],
                                              host_id_a, 0,
                                              tablet.last_token)
            return

        # This path is executed only for vnodes-based keyspaces.

        # Token ranges of the server A
        # [(start_token, end_token)]
        ranges = [(int(row[0]), int(row[1])) for row in await cql.run_async(f"""SELECT start_token, end_token
                                                                                FROM system.token_ring WHERE keyspace_name = '{ks}'
                                                                                AND endpoint = '{server_a.ip_addr}' ALLOW FILTERING""")]

        # Insert data to the cluster until a key is stored on server A.
        new_key = 0
        while table not in key_on_server_a_per_table:
            if new_key == 1000:
                # The probability of reaching this code is (2/3)^1000 for RF=1 and lower for greater RFs. This is much
                # less than, for example, the probability of a UUID collision, so worrying about this would be silly.
                # It could still happen due to a bug, and then we want to know about it, so we fail the test.
                pytest.fail(f"Could not find a key on server {server_a} after inserting 1000 keys")
            new_key += 1

            insert_stmt = SimpleStatement(f"INSERT INTO {table} (k, v) VALUES ({new_key}, {new_key})",
                                          consistency_level=ConsistencyLevel.ALL)
            await cql.run_async(insert_stmt)

            res = await cql.run_async(f"SELECT token(k) FROM {table} WHERE k = {new_key}")
            assert len(res) == 1
            token = res[0][0]
            for start, end in ranges:
                if (start < end and start < token <= end) or (start >= end and (token <= end or start < token)):
                    logger.info(f"Found key {new_key} with token {token} on server {server_a} for table {table}")
                    key_on_server_a_per_table[table] = new_key

    logger.info("Preparing tables")
    await gather_safely(*(prepare_table(options) for options in keyspace_options))

    # Start server A in maintenance mode
    await manager.server_stop_gracefully(server_a.server_id)
    await manager.server_update_config(server_a.server_id, "maintenance_mode", True)
    await manager.server_start(server_a.server_id)

    log = await manager.server_open_log(server_a.server_id)
    await log.wait_for(r"initialization completed \(maintenance mode\)")

    # Check that the regular CQL port is not available
    assert socket.socket(socket.AF_INET, socket.SOCK_STREAM).connect_ex((server_a.ip_addr, 9042)) != 0

    maintenance_cluster = manager.con_gen([socket_endpoint],
                                      load_balancing_policy=WhiteListRoundRobinPolicy([socket_endpoint]))
    maintenance_cql = maintenance_cluster.connect()

    async def update_table_in_maintenance_mode(table: str, key: int):
        # Check that local data is available in maintenance mode
        select_stm = SimpleStatement(f"SELECT v FROM {table} WHERE k = {key}", consistency_level=ConsistencyLevel.ONE)
        res = await maintenance_cql.run_async(select_stm)
        assert len(res) == 1 and res[0][0] == key, f"Expected {key} for table {table}"

        update_stm = SimpleStatement(f"UPDATE {table} SET v = {key + 1} WHERE k = {key}",
                                     consistency_level=ConsistencyLevel.ONE)
        await maintenance_cql.run_async(update_stm)

    logger.info("Updating tables in maintenance mode")
    await gather_safely(*(update_table_in_maintenance_mode(table, key)
                        for table, key in key_on_server_a_per_table.items()))

    # Check that group0 operations are disabled
    with pytest.raises(ConfigurationException, match="cannot start group0 operation in the maintenance mode"):
        await create_new_test_keyspace(
                maintenance_cql, "WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")

    # Ensure that another server recognizes server A as being shutdown, not as being alive.
    cql_b, [host_b] = await manager.get_ready_cql([servers[1]])
    res = await cql_b.run_async(f"SELECT status FROM system.cluster_status WHERE peer = '{server_a.ip_addr}'",
                                host=host_b)
    assert len(res) == 1
    assert res[0][0] == "shutdown"

    await manager.server_stop_gracefully(server_a.server_id)

    # Restart in normal mode
    await manager.server_update_config(server_a.server_id, "maintenance_mode", False)
    await manager.server_start(server_a.server_id, wait_others=1)
    await wait_for_cql_and_get_hosts(cql, [server_a], time.time() + 60)
    await manager.servers_see_each_other(servers)

    async def check_table_in_normal_mode(table: str, key: int):
        # Check if the changes made in maintenance mode are persisted
        select_stm = SimpleStatement(f"SELECT v FROM {table} WHERE k = {key}", consistency_level=ConsistencyLevel.ALL)
        res = await cql.run_async(select_stm)
        assert len(res) == 1 and res[0][0] == key + 1, f"Expected {key + 1} for table {table}"

    logger.info("Checking tables in normal mode")
    await gather_safely(*(check_table_in_normal_mode(table, key) for table, key in key_on_server_a_per_table.items()))

    safe_driver_shutdown(cluster)
    safe_driver_shutdown(maintenance_cluster)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_maintenance_mode_without_tablet_metadata_keeps_the_commitlog(manager: ScyllaClusterManager):
    """
    A node in maintenance mode starts even if its tablet metadata fails to load, so that a broken
    system.tablets can be fixed. Such a start loads no table of a tablet keyspace, so the commitlog
    replay skips their writes, and every raft batch. Check that it keeps the segments that hold
    them, so that the next normal start replays them, for a table and a strongly consistent table,
    and that a table without tablets is still replayed in the maintenance run.
    """
    # The rows stay in the commitlog only: the limit is big enough that nothing is flushed
    # before the crash, and batch mode writes a row to disk before the write is acknowledged.
    server = await manager.server_add(config={'commitlog_total_space_in_mb': 10000, 'commitlog_sync': 'batch'})
    cql, _ = await manager.get_ready_cql([server])

    tables = []
    for options in ["AND tablets = {'enabled': false}",
                    "AND tablets = {'initial': 1}",
                    "AND tablets = {'initial': 1} AND consistency = 'global'"]:
        ks = await create_new_test_keyspace(cql,
                f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} {options}")
        table = f"{ks}.test"
        await cql.run_async(f"CREATE TABLE {table} (k int PRIMARY KEY, v int)")
        await cql.run_async(f"INSERT INTO {table} (k, v) VALUES (1, 1)")
        tables.append(table)
    vnode_table = tables[0]

    await manager.server_stop(server.server_id, convict=False)

    await manager.server_update_config(server.server_id, "maintenance_mode", True)
    await manager.server_update_config(server.server_id, "error_injections_at_startup",
                                       ["fail_loading_tablet_metadata"])
    log = await manager.server_open_log(server.server_id)
    mark = await log.mark()
    await manager.server_start(server.server_id)
    await log.wait_for(r"initialization completed \(maintenance mode\)", from_mark=mark)

    socket_endpoint = UnixSocketEndPoint(await manager.server_get_maintenance_socket_path(server.server_id))
    maintenance_cluster = manager.con_gen([socket_endpoint],
                                          load_balancing_policy=WhiteListRoundRobinPolicy([socket_endpoint]))
    maintenance_cql = maintenance_cluster.connect()
    rows = await maintenance_cql.run_async(f"SELECT v FROM {vnode_table} WHERE k = 1")
    assert len(rows) == 1 and rows[0].v == 1, f"the row of {vnode_table} is not replayed in maintenance mode"
    safe_driver_shutdown(maintenance_cluster)

    await manager.server_stop_gracefully(server.server_id)

    await manager.server_update_config(server.server_id, "maintenance_mode", False)
    await manager.server_update_config(server.server_id, "error_injections_at_startup", [])
    await manager.server_start(server.server_id)
    cql, _ = await manager.get_ready_cql([server])

    for table in tables:
        rows = await cql.run_async(f"SELECT v FROM {table} WHERE k = 1")
        assert len(rows) == 1 and rows[0].v == 1, f"the row of {table} is lost"


async def test_audited_statement_in_maintenance_mode(manager: ScyllaClusterManager):
    """
    The audit storage is not started in maintenance mode. An audited statement must still run,
    and leave its record in the node's log, without an internal error, which aborts the node here.
    Reproduces SCYLLADB-7721.
    """
    server = await manager.server_add(config={"audit": "table", "audit_categories": "DCL"})
    cql, _ = await manager.get_ready_cql([server])
    log = await manager.server_open_log(server.server_id)
    stmt = "LIST ALL PERMISSIONS"
    dropped = rf"Audit log dropped \(maintenance mode\): .* category DCL .* query '{stmt}'"

    socket_endpoint = UnixSocketEndPoint(await manager.server_get_maintenance_socket_path(server.server_id))

    async def run_on_maintenance_socket():
        cluster = manager.con_gen([socket_endpoint], load_balancing_policy=WhiteListRoundRobinPolicy([socket_endpoint]))
        await cluster.connect().run_async(stmt)
        safe_driver_shutdown(cluster)

    # In normal mode the statement is audited to the table.
    await run_on_maintenance_socket()
    rows = await cql.run_async(SimpleStatement("SELECT operation FROM audit.audit_log", consistency_level=ConsistencyLevel.ONE))
    assert [row.operation for row in rows] == [stmt]
    assert not await log.grep(dropped)

    await manager.server_stop_gracefully(server.server_id)
    await manager.server_update_config(server.server_id, "maintenance_mode", True)
    mark = await log.mark()
    await manager.server_start(server.server_id)
    await log.wait_for(r"initialization completed \(maintenance mode\)", from_mark=mark)

    await run_on_maintenance_socket()
    assert len(await log.grep(dropped, from_mark=mark)) == 1
