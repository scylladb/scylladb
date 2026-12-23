#
# Copyright (C) 2022-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import pytest
import logging
import time
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.random_tables import RandomTables
from test.pylib.util import wait_for_cql_and_get_hosts
from test.cluster.util import new_test_keyspace, new_test_table, reconnect_driver
from test.pylib.random_tables import Column, TextType

logger = logging.getLogger(__name__)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_reboot(request, manager: ScyllaClusterManager):
    # Check that commitlog provides durability in case of a node reboot.
    #
    # 1. start a node with commitlog_sync: batch
    # 2. create a test table t
    # 3. write some data to the table and truncate it, now a truncation record should be created
    # 4. cleanly restart a node with enabled injection decrease_schema_commitlog_base_segment_id,
    #    this allows to set new segment id to zero, which imitates machine reboot
    # 5. write some data into t
    # 6. save its current content in local variable
    # 7. kill -9 the node and restart it
    # 8. check the table content is preserved

    server_info = await manager.server_add(config={
        'commitlog_sync': 'batch'
    })
    cql = manager.cql
    await wait_for_cql_and_get_hosts(cql, [server_info], time.time() + 60)
    logger.info("Node started")

    random_tables = RandomTables(request.node.name, manager, "ks", 1)
    await random_tables.add_table(name='t', pks=1, columns=[
        Column(name="key", ctype=TextType),
        Column(name="value", ctype=TextType)
    ])
    logger.info("Test table created")

    async def load_table() -> list:
        result = await cql.run_async("select * from ks.t")
        result.sort()
        return result
    def save_table(k: str, v: str):
        return cql.run_async("insert into ks.t(key, value) values (%s, %s)",
                             parameters = [k, v])

    test_rows_count = 10
    futures = []
    for i in range(0, test_rows_count):
        futures.append(save_table(f'key_{i}', f'value_{i}'))
    await asyncio.gather(*futures)
    logger.info("Some data is written into test table")

    await cql.run_async("truncate table ks.t")
    logger.info("Test table is truncated")

    await manager.server_stop_gracefully(server_info.server_id)
    await manager.server_update_config(server_info.server_id,
                                       'error_injections_at_startup',
                                       ['decrease_commitlog_base_segment_id'])
    await manager.server_start(server_info.server_id)
    cql = await reconnect_driver(manager)
    await wait_for_cql_and_get_hosts(cql, [server_info], time.time() + 60)
    logging.info("Node is restarted with decrease_schema_commitlog_base_segment_id injection")

    futures = []
    for i in range(0, test_rows_count):
        futures.append(save_table(f'new_key_{i}', f'new_value_{i}'))
    await asyncio.gather(*futures)
    logger.info("Some new data is written into test table")

    table_content_before_crash = await load_table()
    await manager.server_stop(server_info.server_id, convict=False)
    await manager.server_start(server_info.server_id)
    cql = await reconnect_driver(manager)
    await wait_for_cql_and_get_hosts(cql, [server_info], time.time() + 60)
    logging.info("Node is killed and restarted")

    table_content_after_crash = await load_table()
    logging.info(f"table content before crash [{table_content_before_crash}], "
                 f"after crash [{table_content_after_crash}]")
    assert table_content_before_crash == table_content_after_crash


async def test_unsafe_ignore_truncation_record_value(manager: ScyllaClusterManager):
    """
    Check that commitlog replay honors the value of unsafe_ignore_truncation_record.

    With an explicit false, rows truncated before a crash must stay deleted.
    With true, the same rows must come back: this shows that they really are in
    the replayed commitlog, so the check for false is not trivially satisfied.

    Reproduces SCYLLADB-7590.
    """
    server = await manager.server_add(config={'commitlog_sync': 'batch'})
    cql, _ = await manager.get_ready_cql([server])

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks, \
            new_test_table(manager, ks, "pk int PRIMARY KEY") as table:
        truncated = set(range(10))
        kept = set(range(10, 20))

        for ignore, expected in [(False, kept), (True, truncated | kept)]:
            await asyncio.gather(*(cql.run_async(f"INSERT INTO {table} (pk) VALUES ({pk})") for pk in truncated))
            await cql.run_async(f"TRUNCATE {table}")
            await asyncio.gather(*(cql.run_async(f"INSERT INTO {table} (pk) VALUES ({pk})") for pk in kept))

            await manager.server_stop(server.server_id, convict=False)
            await manager.server_update_config(server.server_id, 'unsafe_ignore_truncation_record', ignore)
            await manager.server_start(server.server_id)
            cql = await reconnect_driver(manager)
            await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)

            rows = {row.pk for row in await cql.run_async(f"SELECT pk FROM {table}")}
            assert rows == expected, f"wrong rows after replay with unsafe_ignore_truncation_record={ignore}"
