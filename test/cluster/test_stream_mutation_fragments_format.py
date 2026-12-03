#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import logging
import time

import pytest
from cassandra.cluster import ConsistencyLevel
from cassandra.query import SimpleStatement

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for_cql_and_get_hosts
from test.cluster.util import new_test_keyspace

logger = logging.getLogger(__name__)


@pytest.mark.parametrize("v2_enabled", [True, False])
async def test_stream_mutation_fragments_format(manager: ScyllaClusterManager, v2_enabled: bool):
    """
    Data streamed with STREAM_MUTATION_FRAGMENTS (here, by decommissioning a node
    of a vnode keyspace) arrives intact, both when the cluster supports v2 fragments
    (including full_partition fragments of tables without clustering columns) and
    when it doesn't, and the sender then uses v1 fragments.
    """
    cfg = {'rf_rack_valid_keyspaces': False}
    if not v2_enabled:
        cfg['error_injections_at_startup'] = [{'name': 'suppress_features', 'value': 'STREAM_MUTATION_FRAGMENTS_V2'}]
    servers = await manager.servers_add(2, config=cfg)
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.no_ck (pk int PRIMARY KEY, v1 int, v2 text)")
        await cql.run_async(f"CREATE TABLE {ks}.with_ck (pk int, ck int, v int, PRIMARY KEY (pk, ck))")

        partitions = 200
        for pk in range(partitions):
            if pk % 4 == 0:
                await cql.run_async(f"INSERT INTO {ks}.no_ck (pk, v1, v2) VALUES ({pk}, {pk}, 'v{pk}')")
            elif pk % 4 == 1:
                # Row without a marker.
                await cql.run_async(f"UPDATE {ks}.no_ck SET v1 = {pk} WHERE pk = {pk}")
            elif pk % 4 == 2:
                # Partition tombstone, then a newer row.
                await cql.run_async(f"DELETE FROM {ks}.no_ck USING TIMESTAMP 1 WHERE pk = {pk}")
                await cql.run_async(f"INSERT INTO {ks}.no_ck (pk, v1) VALUES ({pk}, {pk}) USING TIMESTAMP 2")
            else:
                # Partition tombstone only.
                await cql.run_async(f"DELETE FROM {ks}.no_ck WHERE pk = {pk}")
            for ck in range(3):
                await cql.run_async(f"INSERT INTO {ks}.with_ck (pk, ck, v) VALUES ({pk}, {ck}, {pk + ck})")

        async def read_all():
            no_ck = await cql.run_async(SimpleStatement(f"SELECT pk, v1, v2 FROM {ks}.no_ck", consistency_level=ConsistencyLevel.ALL))
            with_ck = await cql.run_async(SimpleStatement(f"SELECT pk, ck, v FROM {ks}.with_ck", consistency_level=ConsistencyLevel.ALL))
            return sorted(no_ck), sorted(with_ck)

        expected = await read_all()
        assert len(expected[0]) == partitions * 3 // 4
        assert len(expected[1]) == partitions * 3

        for s in servers:
            await manager.api.keyspace_flush(s.ip_addr, ks)

        log = await manager.server_open_log(servers[0].server_id)
        mark = await log.mark()

        logger.info(f"Decommissioning {servers[1]}, streaming its data to {servers[0]}")
        await manager.decommission_node(servers[1].server_id)

        assert await read_all() == expected

        expected_format = "v2" if v2_enabled else "v1"
        for cf in ("no_ck", "with_ck"):
            matches = await log.grep(f"Write to sstable for ks={ks}, cf={cf}, .* fragment_format=(v1|v2)", from_mark=mark)
            assert matches, f"no data was streamed for {cf}"
            assert all(m.group(1) == expected_format for _, m in matches), f"expected {expected_format} fragments for {cf}"
