#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import pytest
import logging
import time

from test import DEBUG_MODES
from test.cluster.cluster_specs import EmptyCluster, use_cluster
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import unique_name, wait_for_cql_and_get_hosts
from test.cluster.util import new_test_keyspace

pytestmark = [
    use_cluster(EmptyCluster),
    pytest.mark.skip_mode(mode=['release', *DEBUG_MODES, 'custom_exe'], reason='dev and sanitize modes are enough for this test'),
]


async def test_not_enough_token_owners(manager: ScyllaClusterManager):
    """
    Test that:
    - the first node in the cluster cannot be a zero-token node
    - removenode and decommission of the only token owner fail in the presence of zero-token nodes
    - removenode and decommission of a token owner fail in the presence of zero-token nodes if the number of token
      owners would fall below the RF of some keyspace using tablets
    """
    logging.info('Trying to add a zero-token server as the first server in the cluster')
    await manager.server_add(config={'join_ring': False},
                             property_file={"dc": "dc1", "rack": "rz"},
                             expected_error='Cannot start the first node in the cluster as zero-token')

    logging.info('Adding the first server')
    server_a = await manager.server_add(property_file={"dc": "dc1", "rack": "r1"})

    logging.info('Adding two zero-token servers')
    # The second server is needed only to preserve the Raft majority.
    server_b = (await manager.servers_add(2, config={'join_ring': False}, property_file={"dc": "dc1", "rack": "rz"}))[0]

    logging.info(f'Trying to decommission the only token owner {server_a}')
    await manager.decommission_node(server_a.server_id,
                                    expected_error='Cannot decommission the last token-owning node in the cluster')

    logging.info(f'Stopping {server_a}')
    await manager.server_stop_gracefully(server_a.server_id)

    logging.info(f'Trying to remove the only token owner {server_a} by {server_b}')
    await manager.remove_node(server_b.server_id, server_a.server_id,
                              expected_error='cannot be removed because it is the last token-owning node in the cluster')

    logging.info(f'Starting {server_a}')
    await manager.server_start(server_a.server_id)

    logging.info('Adding a normal server')
    server_c = await manager.server_add(property_file={"dc": "dc1", "rack": "r2"})

    cql = manager.get_cql()

    await wait_for_cql_and_get_hosts(cql, [server_a, server_c], time.time() + 60)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = { 'enabled': true }") as ks_name:
        await cql.run_async(f'CREATE TABLE {ks_name}.tbl (pk int PRIMARY KEY, v int)')
        await cql.run_async(f'INSERT INTO {ks_name}.tbl (pk, v) VALUES (1, 1)')

        # FIXME: Once scylladb/scylladb#16195 is fixed, we will have to replace the expected error message.
        # A similar change may be needed for remove_node below.
        logging.info(f'Trying to decommission {server_a} - one of the two token owners')
        await manager.decommission_node(server_a.server_id, expected_error='Decommission failed')

        logging.info(f'Stopping {server_a}')
        await manager.server_stop_gracefully(server_a.server_id)

        logging.info(f'Trying to remove {server_a}, one of the two token owners, by {server_b}')
        await manager.remove_node(server_b.server_id, server_a.server_id,
                                  expected_error='Removenode failed')
