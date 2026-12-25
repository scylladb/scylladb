#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import logging
import time

import pytest
from test.cluster.cluster_specs import EmptyCluster, use_cluster
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.util import wait_for_token_ring_and_group0_consistency

pytestmark = use_cluster(EmptyCluster)

logger = logging.getLogger(__name__)


async def test_decommissioned_node_cant_rejoin(request, manager: ScyllaClusterManager):
    # This a regression test for #17282.

    logger.info("Bootstrapping the leader node")
    servers = [await manager.server_add()]

    logger.info(f"Bootstrapping the second node")
    servers += [await manager.server_add()]

    # It's important that we decommission a node which is not a leader.
    # We want to check the case when after restart the node needs
    # to communicate with other nodes to discover a leader.
    logger.info(f"Decommissioning node {servers[1]}")
    await manager.decommission_node(servers[1].server_id)
    await wait_for_token_ring_and_group0_consistency(manager, time.time() + 30)
    logger.info(f"Attempting to start the node {servers[1]} after it was decommissioned")
    await manager.server_start(servers[1].server_id,
                               expected_error='This node was decommissioned and will not rejoin the ring')
    logger.info(f"Got the expected error")
