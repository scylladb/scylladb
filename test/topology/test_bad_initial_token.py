# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
from test.cluster.cluster_specs import EmptyCluster, use_cluster
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

import pytest
import logging

pytestmark = use_cluster(EmptyCluster)

logger = logging.getLogger(__name__)


async def test_bad_initial_token(manager: ScyllaClusterManager):
    # The validity of "initial_token" option is checked in the topology
    # coordinator, even if this is the first node being bootstrap, and triggers
    # rollback. Rollback currently gets stuck in case of rolling back the first
    # node, so use two nodes in the test.
    await manager.server_add()
    await manager.server_add(config={"initial_token": "etaoin shrdlu"}, expected_error="Failed to assign tokens")
