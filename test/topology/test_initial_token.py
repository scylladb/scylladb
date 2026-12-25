#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import pytest
import logging

from test.cluster.cluster_specs import EmptyCluster, use_cluster
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from cassandra.policies import WhiteListRoundRobinPolicy
from test.cluster.util import BANNED_NOTIFICATION

pytestmark = use_cluster(EmptyCluster)

logger = logging.getLogger(__name__)

async def test_initial_token(manager: ScyllaClusterManager) -> None:
    tokens = ["-9223372036854775808", "-4611686018427387904", "0", "4611686018427387904"]
    cfg1 = {'initial_token': f"{tokens[0]}, {tokens[1]}"}
    cfg2 = {'initial_token': f"{tokens[2]}, {tokens[3]}"}
    s1 = await manager.server_add(config=cfg1)
    s2 = await manager.server_add(config=cfg2)
    cql1 = manager.con_gen([s1.ip_addr], load_balancing_policy=WhiteListRoundRobinPolicy([s1.ip_addr])).connect()
    cql2 = manager.con_gen([s2.ip_addr], load_balancing_policy=WhiteListRoundRobinPolicy([s2.ip_addr])).connect()
    res1 = cql1.execute("SELECT tokens From system.local").one()
    res2 = cql2.execute("SELECT tokens From system.local").one()
    assert all([i in res1.tokens for i in tokens[:2]]) and all([i in res2.tokens for i in tokens[-2:]])
    # Try to boot a node with conflicting tokens. It should fail.
    s2 = await manager.server_add(config=cfg2, expected_error=f"Bootstrap failed. See earlier errors|{BANNED_NOTIFICATION}")
