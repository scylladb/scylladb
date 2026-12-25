#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import logging
import time

import pytest
from cassandra.cluster import Cluster, Session
from cassandra.policies import WhiteListRoundRobinPolicy
from test.cluster.cluster_specs import EmptyCluster, use_cluster
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.internal_types import ServerInfo, IPAddress
from test.pylib.util import wait_for_cql_and_get_hosts

pytestmark = use_cluster(EmptyCluster)

logger = logging.getLogger(__name__)


async def test_no_removed_node_event_on_ip_change(manager: ScyllaClusterManager, caplog: pytest.LogCaptureFixture):
    logger.info("starting the first node (leader)")
    servers = [await manager.server_add()]

    logger.info("starting the second node (follower)")
    servers += [await manager.server_add()]

    logger.info("close the default manager driver")
    manager.driver_close()

    logger.info(f"stopping the follower node {servers[1]}")
    await manager.server_stop_gracefully(servers[1].server_id)

    s1_old_ip: IPAddress = servers[1].ip_addr
    s1_new_ip: IPAddress = await manager.server_change_ip(servers[1].server_id)
    logger.info(f"changed {servers[1]} ip to {s1_new_ip}")

    logger.info("creating the driver")
    # We use load_balancing_policy to ensure that the control connection
    # is goes to the first node, so that we get the TOPOLOGY_CHANGE notifications
    # about the second.
    test_cluster: Cluster
    with manager.con_gen([servers[0].ip_addr, s1_old_ip, s1_new_ip],
                     load_balancing_policy=WhiteListRoundRobinPolicy([servers[0].ip_addr])) as test_cluster:
        logger.info("connecting driver")
        test_cql: Session
        with test_cluster.connect() as test_cql:
            logger.info(f"starting the follower node {servers[1]}")
            await manager.server_start(servers[1].server_id)
            servers[1] = servers[1]._replace(ip_addr=s1_new_ip, rpc_address=s1_new_ip)

            logger.info("waiting for cql and hosts")
            await wait_for_cql_and_get_hosts(test_cql, servers, time.time() + 30)

    # This for loop is done to avoid the race condition when we're checking the logs before a message is arrived.
    # Locally issue was not reproducible, but on CI it was.
    log_output = caplog.text
    for i in range(5):
        try:
            assert f"'change_type': 'NEW_NODE', 'address': ('{s1_new_ip}'" in log_output
            break
        except AssertionError:
            await asyncio.sleep(i)
            log_output = caplog.text
    assert f"'change_type': 'REMOVED_NODE', 'address': ('{s1_old_ip}'" not in log_output
