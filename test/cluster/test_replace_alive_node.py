#
# Copyright (C) 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import pytest

from test import DEBUG_MODES
from test.cluster.cluster_specs import ThreeRacks, use_cluster
from test.pylib.scylla_cluster import ReplaceConfig
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
import asyncio

pytestmark = [
    use_cluster(ThreeRacks),
    pytest.mark.skip_mode(mode=['release', *DEBUG_MODES, 'custom_exe'], reason='dev and sanitize modes are enough for this test'),
]


async def test_replacing_alive_node_fails(manager: ScyllaClusterManager) -> None:
    """Try replacing an alive node and check that it fails"""
    servers = await manager.running_servers()
    await asyncio.gather(*(manager.server_sees_others(srv.server_id, len(servers) - 1) for srv in servers))

    # We test for every server because we expect a different error depending on
    # whether we try to replace the topology coordinator. We want to test both cases.
    # Both errors contain the expected string below.
    for srv in servers:
        replace_cfg = ReplaceConfig(replaced_id = srv.server_id, reuse_ip_addr = False,
                                    use_host_id = False, wait_dead = False)
        await manager.server_add(replace_cfg=replace_cfg,
                                 property_file=srv.property_file(),
                                 expected_error="the topology coordinator rejected request to join the cluster")
