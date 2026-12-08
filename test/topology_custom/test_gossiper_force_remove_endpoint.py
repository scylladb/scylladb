#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
#

import time

import pytest

from test.pylib.manager_client import ManagerClient
from test.pylib.rest_client import HTTPError
from test.pylib.util import wait_for


@pytest.mark.asyncio
async def test_gossiper_force_remove_endpoint_of_left_node(manager: ManagerClient):
    """force_remove_endpoint for the IP of a node that has left must fail with
    an error and must not crash the node serving the request. The remaining
    nodes erase the gossip state of a decommissioned node's IP, so the call
    finds no state for that IP. Reproduces SCYLLADB-7005.
    """
    # One shard, so the wait below and the POST handler see the same gossip state.
    # Other shards' copies of the state can lag shard 0.
    survivor, decommissioned = await manager.servers_add(2, cmdline=['--smp', '1'])
    await manager.decommission_node(decommissioned.server_id)

    async def gossip_state_erased():
        states = await manager.api.client.get_json("/failure_detector/endpoints/", host=survivor.ip_addr)
        return True if decommissioned.ip_addr not in {state["addrs"] for state in states} else None
    await wait_for(gossip_state_erased, deadline=time.time() + 60)

    # Without the fix the node segfaults here and the POST fails with a disconnect.
    with pytest.raises(HTTPError, match="endpoint state not found"):
        await manager.api.client.post(f"/gossiper/force_remove_endpoint/{decommissioned.ip_addr}",
                                      host=survivor.ip_addr)

    # Raises if the node stopped serving REST.
    await manager.api.get_host_id(survivor.ip_addr)
