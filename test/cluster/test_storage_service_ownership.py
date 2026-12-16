#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import pytest

from test.pylib.scylla_cluster_manager import ScyllaClusterManager


@pytest.mark.asyncio
async def test_get_ownership_tablets_disabled(manager: ScyllaClusterManager):
    """
    GET storage_service/ownership, without a keyspace, returns each node's share of the token ring. It is
    refused when any keyspace uses tablets, so new keyspaces default to vnodes here, which also keeps the
    audit and system_traces keyspaces on vnodes.
    """
    server = await manager.server_add(config={"tablets_mode_for_new_keyspaces": "disabled"})
    entries = await manager.api.client.get_json("/storage_service/ownership", host=server.ip_addr)
    assert [entry["key"] for entry in entries] == [server.ip_addr]
    assert float(entries[0]["value"]) == pytest.approx(1.0, abs=0.001)
