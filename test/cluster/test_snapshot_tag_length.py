#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio

import pytest

from test.cluster.util import new_test_keyspace, new_test_table
from test.pylib.rest_client import HTTPError
from test.pylib.scylla_cluster_manager import ScyllaClusterManager


@pytest.mark.parametrize("scope", ["node", "cluster"])
async def test_long_snapshot_tag(manager: ScyllaClusterManager, scope: str) -> None:
    """A snapshot tag is a directory name, so it can't be longer than 255 bytes.
    A longer one must only fail the request. It isn't a disk error, for which a
    node stops serving clients. Reproduces SCYLLADB-7780."""
    servers = await manager.servers_add(2, auto_rack_dc="dc1")
    take_snapshot = manager.api.take_snapshot if scope == "node" else manager.api.take_cluster_snapshot

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks, \
            new_test_table(manager, ks, "p int PRIMARY KEY"):
        # Do this before any other snapshot. If the table has a snapshots directory,
        # a cluster snapshot already fails on the first node.
        with pytest.raises(HTTPError, match="Invalid snapshot tag") as e:
            await asyncio.wait_for(take_snapshot(servers[0].ip_addr, ks, "b" * 256), 30)
        assert e.value.code == 400
        isolated = []
        for server in servers:
            log = await manager.server_open_log(server.server_id)
            if await log.grep("Shutting down communications due to I/O errors"):
                isolated.append(server.server_id)
        assert isolated == []

        await take_snapshot(servers[0].ip_addr, ks, "a" * 255)
