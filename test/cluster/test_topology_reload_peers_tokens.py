#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import time

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.util import new_test_keyspace, wait_for_token_ring_and_group0_consistency
from test.pylib.rest_client import read_barrier
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts

# Per peer: (token set, writetime of its min token, data_center, supported_features).
async def peer_writetimes(cql, observer):
    res = {}
    for r in await cql.run_async("SELECT peer, tokens FROM system.peers", host=observer):
        assert r.tokens
        token = min(r.tokens, key=int)
        w = (await cql.run_async(
            f"SELECT writetime(tokens['{token}']) AS tk, writetime(data_center) AS dc, "
            f"writetime(supported_features) AS sf FROM system.peers WHERE peer = '{r.peer}'",
            host=observer))[0]
        res[r.peer] = (frozenset(r.tokens), w.tk, w.dc, w.sf)
    return res


# SCYLLADB-6314: a topology reload that changes no node must not rewrite its row in system.peers,
# also after gossip updated some of its columns (schema_version on DDL).
async def test_topology_reload_keeps_unchanged_peer_rows(manager: ScyllaClusterManager):
    servers = await manager.servers_add(3)
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    await wait_for_token_ring_and_group0_consistency(manager, time.time() + 60)
    observer = next(h for h in hosts if h.address == servers[0].ip_addr)
    before = await peer_writetimes(cql, observer)
    assert len(before) == 2

    # Each toggle is a topology command, reloaded on every node, that changes no node.
    async def reload():
        await manager.api.disable_tablet_balancing(servers[0].ip_addr)
        await manager.api.enable_tablet_balancing(servers[0].ip_addr)
        await read_barrier(manager.api, servers[0].ip_addr)

    await reload()
    assert await peer_writetimes(cql, observer) == before

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"):
        async def schema_synced():
            local = (await cql.run_async("SELECT schema_version FROM system.local WHERE key = 'local'", host=observer))[0].schema_version
            peers = await cql.run_async("SELECT schema_version FROM system.peers", host=observer)
            return True if all(p.schema_version == local for p in peers) else None
        await wait_for(schema_synced, time.time() + 60)

    await reload()
    assert await peer_writetimes(cql, observer) == before

    # A manual reload rewrites the rows, so it can repair them.
    await manager.api.reload_raft_topology_state(servers[0].ip_addr)
    after = await peer_writetimes(cql, observer)
    assert after.keys() == before.keys()
    assert all(a > b for p in after for a, b in zip(after[p][1:], before[p][1:]))
