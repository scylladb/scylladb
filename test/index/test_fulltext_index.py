#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import time

import pytest
from cassandra.protocol import InvalidRequest

from test.cluster.cluster_specs import EmptyCluster, use_cluster
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for_feature

pytestmark = use_cluster(EmptyCluster)


# Test that creating a local full-text index waits for the LOCAL_FULLTEXT_INDEX feature in a rolling upgrade:
# 1. Start two nodes. The first node acts as an old version, because it does not announce the feature.
# 2. Check that creating a local full-text index fails on the second node, while a global one is created.
# 3. Restart the first node with the feature, as if it is upgraded.
# 4. Wait until the cluster enables the feature, then check that the local index is created.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_local_fulltext_index_rolling_upgrade(manager: ScyllaClusterManager) -> None:
    old_config = {'error_injections_at_startup': [{'name': 'suppress_features', 'value': 'LOCAL_FULLTEXT_INDEX'}]}
    servers = [await manager.server_add(config=old_config), await manager.server_add()]
    cql, hosts = await manager.get_ready_cql(servers)
    await cql.run_async("CREATE KEYSPACE ks WITH replication = "
                        "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}")
    await cql.run_async("CREATE TABLE ks.t (p int, c int, body text, PRIMARY KEY (p, c))")
    with pytest.raises(InvalidRequest, match='Local fulltext indexes are not supported by some older nodes'):
        await cql.run_async("CREATE CUSTOM INDEX ON ks.t((p), body) USING 'fulltext_index'", host=hosts[1])
    await cql.run_async("CREATE CUSTOM INDEX ON ks.t(body) USING 'fulltext_index'", host=hosts[1])

    await manager.server_update_config(servers[0].server_id, 'error_injections_at_startup', [])
    await manager.server_restart(servers[0].server_id)
    cql, hosts = await manager.get_ready_cql(servers)
    await wait_for_feature('LOCAL_FULLTEXT_INDEX', cql, hosts[1], time.time() + 60)
    await cql.run_async("CREATE CUSTOM INDEX ON ks.t((p), body) USING 'fulltext_index'", host=hosts[1])
