#
# Copyright (C) 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import time

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts, wait_for_feature
from test.cluster.util import reconnect_driver
import pytest


TEST_FEATURE_ENABLE_ERROR_INJECTION = "features_enable_test_feature"
TEST_FEATURE_ENABLE_AS_DEPRECATED_ERROR_INJECTION = "features_enable_test_feature_as_deprecated"
SUPPRESS_FEATURES = "suppress_features"
ERROR_INJECTIONS_AT_STARTUP_CONFIG_KEY = "error_injections_at_startup"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_feature_deprecation_works(manager: ScyllaClusterManager) -> None:
    """Simulate a very old node which, long ago, has enabled some features,
       persisted them in system.scylla_local, and now some of them became
       deprecated.
    """

    # Start the node, enable the feature
    srv = await manager.server_add(config={
        ERROR_INJECTIONS_AT_STARTUP_CONFIG_KEY: [TEST_FEATURE_ENABLE_ERROR_INJECTION]
    })
    await manager.server_start(srv.server_id)

    # Restart the node, but this time the feature is deprecated
    await manager.server_stop_gracefully(srv.server_id)
    await manager.server_update_config(srv.server_id, ERROR_INJECTIONS_AT_STARTUP_CONFIG_KEY,
                                       [TEST_FEATURE_ENABLE_AS_DEPRECATED_ERROR_INJECTION])
    await manager.server_start(srv.server_id)

    # The node should restart successfully

async def check_features_status(cql, features, enabled):
    scylla_local_features = await cql.run_async("select value from system.scylla_local where key='enabled_features'")
    topology_features = await cql.run_async("select enabled_features, supported_features from system.topology")

    check_feature = lambda v, f: (f in v) == enabled

    for feature in features:
        assert check_feature(scylla_local_features[0].value, feature)
        assert check_feature(topology_features[0].enabled_features, feature)
        assert check_feature(topology_features[0].supported_features, feature)


async def test_features_suppress_works(manager: ScyllaClusterManager, build_mode) -> None:
    """ `suppress_features` error injection allows to revoke support for
        specified cluster features. It can be used to simulate upgrade process.
    """
    if build_mode == "release":
        return

    features_to_suppress = ["PARALLELIZED_AGGREGATION", "UDA_NATIVE_PARALLELIZED_AGGREGATION"]

    srv = await manager.server_add(config={
        ERROR_INJECTIONS_AT_STARTUP_CONFIG_KEY: [
            {
                'name': SUPPRESS_FEATURES,
                'value': ";".join(features_to_suppress)
            }
        ]
    })
    await manager.server_start(srv.server_id)
    await check_features_status(manager.get_cql(), features_to_suppress, False)

    await manager.server_stop_gracefully(srv.server_id)
    await manager.server_update_config(srv.server_id, ERROR_INJECTIONS_AT_STARTUP_CONFIG_KEY, [])
    await manager.server_start(srv.server_id)
    await wait_for_cql_and_get_hosts(manager.get_cql(), [srv], time.time() + 60)
    await check_features_status(manager.get_cql(), features_to_suppress, True)


GLOBAL_REQUEST_QUEUE = "TOPOLOGY_GLOBAL_REQUEST_QUEUE"


async def get_legacy_global_request(cql):
    rows = await cql.run_async("SELECT DISTINCT global_topology_request AS req FROM system.topology WHERE key = 'topology'")
    return rows[0].req


async def get_cdc_generations(cql):
    rows = await cql.run_async("SELECT DISTINCT committed_cdc_generations AS gens FROM system.topology WHERE key = 'topology'")
    return set(rows[0].gens)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cleanup_without_global_request_queue(manager: ScyllaClusterManager) -> None:
    """Reproduces SCYLLADB-7613: before TOPOLOGY_GLOBAL_REQUEST_QUEUE is enabled, a cleanup request has no ID.
       It used to hang and to stay in system.topology forever."""
    servers = [await manager.server_add(config={
        ERROR_INJECTIONS_AT_STARTUP_CONFIG_KEY: [{'name': SUPPRESS_FEATURES, 'value': GLOBAL_REQUEST_QUEUE}]
    }) for _ in range(2)]
    cql = manager.get_cql()

    async def request_consumed():
        return await get_legacy_global_request(cql) is None or None

    # The first node needs a cleanup, since the second one took over some of its tokens.
    await manager.api.client.post("/storage_service/cleanup_all/", servers[0].ip_addr, timeout=60)
    await wait_for(request_consumed, time.time() + 60)


@pytest.mark.parametrize("request_type", ["cleanup", "new_cdc_generation"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_upgrade_with_pending_request_without_id(manager: ScyllaClusterManager, request_type: str) -> None:
    """Reproduces SCYLLADB-7613: a global request without an ID, left by an older version, must be consumed
       after the upgrade. It used to block all other global requests and the enabling of new features."""
    server = await manager.server_add(config={
        ERROR_INJECTIONS_AT_STARTUP_CONFIG_KEY: [{'name': SUPPRESS_FEATURES, 'value': GLOBAL_REQUEST_QUEUE}]
    })
    cql = manager.get_cql()
    gens = await get_cdc_generations(cql)

    # Written directly, because a request made through the API could be consumed before the restart.
    await cql.run_async(f"UPDATE system.topology SET global_topology_request = '{request_type}' WHERE key = 'topology'")
    await manager.server_stop_gracefully(server.server_id)
    await manager.server_update_config(server.server_id, ERROR_INJECTIONS_AT_STARTUP_CONFIG_KEY, [])
    await manager.server_start(server.server_id)
    cql = await reconnect_driver(manager)
    host = (await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60))[0]

    await wait_for_feature(GLOBAL_REQUEST_QUEUE, cql, host, time.time() + 60)
    assert await get_legacy_global_request(cql) is None
    assert (await get_cdc_generations(cql) != gens) == (request_type == "new_cdc_generation")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_bootstrap_with_pending_cdc_request_without_id(manager: ScyllaClusterManager) -> None:
    """Reproduces SCYLLADB-7613: a bootstrap goes before a pending CDC repair request. Committing the
       CDC generation of the new node used to be taken for the end of that request, which crashed the nodes."""
    config = {ERROR_INJECTIONS_AT_STARTUP_CONFIG_KEY: [{'name': SUPPRESS_FEATURES, 'value': GLOBAL_REQUEST_QUEUE}]}
    await manager.server_add(config=config)
    cql = manager.get_cql()

    # Not noticed until the join request reloads the topology state, so the coordinator sees both together.
    await cql.run_async("UPDATE system.topology SET global_topology_request = 'new_cdc_generation' WHERE key = 'topology'")
    assert await get_legacy_global_request(cql) == 'new_cdc_generation'
    await manager.server_add(config=config)

    async def request_consumed():
        return await get_legacy_global_request(cql) is None or None
    await wait_for(request_consumed, time.time() + 60)
