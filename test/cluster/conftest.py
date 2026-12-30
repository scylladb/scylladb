#
# Copyright (C) 2022-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
# This file configures pytest for all tests in this directory, and also
# defines common test fixtures for all of them to use

import asyncio
import math
import sys
import tempfile
import logging
from pathlib import Path

import pytest
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Session
from cassandra.connection import DRIVER_NAME, DRIVER_VERSION

from test import TOP_SRC_DIR, MODES_TIMEOUT_FACTOR
from test.cluster.util import FeatureConfig
from test.pylib.async_cql import run_async
from test.cluster.cluster_specs import EmptyCluster, ThreeNodes, ThreeRacks
from test.pylib.cluster_plugin import ClusterFactory
from test.pylib.connect_options import add_cql_connection_options, add_s3_options
from test.pylib.encryption_provider import KeyProvider, make_key_provider_factory
from test.pylib.network_proxy import NetworkProxy
from test.pylib.object_storage import Storage, StorageFactory, StorageKind, create_gs_server, create_s3_server, format_tuples
from test.pylib.random_tables import RandomTables
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.scylla_server import ScyllaVersionDescription, get_scylla_2025_1_description, get_scylla_2026_1_description, \
    get_scylla_2026_4_description
from test.pylib.skip_types import skip_env
from test.pylib.util import unique_name

SCRIPTS_DIR = str(TOP_SRC_DIR / "scripts")
if SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, SCRIPTS_DIR)

# These must be imported normally, not under "if TYPE_CHECKING", because the
# fixtures below use them in their annotations, and pytest reads a fixture's
# annotations at runtime to find out what that fixture takes.
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from typing import Any

from test.pylib.scylla_cluster import ScyllaCluster


type TeardownCallback = Callable[[], Any]


Session.run_async = run_async     # patch Session for convenience


logger = logging.getLogger(__name__)

print(f"Driver name {DRIVER_NAME}, version {DRIVER_VERSION}")


def pytest_addoption(parser):
    add_cql_connection_options(parser)
    add_s3_options(parser)
    parser.addoption('--skip-internet-dependent-tests', action='store_true', default=False,
                     help='Skip tests which depend on artifacts from the internet')


@pytest.fixture
async def scylla_cluster_teardowns() -> AsyncGenerator[list[TeardownCallback]]:
    """Cleanups to run once the test's cluster is gone.

    The scylla_cluster fixture depends on this one, so pytest runs these
    after the cluster's own teardown: a resource the servers use -- an
    object storage bucket, say -- must not be disposed of while they can
    still touch it (SCYLLADB-2471).  Fired in LIFO order; a failure is
    logged and swallowed so one cleanup cannot abort the rest.
    """
    teardowns = []
    yield teardowns
    for teardown in reversed(teardowns):
        try:
            result = teardown()
            if asyncio.iscoroutine(result):
                await result
        except Exception:
            logger.warning("Cluster teardown %s failed",
                           getattr(teardown, "__qualname__", repr(teardown)), exc_info=True)


@pytest.fixture
async def scylla_cluster(request: pytest.FixtureRequest,
                         testpy_cluster_factory: ClusterFactory,
                         testpy_test_name: str,
                         scylla_cluster_teardowns: list[TeardownCallback]) -> AsyncGenerator[ScyllaCluster]:
    """A fresh empty ScyllaCluster for each test.

    Overrides the module-scoped fixture of the same name: every test in
    test/cluster gets its own cluster, disposed of by the factory.
    Depends on scylla_cluster_teardowns so those cleanups run once the
    cluster is gone.
    """
    async with testpy_cluster_factory(request.node, testpy_test_name) as cluster:
        yield cluster


@pytest.fixture
async def object_storage_factory(request: pytest.FixtureRequest,
                                 suite_log_dir: Path,
                                 scylla_cluster_teardowns: list[TeardownCallback]) -> StorageFactory:
    """A factory of object-storage backends for a test.

    The bucket is destroyed and the server stopped by the scylla_cluster teardowns, that is after the
    harness has disposed of the cluster.
    """
    async def make_object_storage(kind: StorageKind) -> Storage:
        match kind:
            case "gs":
                server = create_gs_server(suite_log_dir)
            case "s3":
                server = create_s3_server(request.config, request.getfixturevalue("tmpdir"), suite_log_dir)
            case _:
                raise RuntimeError(f"Unknown storage kind {kind}")

        await server.start()

        # Appended first so that it runs last: the bucket delete below needs the server.
        scylla_cluster_teardowns.append(server.stop)

        server.create_test_bucket(request.node.name)

        # Emptying the bucket while a node is still running can abort an in-flight
        # compaction, tablet migration or streaming operation (SCYLLADB-2471), so
        # it is deferred until the cluster is down.
        scylla_cluster_teardowns.append(server.destroy_test_bucket)

        return server
    return make_object_storage


@pytest.fixture(params=["s3", "gs"])
async def object_storage(request: pytest.FixtureRequest, object_storage_factory: StorageFactory) -> Storage:
    return await object_storage_factory(request.param)


@pytest.fixture
async def s3_storage(object_storage_factory: StorageFactory) -> Storage:
    return await object_storage_factory("s3")


@pytest.fixture
async def gs_storage(object_storage_factory: StorageFactory) -> Storage:
    return await object_storage_factory("gs")


@pytest.fixture
async def manager(request: pytest.FixtureRequest,
                  scylla_cluster: ScyllaCluster) -> AsyncGenerator[ScyllaClusterManager]:
    """The test's cluster, running on its own thread with the command line's driver options, and the steps of its ClusterSpec around the test."""

    scylla_cluster.port = int(request.config.getoption("--port"))
    scylla_cluster.use_ssl = bool(request.config.getoption("--ssl"))
    auth_username = request.config.getoption("--auth_username", default=None)
    auth_password = request.config.getoption("--auth_password", default=None)
    if auth_username is not None and auth_password is not None:
        scylla_cluster.auth_provider = PlainTextAuthProvider(username=auth_username, password=auth_password)

    spec = EmptyCluster()
    if request.node.get_closest_marker("prepare_3_nodes_cluster"):
        spec = ThreeNodes()
    if request.node.get_closest_marker("prepare_3_racks_cluster"):
        spec = ThreeRacks()

    async with scylla_cluster.run_in_thread() as mgr:
        await spec.setup(mgr)
        await spec.start_test(request, mgr)

        yield mgr

        await spec.finish_test(request, mgr)


# "random_tables" fixture: Creates and returns a temporary RandomTables object
# used in tests to make schema changes.  Nothing is dropped afterwards: the
# cluster lives only as long as the test.
@pytest.fixture(scope="function")
async def random_tables(request, manager):
    rf_marker = request.node.get_closest_marker("replication_factor")
    replication_factor = rf_marker.args[0] if rf_marker is not None else 3  # Default 3
    enable_tablets = request.node.get_closest_marker("enable_tablets")
    enable_tablets = enable_tablets.args[0] if enable_tablets is not None else None
    yield RandomTables(request.node.name, manager, unique_name(),
                       replication_factor, None, enable_tablets)


@pytest.fixture(scope="function")
def internet_dependency_enabled(request) -> None:
    if request.config.getoption('skip_internet_dependent_tests'):
        skip_env(reason="skip_internet_dependent_tests is set")


@pytest.fixture(scope="function")
async def scylla_2025_1(request, build_mode, internet_dependency_enabled) -> AsyncIterator[ScyllaVersionDescription]:
    yield await get_scylla_2025_1_description(build_mode)

@pytest.fixture(scope="function")
async def scylla_2026_1(request, build_mode, internet_dependency_enabled) -> AsyncIterator[ScyllaVersionDescription]:
    yield await get_scylla_2026_1_description(build_mode)

@pytest.fixture(scope="function")
async def scylla_2026_4(request, build_mode, internet_dependency_enabled) -> AsyncIterator[ScyllaVersionDescription]:
    yield await get_scylla_2026_4_description(build_mode)

@pytest.fixture(scope="function", params=list(KeyProvider))
async def key_provider(request, tmpdir, suite_log_dir, scylla_binary):
    """Encryption providers fixture"""
    async with make_key_provider_factory(request.param, tmpdir, suite_log_dir, scylla_binary) as res:
        yield res


@pytest.fixture(scope="function")
def failure_detector_timeout(build_mode):
    # Goes into an integer config option, so round the scaled value up.
    return math.ceil(5000 * MODES_TIMEOUT_FACTOR[build_mode])


@pytest.fixture
async def network_proxy(manager: ScyllaClusterManager) -> AsyncGenerator[NetworkProxy]:
    """Puts every server the test adds behind a TCP proxy on its internode ports, and acts on it.

    Cuts and degradations are removed on teardown; the proxies go away with the cluster.
    """
    proxy = NetworkProxy(await manager.enable_network_proxy())
    try:
        yield proxy
    finally:
        await proxy.heal()


@pytest.fixture(params=[None, "s3", "gs"], ids=["local", "s3", "gs"])
async def storage(request: pytest.FixtureRequest, object_storage_factory: StorageFactory) -> Storage | None:
    """Parametrize tests over local / S3 / GCS storage.

    When storage is None the test runs with local (filesystem) storage.
    Otherwise, the fixture returns an object-storage server handle.
    """
    if request.param is None:
        return None
    return await object_storage_factory(request.param)


@pytest.fixture
def storage_config(storage: Storage | None) -> FeatureConfig:
    """Express the storage fixture's backend as a FeatureConfig.

    A test applies the object-storage cluster config and the keyspace STORAGE
    clause the same way it applies any other configuration, and combines the
    two by chaining: storage_config.get_cluster_cfg(feature_config.get_cluster_cfg(cfg)).
    """
    if storage is None:
        return FeatureConfig()

    storage_opts = format_tuples(type=storage.type,
                                 endpoint=storage.address,
                                 bucket=storage.bucket_name)
    return FeatureConfig(ks_opts=f" WITH STORAGE = {storage_opts}",
                         cluster_cfg={'object_storage_endpoints': storage.create_endpoint_conf()},
                         on_object_storage=True)
