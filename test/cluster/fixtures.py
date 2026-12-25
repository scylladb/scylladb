#
# Copyright (C) 2022-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# This file defines common test fixtures for tests that work with a cluster of
# their own.  test/conftest.py loads it, so the tests of any directory can use them.

import logging
import math
import shutil
import subprocess
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import pytest
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Session

from test import MODES_TIMEOUT_FACTOR
from test.cluster.cluster_specs import EmptyCluster
from test.cluster.util import FeatureConfig
from test.pylib.async_cql import run_async
from test.pylib.cluster_plugin import LIVE_CLUSTER_KEY, ClusterFactory, TeardownCallback, cluster_for, spec_of
from test.pylib.encryption_provider import KeyProvider, make_key_provider_factory
from test.pylib.object_storage import Storage, StorageFactory, StorageKind, create_gs_server, create_s3_server, format_tuples
from test.pylib.random_tables import RandomTables
from test.pylib.runner import PHASE_REPORT_KEY
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.scylla_server import ScyllaVersionDescription, get_scylla_2025_1_description, get_scylla_2026_1_description
from test.pylib.skip_types import skip_env
from test.pylib.util import unique_name

# These must be imported normally, not under "if TYPE_CHECKING", because the
# fixtures below use them in their annotations, and pytest reads a fixture's
# annotations at runtime to find out what that fixture takes.
from collections.abc import AsyncGenerator, AsyncIterator


Session.run_async = run_async     # patch Session for convenience


logger = logging.getLogger(__name__)


def pytest_addoption(parser):
    parser.addoption('--skip-internet-dependent-tests', action='store_true', default=False,
                     help='Skip tests which depend on artifacts from the internet')


@pytest.fixture
async def manager(request: pytest.FixtureRequest,
                  testpy_cluster_factory: ClusterFactory,
                  testpy_uname: str,
                  release_last_cluster: None) -> AsyncGenerator[ScyllaClusterManager]:
    """The cluster that the test asks for, with the steps of its ClusterSpec around the test.

    The driver connects to it with the command line's options.
    """
    if not issubclass(spec := spec_of(request.node), EmptyCluster):
        # Without its steps nothing connects the driver, and nothing checks the logs after the test.
        pytest.fail(f"The manager fixture needs EmptyCluster or a ClusterSpec derived from it, not {spec.__name__}: "
                    "set e.g. pytestmark = use_cluster(EmptyCluster) in the test file", pytrace=False)
    cluster = (await cluster_for(request.node, testpy_cluster_factory, testpy_uname)).cluster

    # Before start_test(), which connects the driver.
    cluster.port = int(request.config.getoption("--port"))
    cluster.use_ssl = bool(request.config.getoption("--ssl"))

    # The default superuser, for the servers that ask for authentication.
    cluster.auth_provider = PlainTextAuthProvider(username=request.config.getoption("--auth_username") or "cassandra",
                                                  password=request.config.getoption("--auth_password") or "cassandra")

    spec = request.session.stash[LIVE_CLUSTER_KEY].spec
    await spec.start_test(request, cluster)
    yield cluster
    await spec.finish_test(request, cluster)


@pytest.fixture
def scylla_cluster_teardowns(request: pytest.FixtureRequest, manager: ScyllaClusterManager) -> list[TeardownCallback]:
    """Cleanups to run once the test's cluster is gone.

    A resource that the servers use, such as an object storage bucket, must not be disposed of
    while they can still touch it (SCYLLADB-2471).  The cleanups run the last one first.  One
    that fails is logged, and the rest still run.
    """
    return request.session.stash[LIVE_CLUSTER_KEY].teardowns


@pytest.fixture
async def object_storage_factory(request: pytest.FixtureRequest,
                                 suite_log_dir: Path,
                                 scylla_cluster_teardowns: list[TeardownCallback]) -> StorageFactory:
    """A factory of object-storage backends for a test.

    The bucket is destroyed and the server stopped by scylla_cluster_teardowns, that is after the
    cluster is gone.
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


# "random_tables" fixture: Creates and returns a temporary RandomTables object
# used in tests to make schema changes.  Its keyspace is dropped afterwards if
# the cluster serves other tests too.
@pytest.fixture(scope="function")
async def random_tables(request, manager):
    rf_marker = request.node.get_closest_marker("replication_factor")
    replication_factor = rf_marker.args[0] if rf_marker is not None else 3  # Default 3
    enable_tablets = request.node.get_closest_marker("enable_tablets")
    enable_tablets = enable_tablets.args[0] if enable_tablets is not None else None
    tables = RandomTables(request.node.name, manager, unique_name(),
                          replication_factor, None, enable_tablets)
    yield tables
    call_report = request.node.stash[PHASE_REPORT_KEY].get("call")
    if spec_of(request.node).scope != "function" and call_report is not None and call_report.passed:
        tables.drop_all()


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

@pytest.fixture(scope="function", params=list(KeyProvider))
async def key_provider(request, tmpdir, suite_log_dir, scylla_binary):
    """Encryption providers fixture"""
    async with make_key_provider_factory(request.param, tmpdir, suite_log_dir, scylla_binary) as res:
        yield res


@pytest.fixture(scope="function")
def failure_detector_timeout(build_mode):
    # Goes into an integer config option, so round the scaled value up.
    return math.ceil(5000 * MODES_TIMEOUT_FACTOR[build_mode])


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


@pytest.fixture(scope="function")
def volumes_factory(pytestconfig, build_mode, request):
    hash = str(uuid.uuid4())
    base = Path(f"{pytestconfig.getoption("tmpdir")}/{build_mode}/volumes/{hash}")
    volumes = []
    holder = None

    @dataclass
    class VolumeInfo:
        mount: Path     # the volume itself
        workdir: Path   # a symlink to it, for use as a server workdir
        log: Path
        launcher: list[str]     # starts a server in the volume's namespace, in the workdir

    # Each volume is a size-limited tmpfs. Mounting it needs no root: the mounts
    # live in a private user+mount namespace kept alive by a holder process, and
    # the test reaches them through /proc/<holder>/root, which resolves paths in
    # the holder's mount namespace. A FUSE-backed volume (fuse2fs) serves every
    # file operation from a helper process, which crawls when the CI host is
    # overloaded (SCYLLADB-5038); tmpfs is served by the kernel. The mounts
    # disappear with the holder, so there is nothing to unmount. The holder waits
    # for its stdin to be closed, so it also goes away if the test process dies.
    #
    # A server uses the volume as its workdir through a symlink (scylla-<id>):
    # the test framework removes and recreates a server's workdir before starting
    # it, and removing a directory that is a mount point only in another mount
    # namespace succeeds and detaches the mount there. rmtree refuses to remove a
    # symlink, so the volume stays. The server log (scylla-<id>.log) is written
    # next to the symlink, outside the volume. Scylla does not accept a symlink
    # as e.g. its commitlog directory, so the volume itself is used everywhere else.
    #
    # Scylla canonicalizes some paths (e.g. of sstables it deletes), and outside
    # the holder's namespace that turns /proc/<holder>/root/... into a host path,
    # so servers run inside the namespace, where both resolve to the volume: they
    # are started through the volume's launcher. Entering a mount namespace resets
    # the working directory, which the server relies on, so the launcher sets it.
    # Anything else running Scylla on a volume (e.g. `scylla sstable`) has to run
    # inside the namespace as well.
    @contextmanager
    def wrapper(sizes: list[str]):
        nonlocal holder
        try:
            # unshare sets the namespaces up before it runs the command, so once the
            # holder says it is ready they can be entered.
            holder = subprocess.Popen(["unshare", "--user", "--map-root-user", "--mount", "--propagation", "private",
                                       "sh", "-c", "echo ready; exec cat > /dev/null"],
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            if holder.stdout.readline().strip() != "ready":
                raise RuntimeError("Cannot create a user namespace for tmpfs volumes "
                                   "(are user namespaces enabled in this container?)")
            for id, size in enumerate(sizes):
                mountpoint = base / f".volume-{id}"
                mountpoint.mkdir(parents=True)
                result = subprocess.run(["nsenter", "-t", str(holder.pid), "--user", "--mount", "--preserve-credentials",
                                         "mount", "-t", "tmpfs", "-o", f"size={size}", "tmpfs", mountpoint],
                                        capture_output=True, text=True)
                if result.returncode != 0:
                    raise RuntimeError(f"Cannot mount a tmpfs volume in a user namespace (are user namespaces "
                                       f"enabled in this container?): {result.stderr.strip()}")
                mount = Path(f"/proc/{holder.pid}/root{mountpoint}")
                workdir = base / f"scylla-{id}"
                workdir.symlink_to(mount)
                volumes.append(VolumeInfo(mount, workdir, workdir.with_name(f"{workdir.name}.log"),
                                          ["nsenter", "-t", str(holder.pid), "--user", "--mount", "--preserve-credentials",
                                           f"--wdns={workdir}", "--"]))
            yield volumes
        finally:
            pass
    yield wrapper

    # Optionally preserve data, then drop the volumes. Copying cannot be done in the finally
    # clause of the wrapper above as at that point test is not yet marked as failed. So the
    # copy and consequently volumes cleanup have to be done here.
    reports = request.node.stash[PHASE_REPORT_KEY]
    call_report = reports.get("call")
    test_failed = call_report is not None and call_report.failed
    preserve_data = test_failed or request.config.getoption("save_log_on_success")

    try:
        for id, volume in enumerate(volumes):
            if preserve_data:
                shutil.copytree(volume.mount, base.parent.parent / f"scylla-{hash}-{id}", ignore=shutil.ignore_patterns('commitlog*'))
                if volume.log.exists():
                    shutil.copyfile(volume.log, base.parent.parent / f"scylla-{hash}-{id}.log")
    finally:
        if holder:
            holder.kill()
            holder.wait()
            holder.stdin.close()
            holder.stdout.close()
        # Without the holder the symlinks dangle.
        for volume in volumes:
            volume.workdir.unlink(missing_ok=True)
