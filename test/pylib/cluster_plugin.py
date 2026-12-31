#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The clusters of test.py's tests: how they are built and lent to tests, and what becomes of them after a test or the session."""

import asyncio
import logging
import os
import pathlib
import shutil
import signal
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

import _pytest.nodes
import pytest

from test.pylib.random_events import RANDOM_EVENTS, add_config_options
from test.pylib.runner import BUILD_MODE, TEST_SUITE, get_params_stash
from test.pylib.s3mock_server import S3MockServer, create_conf
from test.pylib.scylla_cluster import ScyllaCluster
from test.pylib.testpy_logs import save_failed_phase_logs


logger = logging.getLogger(__name__)

# The cluster a fixture created, stashed on the fixture's node: the test item
# for `manager`, the module for `scylla_cluster`.  pytest_runtest_makereport
# copies its server logs into the failed-test dir when the test fails.  The
# factory resets the entry to None once the cluster is recycled, so a non-None
# entry at session finish marks a cluster the sweep in
# recycle_leftover_clusters() still has to dispose of.
CLUSTER_KEY = pytest.StashKey[ScyllaCluster | None]()

# The clusters recycled since the last phase report, in the config's stash:
# pytest_runtest_makereport copies a failed phase's server logs from them,
# then deletes their files.
RECYCLED_CLUSTERS_KEY = pytest.StashKey[list[ScyllaCluster]]()


# Returns a context manager leasing a cluster to one test: entering it creates
# the cluster and stashes it on the given node, exiting recycles it.
type ClusterFactory = Callable[[_pytest.nodes.Node, str], AbstractAsyncContextManager[ScyllaCluster]]


@pytest.fixture(scope="module")
def testpy_cluster_factory(request: pytest.FixtureRequest,
                           build_mode: str,
                           suite_log_dir: pathlib.Path,
                           scylla_binary: str,
                           coverage_env: dict[str, str],
                           testpy_logger: logging.Logger) -> ClusterFactory:
    """A factory of Scylla clusters configured for the current suite and build mode."""

    suite_config = get_params_stash(node=request.node)[TEST_SUITE]
    options = request.config.option

    # environment variables that should be the base of all processes running in this suit
    base_env = dict(coverage_env)

    @asynccontextmanager
    async def cluster_for_test(node: _pytest.nodes.Node, test_name: str) -> AsyncGenerator[ScyllaCluster]:
        config_options = dict(suite_config.cfg.get("extra_scylla_config_options", {}))
        # If the suite asks for it, add the S3 server of test.py (see start_3rd_party_services()).
        # The address is known only when the run starts, so test_config.yaml cannot contain it.
        # Not every suite can have it: for example, test_create_keyspace_after_config_update
        # needs a Scylla server that does not know this endpoint yet.
        if suite_config.cfg.get("object_storage_endpoint_from_env"):
            config_options["object_storage_endpoints"] = create_conf(
                f"http://{os.environ[S3MockServer.ENV_ADDRESS]}:{os.environ[S3MockServer.ENV_PORT]}",
                S3MockServer.DEFAULT_REGION)
        for event in options.random_events:
            config_options = add_config_options(config_options, RANDOM_EVENTS[event])
        node.stash[CLUSTER_KEY] = cluster = ScyllaCluster(
            test_name=test_name,
            logger=testpy_logger,
            vardir=suite_log_dir,
            mode=build_mode,
            cmdline_options=suite_config.cfg.get("extra_scylla_cmdline_options", []),
            cmdline_options_override=options.extra_scylla_cmdline_options.split(),
            config_options=config_options,
            append_env=base_env,
            scylla_exe=scylla_binary,
            initial_cluster_config=suite_config.cfg.get("initial_cluster_config", {}),
        )
        testpy_logger.info("Created Scylla cluster %s for test %s", cluster, test_name)
        try:
            yield cluster
        except Exception as exc:
            testpy_logger.info("Test %s failed: %s", test_name, exc)
            raise
        finally:
            testpy_logger.info("Test %s finished", test_name)
            await cluster.recycle()
            node.stash[CLUSTER_KEY] = None
            node.config.stash.setdefault(RECYCLED_CLUSTERS_KEY, []).append(cluster)

    return cluster_for_test


@pytest.fixture(scope="module")
async def scylla_cluster(request: pytest.FixtureRequest,
                         testpy_cluster_factory: ClusterFactory,
                         testpy_uname: str) -> AsyncGenerator[ScyllaCluster]:
    """A ScyllaCluster with one server, running on its own thread, shared by the tests in a module."""

    async with testpy_cluster_factory(request.node, testpy_uname) as cluster, cluster.run_in_thread():
        await cluster.add_server()
        cluster.take_log_savepoint()
        yield cluster
        processes = [(server, server.cmd) for server in cluster.running.values() if server.cmd]

    # Nothing stops these servers before the cluster thread's final stop(),
    # which kills each one still running with SIGKILL and waits for it, so
    # any other exit status means the server died, which would otherwise pass
    # unnoticed.  0 follows a shutdown asked for from outside, e.g. a Ctrl-C
    # that reaches the servers too.
    if exits := [f"{server} exited with status code {process.returncode}" for server, process in processes
                 if process.returncode not in (0, -signal.SIGKILL)]:
        raise RuntimeError("; ".join(exits))


def get_cluster_from_pytest_node(node: _pytest.nodes.Node) -> ScyllaCluster | None:
    if CLUSTER_KEY in node.stash:
        return node.stash[CLUSTER_KEY]
    return None if node.parent is None else get_cluster_from_pytest_node(node.parent)


async def recycle_leftover_clusters(session: pytest.Session) -> int:
    """Dispose of the clusters whose fixtures never got to recycle them, e.g. because the run was interrupted.

    Their CLUSTER_KEY stash entry is still set, since the factory
    clears it only after a successful recycle().

    Returns the number of clusters disposed of.
    """
    swept = 0
    seen: set[_pytest.nodes.Node] = set()
    for item in getattr(session, "items", []):
        for node in (item, *item.iter_parents()):
            if node in seen:
                continue
            seen.add(node)
            if cluster := node.stash.get(CLUSTER_KEY, None):
                swept += 1
                logger.warning("Cluster %s was never recycled, disposing of it at exit", cluster)
                try:
                    # The servers are killed here even if waiting for them to
                    # exit fails: that wait belongs to the loop that spawned
                    # them, which is gone by now.
                    await cluster.stop()
                except Exception:
                    logger.warning("Stopping leftover cluster %s did not complete cleanly", cluster, exc_info=True)
                try:
                    # stop() is a no-op now, the rest is loop-free.
                    await cluster.recycle()
                except Exception:
                    logger.warning("Failed to recycle leftover cluster %s", cluster, exc_info=True)
    return swept


def pytest_testpy_sweep_leftovers(session: pytest.Session) -> int:
    """The sweep that the runner asks for at session finish."""

    return asyncio.run(recycle_leftover_clusters(session))


@pytest.hookimpl(tryfirst=True, hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item):
    """Save the server logs of a failed phase, then delete the files of the clusters recycled during the phase."""

    outcome = yield
    report = outcome.get_result()

    recycled = item.config.stash.get(RECYCLED_CLUSTERS_KEY, [])
    if report.failed:
        # The item's cluster, if it still has one, and the clusters recycled
        # during this phase, e.g. a module's cluster in its last teardown.
        clusters = list(recycled)
        if cluster := get_cluster_from_pytest_node(item):
            clusters.append(cluster)
        if clusters:
            try:
                save_failed_phase_logs(item, report, clusters, item.stash[BUILD_MODE])
            except Exception:
                logger.warning("Failed to collect logs for failed test %s", item.name, exc_info=True)

    # Not before the logs above are copied, since the phase that recycled a
    # cluster may be the one that failed, and not at exit either, so that a
    # long run doesn't keep the directories of thousands of clusters on disk.
    for cluster in recycled:
        if not item.config.getoption("--save-log-on-success"):
            for server in cluster.servers.values():
                shutil.rmtree(server.workdir, ignore_errors=True)
                try:
                    server.log_filename.unlink(missing_ok=True)
                except OSError:
                    logger.warning("Failed to delete %s", server.log_filename, exc_info=True)
    recycled.clear()
