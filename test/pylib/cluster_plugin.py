#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The clusters of test.py's tests: how they are built and lent to tests, and what becomes of them after a test or the session."""

import asyncio
import logging
import pathlib
import shutil
import signal
from collections import defaultdict
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from itertools import count

import _pytest.nodes
import pytest
from _pytest.scope import _ScopeName

from test.cluster_specs import OneNode
from test.pylib.cluster_boots import count_boots
from test.pylib.cluster_spec import ClusterSpec, is_spec
from test.pylib.runner import BUILD_MODE, PHASE_REPORT_KEY
from test.pylib.scylla_cluster import ScyllaCluster
from test.pylib.skip_types import skip_env
from test.pylib.testpy_logs import save_failed_phase_logs


logger = logging.getLogger(__name__)

# The cluster a fixture created, stashed on a node: the test item for
# `manager`, the node of the cluster's scope for `scylla_cluster`.
# pytest_runtest_makereport copies its server logs into the failed-test dir
# when the test fails.  The factory resets the entry to None once the cluster
# is recycled, so a non-None entry at session finish marks a cluster the sweep
# in recycle_leftover_clusters() still has to dispose of.
CLUSTER_KEY = pytest.StashKey[ScyllaCluster | None]()

# The clusters recycled since the last phase report, in the config's stash:
# pytest_runtest_makereport copies a failed phase's server logs from them,
# then deletes their files.
RECYCLED_CLUSTERS_KEY = pytest.StashKey[list[ScyllaCluster]]()


# Returns a context manager leasing a cluster to one test: entering it creates
# the cluster, with the options of the given ClusterSpec, and stashes it on the
# given node, exiting recycles it.
type ClusterFactory = Callable[[type[ClusterSpec], _pytest.nodes.Node, str], AbstractAsyncContextManager[ScyllaCluster]]

type TeardownCallback = Callable[[], object]


@pytest.fixture(scope="module")
def testpy_cluster_factory(request: pytest.FixtureRequest,
                           build_mode: str,
                           suite_log_dir: pathlib.Path,
                           scylla_binary: str,
                           coverage_env: dict[str, str],
                           testpy_logger: logging.Logger) -> ClusterFactory:
    """A factory of Scylla clusters configured for the current build mode."""

    options = request.config.option

    # environment variables that should be the base of all processes running in this suit
    base_env = dict(coverage_env)

    @asynccontextmanager
    async def cluster_for_test(spec: type[ClusterSpec], node: _pytest.nodes.Node, test_name: str) -> AsyncGenerator[ScyllaCluster]:
        node.stash[CLUSTER_KEY] = cluster = ScyllaCluster(
            test_name=test_name,
            logger=testpy_logger,
            vardir=suite_log_dir,
            mode=build_mode,
            cmdline_options=spec.cmdline_options,
            cmdline_options_override=options.extra_scylla_cmdline_options.split(),
            config_options=spec.config_options,
            append_env=base_env,
            scylla_exe=scylla_binary,
        )
        testpy_logger.info("Created Scylla cluster %s for test %s", cluster, test_name)
        count_boots(node.config, spec, build_mode, "clusters")
        try:
            yield cluster
        except Exception as exc:
            testpy_logger.info("Test %s failed: %s", test_name, exc)
            raise
        finally:
            testpy_logger.info("Test %s finished", test_name)
            count_boots(node.config, spec, build_mode, "server_starts", cluster.server_starts)
            await cluster.recycle()
            node.stash[CLUSTER_KEY] = None
            node.config.stash.setdefault(RECYCLED_CLUSTERS_KEY, []).append(cluster)

    return cluster_for_test


def spec_of(node: pytest.Item | pytest.Collector) -> type[ClusterSpec]:
    """Return the ClusterSpec that the node asks for.

    This is the ClusterSpec of the closest use_cluster marker, or OneNode if there is none.
    Raises pytest.UsageError if the marker does not name exactly one ClusterSpec subclass.
    """
    marker = node.get_closest_marker("use_cluster")
    if marker is None:
        return OneNode
    if len(marker.args) != 1 or marker.kwargs or not is_spec(marker.args[0]):
        raise pytest.UsageError(f"{node.nodeid}: the use_cluster marker takes one ClusterSpec subclass,"
                                f" e.g. use_cluster(TwoNodes), not {marker.args} {marker.kwargs}")
    return marker.args[0]


def scope_node(item: pytest.Item, scope: _ScopeName) -> _pytest.nodes.Node:
    """Return the node of the given scope that the test is in."""

    match scope:
        case "function":
            return item
        case "class":
            # A test outside a class is its own class, as for pytest.
            return item.getparent(pytest.Class) or item
        case "module":
            # A File, since a C++ test's file is not a Module.
            return item.getparent(pytest.File)
        case "package":
            raise NotImplementedError("package-scoped clusters are not implemented")
        case "session":
            return item.session


@dataclass(init=False, unsafe_hash=True)
class SharingGroup:
    """Tests with equal SharingGroups can share one cluster.

    They share it if they also run one after another and each one leaves the cluster reusable.
    """
    spec: type[ClusterSpec]
    build_mode: str

    # The node of the ClusterSpec's scope.
    node: _pytest.nodes.Node

    def __init__(self, item: pytest.Item) -> None:
        self.spec = spec_of(item)
        self.node = scope_node(item, self.spec.scope)
        self.build_mode = item.stash[BUILD_MODE]


# After the hook of test.pylib.runner, which gives each test its build mode.
@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Move each test up to the first test of its SharingGroup."""

    groups_order = defaultdict(count().__next__)  # number SharingGroups in order of appearance

    def sort_key(item: pytest.Item) -> int:
        try:
            return groups_order[SharingGroup(item)]
        except pytest.UsageError:
            # The test's setup reports its wrong marker.
            return groups_order[item]

    items.sort(key=sort_key)


@dataclass
class LiveCluster:
    group: SharingGroup
    spec: ClusterSpec
    cluster: ScyllaCluster

    # The loop of the fixtures, which built the cluster and stops it.
    loop: asyncio.AbstractEventLoop
    stop: Callable[[], Awaitable[None]]

    # Cleanups to run once the cluster is gone, the last one first.
    teardowns: list[TeardownCallback] = field(default_factory=list)

    # Whether fixtures of the test's module use the cluster: they are torn down before it stops.
    used_by_module_fixtures: bool = False


# The cluster of scylla_cluster or manager that runs, in the session's stash: one at a time.
LIVE_CLUSTER_KEY = pytest.StashKey[LiveCluster | None]()

# Set in the session's stash when the release of the cluster fails, for the report of the teardown that it fails.
RELEASE_FAILED_KEY = pytest.StashKey[bool]()

# The test that is being set up, in the session's stash: scylla_cluster is a module's fixture, which pytest does not tell the test.
TEST_IN_SETUP_KEY = pytest.StashKey[pytest.Item]()

# The tests to skip, in the session's stash: those of a SharingGroup in a node, with the test that left their cluster not reusable.
SKIPPED_KEY = pytest.StashKey[list[tuple[_pytest.nodes.Node, SharingGroup, str]]]()


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item: pytest.Item) -> None:
    item.session.stash[TEST_IN_SETUP_KEY] = item
    for node, group, left_by in item.session.stash.get(SKIPPED_KEY, []):
        if node in item.listchain():
            try:
                skipped = SharingGroup(item) == group
            except pytest.UsageError:
                # The test's setup reports its wrong marker.
                continue
            if skipped:
                skip_env(f"{left_by} failed and left its cluster unusable")


async def stop_cluster(session: pytest.Session) -> None:
    """Stop the cluster that runs, then run its cleanups.

    Raises if a server of it exited on its own, unless its ClusterSpec's fail_on_server_exit is False.
    """
    live = session.stash[LIVE_CLUSTER_KEY]
    session.stash[LIVE_CLUSTER_KEY] = None
    processes = [(server, server.cmd) for server in live.cluster.running.values() if server.cmd] if live.spec.fail_on_server_exit else []
    try:
        await live.stop()
    finally:
        for teardown in reversed(live.teardowns):
            try:
                result = teardown()
                if asyncio.iscoroutine(result):
                    await result
            except Exception:
                logger.warning("Cluster teardown %s failed", getattr(teardown, "__qualname__", repr(teardown)), exc_info=True)

    # Nothing stops these servers before the cluster thread's final stop(),
    # which kills each one still running with SIGKILL and waits for it, so
    # any other exit status means the server died, which would otherwise pass
    # unnoticed.  0 follows a shutdown asked for from outside, e.g. a Ctrl-C
    # that reaches the servers too.
    if exits := [f"{server} exited with status code {process.returncode}" for server, process in processes
                 if process.returncode not in (0, -signal.SIGKILL)]:
        raise RuntimeError("; ".join(exits))


def ran_on(item: pytest.Item, live: LiveCluster) -> bool:
    """Return True if the test got past its setup and asks for the cluster that runs."""

    setup = item.stash.get(PHASE_REPORT_KEY, {}).get("setup")
    return setup is not None and setup.passed and SharingGroup(item) == live.group


def has_failed_phase(item: pytest.Item) -> bool:
    return any(report.failed for report in item.stash.get(PHASE_REPORT_KEY, {}).values())


@pytest.fixture(scope="session")
async def release_last_cluster(request: pytest.FixtureRequest) -> AsyncGenerator[None]:
    """Release the cluster left by the last test of the session.

    No test follows the last one to release it, and the fixtures' event loop ends with the session.
    """
    yield
    session = request.session
    live = session.stash.get(LIVE_CLUSTER_KEY, None)
    if live is not None:
        try:
            try:
                if await live.spec.reusable_after_test(live.cluster, failed=has_failed_phase(session.stash[TEST_IN_SETUP_KEY])):
                    await live.spec.recycle(live.cluster)
            finally:
                await stop_cluster(session)
        except BaseException:
            session.stash[RELEASE_FAILED_KEY] = True
            raise


@pytest.fixture(scope="module")
async def scylla_cluster(request: pytest.FixtureRequest,
                         testpy_cluster_factory: ClusterFactory,
                         testpy_uname: str,
                         release_last_cluster: None) -> ScyllaCluster:
    """The cluster that the test asks for: see cluster_for().

    It does not call the ClusterSpec's start_test() and finish_test().  Only test/cluster's
    manager fixture calls them.

    The fixture has module scope, because module-scoped fixtures depend on it, such as
    test/cqlpy's host and cql.  When a test of the module gets another cluster, the
    module's fixtures are set up again for it: see release_cluster_after_test().
    """
    live = await cluster_for(request.session.stash[TEST_IN_SETUP_KEY], testpy_cluster_factory, testpy_uname)
    live.used_by_module_fixtures = True
    return live.cluster


async def cluster_for(item: pytest.Item, factory: ClusterFactory, uname: str) -> LiveCluster:
    """Return the cluster that the test asks for.

    This is the running cluster if the test is in its SharingGroup.  Otherwise that cluster stops
    and a new one starts, on its own thread.  The fixture that calls this depends on release_last_cluster.
    """
    session = item.session
    group = SharingGroup(item)
    live = session.stash.get(LIVE_CLUSTER_KEY, None)
    if live is not None and live.group != group:
        # The test before this one could not tell that it comes next.
        await stop_cluster(session)
        live = None
    if live is None:
        test_name = f"{uname}::{item.name}" if group.spec.scope == "function" else uname
        async with AsyncExitStack() as stack:
            cluster = await stack.enter_async_context(factory(group.spec, group.node, test_name))
            await stack.enter_async_context(cluster.run_in_thread())

            # An instance for each cluster, which can keep what it needs between its calls.
            spec = group.spec()
            await spec.setup(cluster)
            live = LiveCluster(group=group, spec=spec, cluster=cluster, loop=asyncio.get_running_loop(), stop=stack.pop_all().aclose)
            session.stash[LIVE_CLUSTER_KEY] = live
    return live


def release_cluster_after_test(item: pytest.Item, nextitem: pytest.Item | None, teardown_failed: bool) -> None:
    """Leave the running cluster to the next test, or stop it.

    The cluster stays only if its ClusterSpec finds it reusable after this test and the next test is in the same SharingGroup.
    Otherwise it stops, and the next test gets a new one, even in the same module.

    If this test failed and the cluster is not reusable, the rest of the SharingGroup's tests in the recycle_after scope are skipped.
    """
    session = item.session
    live = session.stash.get(LIVE_CLUSTER_KEY, None)
    if live is None:
        return
    failed = teardown_failed or has_failed_phase(item)
    recycle_after = live.spec.recycle_after
    module = item.getparent(pytest.Module)

    # The module's fixtures use the cluster, and pytest tears them down only before a test of another module.
    fixtures_up = live.used_by_module_fixtures and nextitem is not None and nextitem.getparent(pytest.Module) is module

    def run[T](step: Awaitable[T]) -> T:
        try:
            return live.loop.run_until_complete(step)
        except BaseException:
            session.stash[RELEASE_FAILED_KEY] = True
            raise

    reusable = keep = False
    try:
        reusable = run(live.spec.reusable_after_test(live.cluster, failed=failed))
        try:
            keep = reusable and nextitem is not None and SharingGroup(nextitem) == live.group
        except pytest.UsageError:
            # The next test's marker is wrong, which is for its own setup to say.
            pass
        if keep and scope_node(nextitem, recycle_after) is scope_node(item, recycle_after):
            return
        if fixtures_up and not keep:
            # Tear them down first, as the module's end does; the next test sets them up again, on its cluster.
            fixtures_up = False
            session._setupstate.teardown_exact(module.parent)
        if reusable:
            # Also when the cluster stops right after, so that what the tests left is reported whatever test follows them.
            run(live.spec.recycle(live.cluster))
    except BaseException:
        keep = False
        raise
    finally:
        if not keep:
            if failed and not reusable:
                session.stash.setdefault(SKIPPED_KEY, []).append((scope_node(item, recycle_after), live.group, item.nodeid))
            try:
                if fixtures_up:
                    session._setupstate.teardown_exact(module.parent)
            finally:
                run(stop_cluster(session))


@pytest.hookimpl(wrapper=True)
def pytest_runtest_teardown(item: pytest.Item, nextitem: pytest.Item | None) -> Generator[None]:
    """Release the cluster of the scylla_cluster or manager fixture after the test's teardown.

    See release_cluster_after_test().

    This is a hook and not a fixture's teardown, so that it runs after the teardown of every
    fixture that uses the cluster, whatever the fixture's scope, and knows whether one of them
    failed.  An error here fails the test's teardown, unless the teardown has already failed.
    """
    # Before the teardown, which stops the cluster after the last test.
    live = item.session.stash.get(LIVE_CLUSTER_KEY, None)
    if live is not None and ran_on(item, live):
        count_boots(item.config, live.group.spec, live.group.build_mode, "tests")

    session_ends = (KeyboardInterrupt, SystemExit, pytest.exit.Exception)
    teardown_error = None
    try:
        yield
    except session_ends:
        raise
    except BaseException as exc:
        teardown_error = exc
    try:
        release_cluster_after_test(item, nextitem, teardown_failed=teardown_error is not None)
    except session_ends:
        raise
    except BaseException:
        if teardown_error is None:
            raise
        logger.warning("Failed to release the cluster after %s, whose teardown failed", item.nodeid, exc_info=True)
    if teardown_error is not None:
        raise teardown_error


def get_cluster_from_pytest_node(node: _pytest.nodes.Node) -> ScyllaCluster | None:
    # Past the None that a stopped cluster leaves on its node, e.g. on a test that had its own in a session that shares one.
    if cluster := node.stash.get(CLUSTER_KEY, None):
        return cluster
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
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[None]):
    """Save the server logs of a failed phase, then delete the files of the clusters recycled during the phase."""

    outcome = yield
    report = outcome.get_result()

    if call.when == "teardown" and item.session.stash.get(RELEASE_FAILED_KEY, False):
        item.session.stash[RELEASE_FAILED_KEY] = False
        if hasattr(report, "wasxfail"):
            # An xfail mark is about the test, not about the cluster that it leaves.
            del report.wasxfail
            report.outcome = "failed"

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
