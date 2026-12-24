#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The ClusterSpecs of test/cluster, and what they do with a cluster around each test that uses it.

Before the test, the check of a cluster that served a test before and the driver connection; after it, the check of
the server logs, the drain of what the test left running and the report of both.
"""

import asyncio
import logging
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from test import TOP_SRC_DIR, path_to
from test.pylib.cluster_spec import ClusterSpec, use_cluster
from test.pylib.rest_client import read_barrier
from test.pylib.runner import PHASE_REPORT_KEY, SEASTAR_IO_KEY
from test.pylib.scylla_cluster import ServedTest
from test.pylib.testpy_logs import gather_related_logs, make_failed_test_dir

if TYPE_CHECKING:
    from test.pylib.scylla_cluster import ScyllaCluster

# use_cluster is here for a test to import it along with its ClusterSpec.
__all__ = ["EmptyCluster", "RepairNodes", "SharedOneNode", "SharedThreeRacks", "SharedTwoRacks", "ThreeNodes", "ThreeRacks", "use_cluster"]

logger = logging.getLogger(__name__)


class EmptyCluster(ClusterSpec):
    """No servers: what a test of test/cluster gets unless it asks for another cluster.

    test/cluster's other ClusterSpecs derive from it for its steps around each test.
    """
    # The tests stop and crash servers on purpose.
    fail_on_server_exit = False

    # recycle() follows each test that ended clean.
    recycle_after = "function"

    config_options = {
        "authenticator": "AllowAllAuthenticator",
        "authorizer": "AllowAllAuthorizer",
        "enable_user_defined_functions": False,
        "rf_rack_valid_keyspaces": True,
        "tablets_mode_for_new_keyspaces": "enabled",
        "force_effective_capacity_to_raw_disk_capacity": True,
    }

    # Whether the last test ended clean, as finish_test() found.
    ended_clean: bool = False

    # What a test must leave as it found it, when the first test of a cluster that serves several started.
    state_at_start: dict[str, set[str]]

    # The cluster's IO totals when the current test started, if mark_test_start() took them.
    io_baseline: dict[str, int] | None = None

    # The cluster's log patterns to ignore when the current test started, which mark_test_end() puts back.
    ignore_patterns_at_start: tuple[tuple[str, ...], tuple[str, ...]] = ((), ())

    async def setup(self, cluster: ScyllaCluster) -> None:
        pass

    async def reusable_after_test(self, cluster: ScyllaCluster, *, failed: bool) -> bool:
        """Return True if the test ended clean.

        A test that failed, in its setup or in the checks after it too, or failed as expected,
        may have left the cluster as no test should get it.  The cluster stops then, with what
        the test left running, and the next test gets a new one.
        """
        return self.ended_clean and not failed

    async def recycle(self, cluster: ScyllaCluster) -> None:
        """Put back what the last test changed in a cluster that outlives it, or raise.

        Called after each test that ended clean: cluster.history[-1] is that test.  The driver
        is closed by then.  If recycle() raises, the last test fails in its teardown and the
        cluster stops.

        By default it puts nothing back, and raises if the test left a server down, or a
        keyspace, an error injection or a config value that the cluster did not have before,
        or tablet balancing disabled.  A ClusterSpec that puts something back calls this last.
        """
        if self.scope == "function":
            return
        if changes := await self.changes_since_start(cluster):
            raise RuntimeError(f"{cluster.history[-1].name} must leave the cluster that it shares as it found it: {'; '.join(changes)}")

    async def changes_since_start(self, cluster: ScyllaCluster) -> list[str]:
        changes = []
        for what, now in (await shared_state(cluster, self.state_at_start["servers"])).items():
            before = self.state_at_start[what]
            if left := sorted(now - before):
                changes.append(f"{what} left: {left}")
            if gone := sorted(before - now):
                changes.append(f"{what} gone: {gone}")
        return changes

    async def start_test(self, request: pytest.FixtureRequest, cluster: ScyllaCluster) -> None:
        """Check a cluster that served a test before, and connect the driver."""

        # Until finish_test() finds that the test ended clean: it does not run after a failed setup.
        self.ended_clean = False
        if self.scope != "function":
            await self.start_test_on_shared_cluster(request, cluster)
        await connect_driver(cluster)

    async def start_test_on_shared_cluster(self, request: pytest.FixtureRequest, cluster: ScyllaCluster) -> None:
        """Add the test to the history of a cluster that outlives it.

        Fails the test in its setup if the cluster crashed after the last test ended: neither
        that test nor this one answers for it.
        """
        if cluster.history:
            last = cluster.history[-1].name.split("::")[-1]
            if crashes := await crashes_since_the_last_test(cluster):
                pytest.fail(f"cluster {cluster.name} crashed or logged errors after {last} ended: {', '.join(crashes)}", pytrace=False)
            cluster.logger.info("Reusing cluster %s for test %s (test %d on it, after %s)", cluster.name, request.node.name, len(cluster.history) + 1, last)
        else:
            self.state_at_start = await shared_state(cluster)
        test_name = f"{request.getfixturevalue('testpy_uname')}::{request.node.name}"
        await self.mark_test_start(cluster, test_name, gather_io=bool(request.config.getoption("--gather-metrics")))

    async def mark_test_start(self, cluster: ScyllaCluster, test_name: str, gather_io: bool) -> None:
        """Add the test to the history of a cluster that serves several tests, one after another, and mark its start in the server logs.

        A test after the first gets its own log savepoints and IO baseline, so its checks begin at its start marker; the
        first answers for the cluster's setup as well.
        """
        cluster.test_name = test_name
        self.ignore_patterns_at_start = (tuple(cluster.ignore_log_patterns), tuple(cluster.ignore_cores_log_patterns))
        if cluster.history:
            cluster.take_log_savepoint()
        self.io_baseline = await cluster.seastar_io() if gather_io and cluster.history else None
        await cluster.write_log_marker(f"------ Starting test {test_name} ------\n")
        cluster.history.append(ServedTest(name=test_name, log_savepoints=await cluster.log_savepoints()))

    async def mark_test_end(self, cluster: ScyllaCluster, success: bool) -> None:
        """Record the outcome of the test that mark_test_start() marked, if any, and mark its end in the server logs.

        The log patterns that the test added to those to ignore are dropped.
        """
        if not cluster.history:
            return
        cluster.history[-1].outcome = "succeeded" if success else "failed"
        cluster.ignore_log_patterns[:], cluster.ignore_cores_log_patterns[:] = self.ignore_patterns_at_start
        await cluster.write_log_marker(f"------ Ending test {cluster.test_name} ------\n")

        # So that check_all_errors() before the next test sees only what was logged between the two tests.
        cluster.take_log_savepoint()

    def io_of_test(self, seastar_io: dict[str, int] | None) -> dict[str, int] | None:
        """The part of the cluster's IO totals that the current test did."""

        if seastar_io is None or self.io_baseline is None:
            return seastar_io

        # A server the test stopped or restarted takes its counters with it: undercount then, rather than go negative.
        return {name: max(total - self.io_baseline[name], 0) for name, total in seastar_io.items()}

    async def finish_test(self, request: pytest.FixtureRequest, cluster: ScyllaCluster) -> None:
        """Check the server logs, close the driver and drain what the test left running on the cluster.

        Fails a test that passed if the logs have errors or operations are left running.
        """
        test_case_name = request.node.name

        # `request.node.stash` contains reports stored per phase in `pytest_runtest_makereport`
        # from where we can retrieve test failure.
        reports = request.node.stash[PHASE_REPORT_KEY]
        call_report = reports.get("call")
        failed = call_report is not None and call_report.failed

        # Check if the test has the check_nodes_for_errors marker
        found_errors = await cluster.check_all_errors(
            all_errors=request.node.get_closest_marker("check_nodes_for_errors") is not None,
        )

        failed_test_dir_path = None
        if failed or found_errors:
            failed_test_dir_path = make_failed_test_dir(request.config, cluster.mode, test_case_name)

            # Gather the server logs while the cluster is alive and the logs
            # still exist; the stacktrace and links are attached by
            # pytest_runtest_makereport.
            try:
                await gather_related_logs(cluster, failed_test_dir_path)
            except Exception:
                logger.warning("Failed to gather logs for failed test %s", test_case_name, exc_info=True)

        # Close the driver first: nothing below needs it.  The rest runs even
        # if closing fails: it reports what the test left behind.
        try:
            cluster.driver_close()
        finally:
            # The verdict is in already and the leftovers of a failed test are
            # not judged, so there is nothing to wait for: an operation the
            # test left running can be waiting for a server which is paused on
            # an error injection the test never released.  The cluster's
            # thread cancels what is still running before it kills the servers
            # (see ScyllaCluster.run_in_thread()).
            tasks_leaked = "" if failed else await cluster.drain_operations()
            cluster.logger.info("Test %s %s, cluster: %s", cluster.test_name, "FAILED" if failed else "SUCCEEDED", cluster)

            # Scrape before the fixture tears the cluster down: stopped servers
            # take their counters with them.  Skipped under --no-gather-metrics,
            # which is there to keep measurement off the test's critical path.
            seastar_io = self.io_of_test(await cluster.seastar_io()) if request.config.getoption("--gather-metrics") else None
            await self.mark_test_end(cluster, success=not failed)
            request.node.stash[SEASTAR_IO_KEY] = seastar_io

        # Collect the teardown-detected failures and report them all at once,
        # so leaked tasks don't hide the found-errors report or vice versa.
        teardown_failures = []
        if tasks_leaked:
            teardown_failures.append(f"test case {test_case_name} left unfinished tasks on the cluster manager: {tasks_leaked}")
        if found_errors:
            full_message = []
            for server, data in found_errors.items():
                summary = []
                detailed = []

                if criticals := data.get("critical", []):
                    summary.append(f"{len(criticals)} critical error(s)")
                    detailed.extend(map(str.rstrip, criticals))

                if backtraces := data.get("backtraces", []):
                    summary.append(f"{len(backtraces)} backtrace(s)")
                    with open(failed_test_dir_path / f"scylla-{server.server_id}-backtraces.txt", "w") as bt_file:
                        for backtrace in backtraces:
                            bt_file.write(backtrace + "\n\n")
                            decoded_bt = await decode_backtrace(cluster.mode, backtrace)
                            bt_file.write(decoded_bt + "\n\n")
                        detailed.append(f"{len(backtraces)} backtrace(s) saved in {Path(bt_file.name).name}")

                if errors := data.get("error", []):
                    summary.append(f"{len(errors)} error(s)")
                    detailed.extend(map(str.rstrip, errors))

                if cores := data.get("cores", []):
                    summary.append(f"{len(cores)} core(s): {', '.join(cores)}")

                if summary:
                    summary_line = f"Server {server.server_id}: found {', '.join(summary)} (log: { data['log']})"
                    detailed = [f"  {line}" for line in detailed]
                    full_message.append(summary_line)
                    full_message.extend(detailed)

            with open(failed_test_dir_path / "found_errors.txt", "w") as f:
                f.write("\n".join(full_message))
            teardown_failures.extend(full_message)

        # A test that failed, in its setup or in the checks above too, or failed as expected.
        unclean = bool(teardown_failures) or any(report.failed or hasattr(report, "wasxfail") for report in reports.values())
        if cluster.history and unclean:
            cluster.history[-1].outcome = "failed"

        if teardown_failures:
            if failed_test_dir_path is None:
                # A leaked-tasks-only failure surfaces here, after the gather
                # above; copy the logs now, before recycle() deletes them.
                failed_test_dir_path = make_failed_test_dir(request.config, cluster.mode, test_case_name)
                try:
                    await gather_related_logs(cluster, failed_test_dir_path)
                except Exception:
                    logger.warning("Failed to gather logs for failed test %s", test_case_name, exc_info=True)
            if not failed:
                pytest.fail(f"\n{'\n'.join(teardown_failures)}")
        self.ended_clean = not unclean


class ThreeNodes(EmptyCluster):
    """Three nodes."""

    async def setup(self, cluster: ScyllaCluster) -> None:
        await cluster.servers_add(3)


class ThreeRacks(EmptyCluster):
    """Three nodes in dc1, on racks of their own."""

    async def setup(self, cluster: ScyllaCluster) -> None:
        await cluster.servers_add(3, auto_rack_dc="dc1")


class SharedOneNode(EmptyCluster):
    """One node without options of its own, for tests of any file that leave no trace on it."""
    scope = "session"

    async def setup(self, cluster: ScyllaCluster) -> None:
        await cluster.server_add()


class SharedTwoRacks(SharedOneNode):
    """The same with two nodes in dc1, on racks of their own."""

    async def setup(self, cluster: ScyllaCluster) -> None:
        await cluster.servers_add(2, auto_rack_dc="dc1")


class SharedThreeRacks(ThreeRacks):
    """ThreeRacks for tests of any file that leave no trace on it."""
    scope = "session"


class RepairNodes(EmptyCluster):
    """Three nodes in dc1, on racks of their own, that refresh the load stats every second, for tests of a module to share.

    For create_table_for_repair() of test/pylib/repair.py.
    """
    scope = "module"
    config_options = EmptyCluster.config_options | {"tablet_load_stats_refresh_interval_in_seconds": 1}

    async def setup(self, cluster: ScyllaCluster) -> None:
        await cluster.servers_add(3, property_file=[{"dc": "dc1", "rack": f"r{i}"} for i in range(3)])


async def decode_backtrace(build_mode: str, input: str):
    executable = Path(path_to(build_mode, "scylla"))
    proc = await asyncio.create_subprocess_exec(
        (TOP_SRC_DIR / "seastar" / "scripts" / "seastar-addr2line").absolute(),
        "-e",
        executable.absolute(),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate(input=input.encode())
    return f"{stdout.decode()}\n{stderr.decode()}"


async def crashes_since_the_last_test(cluster: ScyllaCluster) -> list[str]:
    """Return the servers that died, logged critical errors or left cores since the last test ended."""

    crashes = [f"server {server.server_id} died" for server in await cluster.running_servers() if not await cluster.server_is_alive(server.server_id)]
    for server, found in (await cluster.check_all_errors()).items():
        lines = [line.strip() for line in [*found.get("critical", []), *found.get("cores", [])]]
        crashes.append(f"server {server.server_id} logged {'; '.join(lines)} (log: {found['log']})")
    return crashes


async def shared_state(cluster: ScyllaCluster, expected_servers: set[str] | None = None) -> dict[str, set[str]]:
    """What a test on a cluster that outlives it must leave as it found it, by kind.

    Only the servers if they are not the expected ones: those left may not answer.
    """
    state = {"servers": {f"server {server.server_id}{"" if await cluster.server_is_alive(server.server_id) else " (down)"}"
                         for server in await cluster.all_servers()}}
    servers = await cluster.running_servers()
    if not servers or expected_servers is not None and state["servers"] != expected_servers:
        return state

    # A server tells those of one shard.  A one-shot injection that another shard never reached goes unnoticed.
    state["error injections"] = {f"{injection} on server {server.server_id}"
                                 for server in servers for injection in await cluster.api.get_enabled_injections(server.ip_addr)}

    # The driver is closed after a test.  Each server has a session of its own.
    sessions = {server.server_id: cluster.running[server.server_id].control_connection for server in servers}
    state["config values"] = {f"{row.name}={row.value} on server {server_id}"
                              for server_id, cql in sessions.items() for row in cql.execute("SELECT name, value FROM system.config")}

    # One server tells these for the cluster, once it has caught up with the last test's changes.
    server = servers[0]
    await read_barrier(cluster.api, server.ip_addr)
    state["keyspaces"] = {row.keyspace_name for row in sessions[server.server_id].execute("SELECT keyspace_name FROM system_schema.keyspaces")}
    balancing = sessions[server.server_id].execute("SELECT tablet_balancing_enabled FROM system.topology")
    state["disabled features"] = {"tablet balancing" for row in balancing if row.tablet_balancing_enabled is False}
    return state


async def connect_driver(cluster: ScyllaCluster) -> None:
    """Connect the driver to the cluster, unless it is connected already or no server is running."""

    if cluster.cql is None and await cluster.running_servers():
        await cluster.driver_connect()
