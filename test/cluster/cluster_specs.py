#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The ClusterSpecs of test/cluster, and what they do with a cluster around each test that uses it.

Before the test, the driver connection; after it, the check of the server logs, the drain of what the test left running
and the report of both.
"""

import asyncio
import logging
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from test import TOP_SRC_DIR, path_to
from test.pylib.cluster_spec import ClusterSpec, use_cluster
from test.pylib.runner import PHASE_REPORT_KEY, SEASTAR_IO_KEY
from test.pylib.scylla_cluster import ServedTest
from test.pylib.testpy_logs import gather_related_logs, make_failed_test_dir

if TYPE_CHECKING:
    from test.pylib.scylla_cluster import ScyllaCluster

# use_cluster is here for a test to import it along with its ClusterSpec.
__all__ = ["EmptyCluster", "ThreeNodes", "ThreeRacks", "use_cluster"]

logger = logging.getLogger(__name__)


class EmptyCluster(ClusterSpec):
    """No servers: what a test of test/cluster gets unless it asks for another cluster.

    test/cluster's other ClusterSpecs derive from it for its steps around each test.
    """
    # The tests stop and crash servers on purpose.
    fail_on_server_exit = False

    # The cluster's IO totals when the current test started, if mark_test_start() took them.
    io_baseline: dict[str, int] | None = None

    async def setup(self, cluster: ScyllaCluster) -> None:
        pass

    async def start_test(self, request: pytest.FixtureRequest, cluster: ScyllaCluster) -> None:
        """Connect the driver."""

        await connect_driver(cluster)

    async def mark_test_start(self, cluster: ScyllaCluster, test_name: str, gather_io: bool) -> None:
        """Add the test to the history of a cluster that serves several tests, one after another, and mark its start in the server logs.

        A test after the first gets its own log savepoints and IO baseline, so its checks begin at its start marker; the
        first answers for the cluster's setup as well.
        """
        cluster.test_name = test_name
        if cluster.history:
            cluster.take_log_savepoint()
        self.io_baseline = await cluster.seastar_io() if gather_io and cluster.history else None
        await cluster.write_log_marker(f"------ Starting test {test_name} ------\n")
        cluster.history.append(ServedTest(name=test_name, log_savepoints=await cluster.log_savepoints()))

    async def mark_test_end(self, cluster: ScyllaCluster, success: bool) -> None:
        """Record the outcome of the test that mark_test_start() marked, if any, and mark its end in the server logs."""

        if not cluster.history:
            return
        cluster.history[-1].outcome = "succeeded" if success else "failed"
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


class ThreeNodes(EmptyCluster):
    """Three nodes."""

    async def setup(self, cluster: ScyllaCluster) -> None:
        await cluster.servers_add(3)


class ThreeRacks(EmptyCluster):
    """Three nodes in dc1, on racks of their own."""

    async def setup(self, cluster: ScyllaCluster) -> None:
        await cluster.servers_add(3, auto_rack_dc="dc1")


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


async def connect_driver(cluster: ScyllaCluster) -> None:
    """Connect the driver to the cluster, unless it is connected already or no server is running."""

    if cluster.cql is None and await cluster.running_servers():
        await cluster.driver_connect()
