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
from test.pylib.cluster_spec import ClusterSpec
from test.pylib.runner import PHASE_REPORT_KEY, SEASTAR_IO_KEY
from test.pylib.testpy_logs import gather_related_logs, make_failed_test_dir

if TYPE_CHECKING:
    from test.pylib.scylla_cluster import ScyllaCluster


logger = logging.getLogger(__name__)


class EmptyCluster(ClusterSpec):
    """No servers: what a test of test/cluster gets unless it asks for another cluster.

    test/cluster's other ClusterSpecs derive from it for its steps around each test.
    """
    async def setup(self, cluster: ScyllaCluster) -> None:
        pass

    async def start_test(self, request: pytest.FixtureRequest, cluster: ScyllaCluster) -> None:
        """Connect the driver."""

        await connect_driver(cluster)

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
            request.node.stash[SEASTAR_IO_KEY] = await cluster.seastar_io() if request.config.getoption("--gather-metrics") else None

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
