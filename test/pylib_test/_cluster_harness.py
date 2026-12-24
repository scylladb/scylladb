#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Runs test modules against test/cluster's real fixtures and the report hook, with stub clusters."""

import os
import pathlib
import re
import subprocess
import sys
import textwrap
from dataclasses import dataclass

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]

# test/cluster's fixtures, the cluster factory and the report hook, with just
# enough of test.py's options, stash entries and fixtures around them to run
# outside test/.  The clusters are StubCluster's.
CONFTEST = textwrap.dedent("""\
    import logging
    import pathlib

    import pytest

    from test.cluster import cluster_specs
    from test.cluster.conftest import pytestmark
    from test.cluster.fixtures import manager, scylla_cluster_teardowns
    from test.pylib import cluster_boots, cluster_plugin, connect_options
    from test.pylib.runner import BUILD_MODE, SEASTAR_IO_KEY, coverage_env, pytest_addhooks, pytest_runtest_makereport
    from test.pylib_test._stub_cluster import StubCluster, record_event

    # Gives the tests test/cluster's default cluster: the pytestmark of its conftest.py, imported above.
    pytest_plugins = ["test.pylib.conftest_marks"]

    cluster_plugin.ScyllaCluster = StubCluster

    async def decode_backtrace(build_mode, backtrace):
        return f"decoded {backtrace}"

    cluster_specs.decode_backtrace = decode_backtrace

    def pytest_configure(config):
        # Not in pytest_plugins, which warns about a plugin module that is imported already.
        config.pluginmanager.register(cluster_boots)
        config.pluginmanager.register(cluster_plugin)

    def pytest_addoption(parser):
        connect_options.add_cql_connection_options(parser)
        connect_options.add_s3_options(parser)
        parser.addoption("--tmpdir")
        parser.addoption("--save-log-on-success", action="store_true", dest="save_log_on_success")
        parser.addoption("--coverage", action="store_true")
        parser.addoption("--extra-scylla-cmdline-options", default="")
        parser.addoption("--gather-metrics", action="store_true")

    def pytest_collection_modifyitems(items):
        for item in items:
            item.stash[BUILD_MODE] = "dev"

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_protocol(item):
        record_event(f"--- {item.name}")
        try:
            return (yield)
        finally:
            record_event(f"seastar_io: {item.stash.get(SEASTAR_IO_KEY, 'not set')}")

    @pytest.fixture(scope="module")
    def build_mode():
        return "dev"

    @pytest.fixture(scope="module")
    def suite_log_dir(request):
        return pathlib.Path(request.config.getoption("--tmpdir"), "dev")

    @pytest.fixture(scope="module")
    def scylla_binary():
        return "scylla"

    @pytest.fixture(scope="module")
    def testpy_uname(request):
        return request.module.__name__

    @pytest.fixture(scope="module")
    def testpy_logger(testpy_uname):
        return logging.getLogger(testpy_uname)
    """)

INI = textwrap.dedent("""\
    [pytest]
    addopts = -p no:sugar -p no:xdist -p no:cacheprovider -rA --color=no
    asyncio_mode = auto
    asyncio_default_fixture_loop_scope = session
    xfail_strict = true
    markers =
        check_nodes_for_errors
    """)


@dataclass
class HarnessRun:
    output: str
    all_events: list[str]
    failed_test_dir: pathlib.Path

    def outcomes(self, test: str) -> list[str]:
        """The test's lines in the short summary, e.g. ["PASSED", "ERROR"] for a test whose teardown failed."""

        return re.findall(rf"^([A-Z]+) \S+::{re.escape(test)}(?: |$)", self.output, flags=re.MULTILINE)

    def events(self, test: str) -> list[str]:
        """What the stub clusters and the harness recorded while the test ran, set up and torn down, in order."""

        start = self.all_events.index(f"--- {test}") + 1
        end = next((i for i in range(start, len(self.all_events)) if self.all_events[i].startswith("--- ")),
                   len(self.all_events))
        return self.all_events[start:end]


def run_with_cluster_fixtures(path: pathlib.Path, *args: str, **modules: str) -> HarnessRun:
    """Run the modules in a pytest session of their own, in the given empty directory.

    A subprocess, because the harness replaces ScyllaCluster in a plugin that this session uses too.
    """
    (path / "conftest.py").write_text(CONFTEST)
    (path / "pytest.ini").write_text(INI)
    for name, source in modules.items():
        (path / f"{name}.py").write_text(textwrap.dedent(source))
    tmpdir = path / "testlog"
    (tmpdir / "pytest_tests_logs").mkdir(parents=True)

    # The inner session runs in a temporary directory, so it can only import test.* if the repository root is on the path.
    env = os.environ | {"PYTHONPATH": os.pathsep.join(filter(None, [str(REPO_ROOT), os.environ.get("PYTHONPATH")]))}

    # Its scenarios fail on purpose and its summary is parsed, so the options of the outer session's environment stay out.
    env.pop("PYTEST_ADDOPTS", None)
    process = subprocess.run([sys.executable, "-m", "pytest", f"--tmpdir={tmpdir}", *args], cwd=path, env=env, capture_output=True, text=True, check=False)

    # A session that breaks after its summary has still printed the outcomes that the tests read.
    assert process.returncode in (pytest.ExitCode.OK, pytest.ExitCode.TESTS_FAILED), process.stdout + process.stderr
    events = path / "events.log"
    return HarnessRun(output=process.stdout + process.stderr,
                      all_events=events.read_text().splitlines() if events.exists() else [],
                      failed_test_dir=tmpdir / "dev" / "failed_test")
