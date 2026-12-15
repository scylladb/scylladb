#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for which server a test asks for under test.py, none under a run script, and for when SharedNode's server serves the next test."""

import signal
from types import SimpleNamespace

import pytest

from test import TEST_RUNNER
from test import conftest as root_conftest
from test.cluster_specs import ClockNode, OneNode, OwnNode, SharedNode
from test.cqlpy import conftest as cqlpy_conftest
from test.scylla_gdb import conftest as scylla_gdb_conftest

UNDER_TEST_PY = TEST_RUNNER != "runpy"


class StubServer:
    """Stands in for the server of a cluster and for its CQL session: answers with its keyspaces."""

    def __init__(self) -> None:
        self.keyspaces = {"system", "system_schema"}
        self.control_connection = self

        # The server's process, and whether it answers.
        self.cmd = SimpleNamespace(returncode=None)
        self.silent = False

    def execute(self, query: str) -> list[SimpleNamespace]:
        if self.silent:
            raise TimeoutError(query)
        assert query == "SELECT keyspace_name FROM system_schema.keyspaces"
        return [SimpleNamespace(keyspace_name=keyspace) for keyspace in self.keyspaces]

    # The cluster's part.
    @property
    def running(self) -> dict[int, StubServer]:
        return {1: self}

    async def add_server(self, config: dict[str, object] | None = None) -> None:
        self.added_with = config

    def take_log_savepoint(self) -> None:
        pass


@pytest.fixture
async def shared() -> tuple[SharedNode, StubServer]:
    """A SharedNode and the server it has set up."""

    spec, server = SharedNode(), StubServer()
    await spec.setup(server)
    return spec, server


async def test_server_gets_the_options_of_its_spec() -> None:
    """A ClusterSpec's config_options goes to the server that its setup() adds.  By default there is none."""

    class Configured(SharedNode):
        config_options = {"native_transport_port_ssl": 9142}

    server = StubServer()
    await Configured().setup(server)
    assert server.added_with == {"native_transport_port_ssl": 9142}

    server = StubServer()
    await SharedNode().setup(server)
    assert server.added_with is None


def test_suites_ask_for_the_shared_server() -> None:
    """test/conftest.py asks for SharedNode for the tests of every suite, and test/scylla_gdb for a server for each of its test files."""

    marks = [(mark.name, mark.args) for mark in [getattr(root_conftest, "pytestmark", None)] if mark is not None]
    assert marks == ([("use_cluster", (SharedNode,))] if UNDER_TEST_PY else [])

    mark = scylla_gdb_conftest.pytestmark
    assert (mark.name, mark.args) == ("use_cluster", (OneNode,))
    assert (SharedNode.scope, ClockNode.scope, OneNode.scope, OwnNode.scope) == ("session", "session", "module", "function")


def test_test_that_takes_the_clock_asks_for_the_server_of_clock_tests() -> None:
    """Only a test that takes the clock fixture gets the marker of the clock tests' server, which is closer to it than the suite's."""

    marks = []
    cqlpy_conftest.pytest_itemcollected(SimpleNamespace(fixturenames=["cql", "clock"], add_marker=marks.append))
    assert [(mark.name, mark.args) for mark in marks] == [("use_cluster", (ClockNode,))]

    cqlpy_conftest.pytest_itemcollected(SimpleNamespace(fixturenames=["cql", "test_keyspace"], add_marker=marks.append))
    assert len(marks) == 1


@pytest.mark.parametrize(("failed", "returncode", "silent", "reusable"), [
    (False, None, False, True),
    (True, None, False, True),
    (False, -signal.SIGABRT, False, False),
    (True, None, True, False),
    (False, None, True, True),
], ids=["passed", "failed", "exited", "failed and silent", "passed and silent"])
async def test_shared_server_serves_the_next_test_while_it_runs(shared: tuple[SharedNode, StubServer],
                                                                failed: bool,
                                                                returncode: int | None,
                                                                silent: bool,
                                                                reusable: bool) -> None:
    """The server goes to the next test after a failed one too, as under test/cqlpy/run, unless it exited or no longer answers.

    It is asked for an answer only after a failed test.
    """
    spec, server = shared
    server.cmd.returncode = returncode
    server.silent = silent

    assert await spec.reusable_after_test(server, failed=failed) is reusable
