#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for which server a test asks for under test.py, when SharedNode's server serves the next test, and what SharedNode puts back between test files."""

import importlib
import json
import signal
import warnings
from types import SimpleNamespace

import pytest

from test import TOP_SRC_DIR
from test.cluster_specs import OneNode, OwnNode, SharedNode
from test.cqlpy import cluster_specs as cqlpy_specs
from test.cqlpy import conftest as cqlpy_conftest
from test.cqlpy import fixtures as cqlpy_fixtures
from test.cqlpy.test_ssl import TlsNode
from test.pylib.cluster_spec import is_spec
from test.pylib_test._scan_py_files import iter_test_py_files


class StubServer:
    """Stands in for the server of a cluster and for its CQL session: answers from its keyspaces and config, and records what else it is asked to execute."""

    def __init__(self) -> None:
        self.keyspaces = {"system", "system_schema"}
        self.config = {
            "tombstone_warn_threshold": "1000",
            "experimental_features": "[udf, keyspace-storage-options]",
            "alternator_http_response_server_header": '""',
        }

        # The names of the config values that an UPDATE does not change.
        self.read_only: set[str] = set()
        self.executed: list[str | tuple[str, tuple[str, ...]]] = []
        self.control_connection = self

        # The server's process, and whether it answers.
        self.cmd = SimpleNamespace(returncode=None)
        self.silent = False

    def execute(self, query: str, parameters: tuple[str, ...] | None = None) -> list[SimpleNamespace]:
        if self.silent:
            raise TimeoutError(query)
        if query == "SELECT keyspace_name FROM system_schema.keyspaces":
            return [SimpleNamespace(keyspace_name=keyspace) for keyspace in self.keyspaces]
        if query == "SELECT name, value FROM system.config":
            return [SimpleNamespace(name=name, value=value) for name, value in self.config.items()]
        self.executed.append(query if parameters is None else (query, parameters))
        if query.startswith("DROP KEYSPACE "):
            self.keyspaces.remove(query.removeprefix("DROP KEYSPACE ").strip('"'))
        if query == "UPDATE system.config SET value = %s WHERE name = %s" and parameters[1] not in self.read_only:
            # As the server: it gives a string option's value in JSON, and takes it as it is.
            value, name = parameters
            self.config[name] = json.dumps(value) if self.config[name].startswith('"') else value
        return []

    # The cluster's part.
    @property
    def running(self) -> dict[int, StubServer]:
        return {1: self}

    async def add_server(self) -> None:
        pass

    def take_log_savepoint(self) -> None:
        pass


@pytest.fixture
async def shared() -> tuple[SharedNode, StubServer]:
    """A SharedNode and the server it has set up."""

    spec, server = SharedNode(), StubServer()
    await spec.setup(server)
    return spec, server


def test_specs_live_for_their_scopes() -> None:
    assert (SharedNode.scope, OneNode.scope, OwnNode.scope) == ("session", "module", "function")


def test_specs_shared_by_files_are_in_a_catalogue() -> None:
    """A ClusterSpec that lives longer than a module is defined in a cluster_specs.py.

    A cluster is shared by the tests that ask for the same class: two equal classes in two test files would never share one.
    """
    misplaced = []
    for path in iter_test_py_files():
        # A file has to import a ClusterSpec to derive one from it.
        if path.name == "cluster_specs.py" or "cluster_spec" not in path.read_text():
            continue
        module = importlib.import_module(".".join(path.relative_to(TOP_SRC_DIR).with_suffix("").parts))
        misplaced += [f"{path}: {spec.__name__}" for spec in vars(module).values()
                      if is_spec(spec) and spec.__module__ == module.__name__ and spec.scope in ("package", "session")]
    assert not misplaced, "Move to a cluster_specs.py:\n" + "\n".join(misplaced)


def test_every_server_of_cqlpy_has_the_options_of_its_default_one() -> None:
    """The ClusterSpecs that some tests of test/cqlpy ask for change how long the server lives, not its command line."""

    assert cqlpy_conftest.pytestmark[0].args == (cqlpy_specs.CqlpyNode,)
    assert cqlpy_specs.CqlpyNode.cmdline_options
    for spec, scope in (cqlpy_specs.ClockNode, "session"), (cqlpy_specs.OwnNode, "function"), (TlsNode, "module"):
        assert (spec.cmdline_options, spec.scope) == (cqlpy_specs.CqlpyNode.cmdline_options, scope)


def test_test_that_takes_the_clock_asks_for_the_server_of_clock_tests() -> None:
    """Only a test that takes the clock fixture gets the marker of the clock tests' server, which is closer to it than the suite's."""

    marks = []
    cqlpy_fixtures.pytest_itemcollected(SimpleNamespace(fixturenames=["cql", "clock"], add_marker=marks.append))
    assert [(mark.name, mark.args) for mark in marks] == [("use_cluster", (cqlpy_specs.ClockNode,))]

    cqlpy_fixtures.pytest_itemcollected(SimpleNamespace(fixturenames=["cql", "test_keyspace"], add_marker=marks.append))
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


async def test_recycle_drops_the_keyspaces_that_tests_left(shared: tuple[SharedNode, StubServer]) -> None:
    """recycle() drops the keyspaces that the server did not have after its setup, and warns with their names."""

    spec, server = shared
    server.keyspaces |= {"test_1", "Test_2"}

    with pytest.warns(UserWarning, match=r"^The test must drop the keyspaces it creates: left behind \['Test_2', 'test_1'\]$"):
        await spec.recycle(server)

    assert server.executed == ['DROP KEYSPACE "Test_2"', 'DROP KEYSPACE "test_1"']
    assert server.keyspaces == {"system", "system_schema"}


async def test_recycle_of_an_unchanged_server_does_nothing(shared: tuple[SharedNode, StubServer]) -> None:
    """The twin of the test above: nothing to drop and no warning."""

    spec, server = shared

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        await spec.recycle(server)

    assert server.executed == []


async def test_recycle_fails_when_the_server_has_a_new_system_keyspace(shared: tuple[SharedNode, StubServer]) -> None:
    """recycle() drops no system keyspace, the server's or a test's: it raises on a new one, which stops the server."""

    spec, server = shared
    server.keyspaces |= {"system_traces", "test_1"}

    with pytest.raises(RuntimeError, match=r"^The server that the tests share has new system keyspaces \['system_traces'\]$"):
        await spec.recycle(server)

    assert server.executed == []
    assert server.keyspaces == {"system", "system_schema", "system_traces", "test_1"}


async def test_recycle_fails_when_a_keyspace_of_the_server_is_gone(shared: tuple[SharedNode, StubServer]) -> None:
    """recycle() cannot put back a keyspace that the server had after its setup: it raises, which stops the server."""

    spec, server = shared
    server.keyspaces.remove("system_schema")

    with pytest.raises(RuntimeError, match=r"^The tests dropped the keyspaces \['system_schema'\] of the server they share$"):
        await spec.recycle(server)


async def test_recycle_puts_back_the_config_values_that_tests_changed(shared: tuple[SharedNode, StubServer]) -> None:
    """recycle() writes back the config values that differ from those the server had after its setup, and warns with their names."""

    spec, server = shared
    server.config |= {"tombstone_warn_threshold": "5", "experimental_features": "[]", "alternator_http_response_server_header": '"Server"'}

    with pytest.warns(UserWarning, match=r"^The test must put back the config values it changes:"
                                         r" changed \['alternator_http_response_server_header', 'experimental_features', 'tombstone_warn_threshold'\]$"):
        await spec.recycle(server)

    # A string option's value goes back decoded: the server would take its JSON form for the string itself.
    update = "UPDATE system.config SET value = %s WHERE name = %s"
    assert server.executed == [
        (update, ("", "alternator_http_response_server_header")),
        (update, ("[udf, keyspace-storage-options]", "experimental_features")),
        (update, ("1000", "tombstone_warn_threshold")),
    ]
    assert server.config["alternator_http_response_server_header"] == '""'


async def test_recycle_fails_when_a_config_value_cannot_be_put_back(shared: tuple[SharedNode, StubServer]) -> None:
    """A value that the server does not take back as it gave it stays changed: recycle() raises, which stops the server."""

    spec, server = shared
    server.config |= {"tombstone_warn_threshold": "5", "experimental_features": "[]"}
    server.read_only.add("experimental_features")

    with pytest.raises(RuntimeError, match=r"^Cannot put back the config values \['experimental_features'\] of the server that the tests share$"):
        await spec.recycle(server)
