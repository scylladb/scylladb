#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

import pytest

from test.cql.cluster_specs import CqlNode, use_cluster
from test.pylib.cql_repl import CQL_TEST_SUFFIX, CqlFile

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from _pytest.nodes import Collector
    from cassandra.cluster import Session


def pytest_collect_file(file_path: Path, parent: Collector) -> Collector | None:
    if file_path.name.endswith(CQL_TEST_SUFFIX):
        # A .cql file cannot have a pytestmark, so it gets its marker here, whatever directory it is in.
        cql_file = CqlFile.from_parent(parent=parent, path=file_path)
        cql_file.add_marker(use_cluster(CqlNode))
        return cql_file
    return None


# Test files are not Python files, so they cannot ask for fixtures: `CqlTest` asks for these ones.


@pytest.fixture
def cql_file_connection(cql: Session) -> Generator[None]:
    """Check if a DB node is still up after test finished."""

    yield

    try:
        # We want to run a do-nothing CQL command.
        # "use system" is the closest to do-nothing I could find...
        cql.execute("use system")
    except Exception as exc:
        pytest.fail(f"Scylla appears to have crashed: {exc}")


@pytest.fixture(scope="module")
def keyspace(cql: Session, this_dc: str) -> Generator[str]:
    """Create a random keyspace for this pytest session.

    The keyspace is created with RF=1, and automatically deleted at the end.
    """
    keyspace_name = f"test_{uuid.uuid4().hex}"
    cql.execute(f"CREATE KEYSPACE {keyspace_name} "
                f"WITH REPLICATION = {{ 'class' : 'NetworkTopologyStrategy', '{this_dc}' : 1 }}")
    yield keyspace_name
    cql.execute(f"DROP KEYSPACE {keyspace_name}")


@pytest.fixture(scope="module")
async def output_path(suite_log_dir: Path, testpy_uname: str) -> Path:
    """A file to collect real output of test's CQL queries to compare with .result file."""

    return suite_log_dir / f"{testpy_uname}.reject"
