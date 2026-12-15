#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests for when server_start() extends the system keyspaces on tablets.

The start itself, the waits after it and the driver calls are stubbed: no
Scylla process is involved.
"""

import pathlib
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import pytest

from test.pylib.internal_types import ServerNum
from test.pylib.scylla_cluster import ScyllaCluster
from test.pylib_test._cluster import make_cluster


SERVER = ServerNum(1)


@dataclass
class Calls:
    """What the stubs saw, and how the wait after the start behaves."""

    started: int = 0
    extended: int = 0
    fail_wait: Exception | None = None


@pytest.fixture
async def cluster(tmp_path: pathlib.Path) -> AsyncIterator[tuple[ScyllaCluster, Calls]]:
    """A ScyllaCluster with one server which was added with start=False, with its start and the driver stubbed."""
    cluster = make_cluster(tmp_path)
    calls = Calls()

    async def server_start(server_id: ServerNum, **kwargs: Any) -> None:
        calls.started += 1

    async def server_sees_others(server_id: ServerNum, count: int, interval: float = 45.) -> None:
        if calls.fail_wait:
            raise calls.fail_wait

    async def server_seen_live_by(server_id: ServerNum, seen_by: Any, interval: float = 45.) -> None:
        pass

    async def driver_connect(**kwargs: Any) -> None:
        pass

    async def extend_system_keyspaces() -> None:
        calls.extended += 1

    cluster._server_start = server_start  # type: ignore[method-assign]
    cluster.server_sees_others = server_sees_others  # type: ignore[method-assign]
    cluster._server_seen_live_by = server_seen_live_by  # type: ignore[method-assign]
    cluster.driver_connect = driver_connect  # type: ignore[method-assign]
    cluster.extend_system_keyspaces = extend_system_keyspaces  # type: ignore[method-assign]
    cluster._never_started.add(SERVER)
    try:
        async with cluster.run_in_thread():
            yield cluster, calls
    finally:
        await cluster.recycle()


async def test_only_the_first_start_extends_the_system_keyspaces(cluster) -> None:
    cluster, calls = cluster
    await cluster.server_start(SERVER)
    await cluster.server_start(SERVER)

    assert calls.started == 2
    assert calls.extended == 1


@pytest.mark.parametrize("kwargs", [
    {"manage_system_keyspaces": False},
    {"connect_driver": False},
    {"expected_error": "bad (thing)"},
])
async def test_system_keyspaces_are_not_extended(cluster, kwargs: dict[str, Any]) -> None:
    cluster, calls = cluster
    await cluster.server_start(SERVER, **kwargs)

    assert calls.started == 1
    assert not calls.extended


async def test_start_after_a_failed_first_start_extends_the_system_keyspaces(cluster) -> None:
    cluster, calls = cluster
    calls.fail_wait = TimeoutError("the server does not see the others")
    with pytest.raises(TimeoutError):
        await cluster.server_start(SERVER)
    assert not calls.extended

    calls.fail_wait = None
    await cluster.server_start(SERVER)
    await cluster.server_start(SERVER)

    assert calls.extended == 1
