#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Tests for the initial cluster config file add_server() writes for a server.

Servers are added stopped, so no Scylla process is involved: only the files the
server would be started with are checked.
"""

import pathlib
from typing import Any

import pytest
import yaml

from test.pylib.host_registry import Host
from test.pylib.scylla_server import ScyllaVersionDescription
from test.pylib_test._cluster import make_cluster


VERSION = ScyllaVersionDescription(path="/bin/true", config={}, argv=[])


async def add_stopped_server(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch,
                             suite_options: dict[str, Any], **kwargs: Any) -> tuple[dict[str, Any], pathlib.Path]:
    """Adds a stopped server and returns its scylla.yaml and the path of its initial.cql."""
    cluster = make_cluster(tmp_path, cluster_config_options=suite_options)

    async def lease_host() -> str:
        return "127.0.0.99"

    async def release_host(host: Host) -> None:
        pass

    monkeypatch.setattr(cluster.host_registry, "lease_host", lease_host)
    monkeypatch.setattr(cluster.host_registry, "release_host", release_host)
    async with cluster.run_in_thread():
        info = await cluster.add_server(version=VERSION, start=False, **kwargs)
    server = cluster.stopped[info.server_id]
    config = yaml.safe_load(server.config_filename.read_text())
    return config, server.workdir / "conf/initial.cql"


async def test_suite_and_server_options_are_written_to_the_initial_cluster_config(
        tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The server's options update the suite's, and None drops an option from the file."""
    config, path = await add_stopped_server(
        tmp_path, monkeypatch, {"a": 1, "b": "x'y", "c": True},
        cluster_config={"a": 2, "c": None, "d": False})
    assert config["initial_cluster_config_file"] == str(path.resolve())
    assert path.read_text() == ("ALTER CLUSTER WITH a = 2;\n"
                                "ALTER CLUSTER WITH b = 'x''y';\n"
                                "ALTER CLUSTER WITH d = false;\n")


async def test_no_options_write_no_initial_cluster_config(
        tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config, path = await add_stopped_server(tmp_path, monkeypatch, {"a": 1}, cluster_config={"a": None})
    assert "initial_cluster_config_file" not in config
    assert not path.exists()


async def test_own_initial_cluster_config_file_wins(
        tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A test that names its own file in config= gets that file, not the generated one."""
    own = tmp_path / "own.cql"
    config, path = await add_stopped_server(tmp_path, monkeypatch, {"a": 1},
                                            config={"initial_cluster_config_file": str(own)})
    assert config["initial_cluster_config_file"] == str(own)
    assert not path.exists()
