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

from test import TOP_SRC_DIR
from test.pylib.driver_utils import parse_initial_cluster_config
from test.pylib.host_registry import Host
from test.pylib.scylla_cluster import ScyllaCluster
from test.pylib.scylla_server import ScyllaVersionDescription
from test.pylib_test._cluster import make_cluster


def conf_statements() -> str:
    """The statements add_server() writes for conf/initial-cluster-config.cql alone."""
    options = parse_initial_cluster_config((TOP_SRC_DIR / "conf/initial-cluster-config.cql").read_text())
    return "".join(f"ALTER CLUSTER WITH {name} = {value};\n" for name, value in options.items())


def stopped_cluster(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch,
                    suite_options: dict[str, Any] | None = None) -> ScyllaCluster:
    cluster = make_cluster(tmp_path, initial_cluster_config=suite_options)
    # add_server() checks that the executable exists; it is never started.
    cluster.scylla_exe = "/bin/true"

    async def lease_host() -> str:
        return "127.0.0.99"

    async def release_host(host: Host) -> None:
        pass

    monkeypatch.setattr(cluster.host_registry, "lease_host", lease_host)
    monkeypatch.setattr(cluster.host_registry, "release_host", release_host)
    return cluster


async def add_stopped_server(cluster: ScyllaCluster, version_path: str | None = None,
                             **kwargs: Any) -> tuple[dict[str, Any], pathlib.Path]:
    """Adds a stopped server and returns its scylla.yaml and the path of its generated file."""
    version = ScyllaVersionDescription(path=version_path or cluster.scylla_exe, config={}, argv=[])
    async with cluster.run_in_thread():
        info = await cluster.add_server(version=version, start=False, **kwargs)
    server = cluster.stopped[info.server_id]
    config = yaml.safe_load(server.config_filename.read_text())
    return config, server.workdir / "conf/initial-cluster-config.cql"


async def test_conf_suite_and_test_options_are_merged(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The file is conf/initial-cluster-config.cql, then the suite's options, then the test's;
    a later source overrides an earlier one, and None drops an option."""
    cluster = stopped_cluster(tmp_path, monkeypatch, {"a": 1, "b": "x'y", "c": True})
    cluster.initial_cluster_config = {"a": 2, "c": None, "d": False}
    config, path = await add_stopped_server(cluster)
    assert config["initial_cluster_config_file"] == str(path.resolve())
    assert path.read_text() == conf_statements() + ("ALTER CLUSTER WITH a = 2;\n"
                                                    "ALTER CLUSTER WITH b = 'x''y';\n"
                                                    "ALTER CLUSTER WITH d = false;\n")


async def test_no_options_write_no_initial_cluster_config(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Dropping every option, including those of conf/initial-cluster-config.cql, leaves no file."""
    conf_options = parse_initial_cluster_config((TOP_SRC_DIR / "conf/initial-cluster-config.cql").read_text())
    cluster = stopped_cluster(tmp_path, monkeypatch)
    cluster.initial_cluster_config = dict.fromkeys(conf_options)
    config, path = await add_stopped_server(cluster)
    assert "initial_cluster_config_file" not in config
    assert not path.exists()


async def test_own_initial_cluster_config_file_wins(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A test that names its own file in config= gets that file as is."""
    own = tmp_path / "own.cql"
    config, path = await add_stopped_server(stopped_cluster(tmp_path, monkeypatch, {"a": 1}),
                                            config={"initial_cluster_config_file": str(own)})
    assert config["initial_cluster_config_file"] == str(own)
    assert not path.exists()


async def test_own_file_conflicts_with_initial_cluster_config(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cluster = stopped_cluster(tmp_path, monkeypatch)
    cluster.initial_cluster_config = {"a": 1}
    with pytest.raises(AssertionError, match="conflicts with initial_cluster_config"):
        await add_stopped_server(cluster, config={"initial_cluster_config_file": str(tmp_path / "own.cql")})


async def test_other_version_gets_no_initial_cluster_config(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A server running another executable, as in an upgrade test, gets no generated file."""
    config, path = await add_stopped_server(stopped_cluster(tmp_path, monkeypatch, {"a": 1}), version_path="/bin/false")
    assert "initial_cluster_config_file" not in config
    assert not path.exists()


async def test_initial_cluster_config_is_set_before_the_first_server(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Setting initial_cluster_config after a server is added raises, even if the server is stopped."""
    cluster = stopped_cluster(tmp_path, monkeypatch)
    await add_stopped_server(cluster)
    with pytest.raises(RuntimeError, match="before the first server is added"):
        cluster.initial_cluster_config = {"a": 1}


def test_parse_initial_cluster_config() -> None:
    text = """-- a comment; with a semicolon
              ALTER CLUSTER WITH a = 1;
              ALTER CLUSTER WITH b = 'x;--y''z';
              alter cluster with c=-2"""
    assert parse_initial_cluster_config(text) == {"a": "1", "b": "'x;--y''z'", "c": "-2"}


@pytest.mark.parametrize("text", ["ALTER DATACENTER dc1 WITH a = 1",
                                  "ALTER RACK r1 WITH a = 1",
                                  "ALTER CLUSTER WITH a = 1 AND b = 2",
                                  "ALTER CLUSTER WITH a 1"])
def test_parse_initial_cluster_config_rejects(text: str) -> None:
    with pytest.raises(ValueError, match="unsupported initial cluster config statement"):
        parse_initial_cluster_config(text)
