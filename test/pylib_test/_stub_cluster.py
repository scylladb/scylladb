#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Stand-ins for ScyllaCluster and its servers, for tests of the cluster and of the fixtures and hooks around it."""

import logging
import pathlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

from test.pylib.internal_types import IPAddress, ServerInfo, ServerNum
from test.pylib.scylla_server import ScyllaServer

# In the current directory, which run_with_cluster_fixtures() makes the inner session's own.
EVENTS = pathlib.Path("events.log")


def record_event(event: str) -> None:
    with EVENTS.open("a") as events:
        events.write(f"{event}\n")


def recorded_events() -> list[str]:
    return EVENTS.read_text().splitlines() if EVENTS.exists() else []


class StubApi:
    """Stands in for the REST API of the servers: the error injections that a test left, by the address of their server."""

    def __init__(self) -> None:
        self.client = SimpleNamespace(post=self.post)
        self.injections: dict[IPAddress, list[str]] = {}

    async def post(self, path: str, **kwargs: Any) -> None:
        pass

    async def get_enabled_injections(self, node_ip: IPAddress) -> list[str]:
        return self.injections.get(node_ip, [])


class StubSession:
    """Stands in for the CQL session of a server: answers from the attributes that a test can set."""

    def __init__(self) -> None:
        self.keyspaces = ["system"]
        self.config = {"cache": "true"}
        self.tablet_balancing_enabled: bool | None = None

    def execute(self, query: str) -> list[SimpleNamespace]:
        match query.split(" FROM ")[1]:
            case "system_schema.keyspaces":
                return [SimpleNamespace(keyspace_name=keyspace) for keyspace in self.keyspaces]
            case "system.config":
                return [SimpleNamespace(name=name, value=value) for name, value in self.config.items()]
            case "system.topology":
                return [SimpleNamespace(tablet_balancing_enabled=self.tablet_balancing_enabled)]
        raise ValueError(query)


class StubCluster:
    """Records the calls it gets in events.log, in order, and answers them from attributes a test can set."""

    def __init__(self, test_name: str, logger: logging.Logger, vardir: pathlib.Path, mode: str, **kwargs: Any) -> None:
        self.name = f"cluster{sum(' created for ' in event for event in recorded_events()) + 1}"
        self.test_name = test_name
        self.logger = logger
        self.vardir = vardir
        self.mode = mode
        self.servers: dict[ServerNum, SimpleNamespace] = {}
        self.server_starts = 0
        self.history: list[Any] = []
        self.cql: object | None = None
        self.port = 9042
        self.use_ssl = False
        self.auth_provider: Any = None
        self.ignore_log_patterns: list[str] = []
        self.ignore_cores_log_patterns: list[str] = []

        self.api = StubApi()

        # What a test sets to script the answers.
        self.dead: set[int] = set()
        self.found_errors: dict[ServerInfo, dict[str, list[str] | str]] = {}
        self.leak = ""
        self.driver_close_error: Exception | None = None
        self.record(f"created for {test_name}")

    def record(self, event: str) -> None:
        record_event(f"{self.name} {event}")

    @asynccontextmanager
    async def run_in_thread(self) -> AsyncIterator[StubCluster]:
        self.record("thread started")
        try:
            yield self
        finally:
            self.record("thread stopped")

    async def servers_add(self, servers_num: int = 1, **kwargs: Any) -> list[ServerInfo]:
        self.record(f"servers_add({", ".join([str(servers_num), *(f"{k}={v!r}" for k, v in kwargs.items())])})")
        self.vardir.mkdir(parents=True, exist_ok=True)
        added = []
        self.server_starts += servers_num
        for _ in range(servers_num):
            server_id = ServerNum(len(self.servers) + 1)
            workdir = self.vardir / f"{self.name}-server{server_id}"
            log = workdir.with_suffix(".log")
            log.write_text(f"log of server {server_id} of {self.name}\n")
            self.servers[server_id] = SimpleNamespace(server_id=server_id, workdir=workdir, log_filename=log, cmd=SimpleNamespace(returncode=None),
                                                      control_connection=StubSession())
            added.append(self.server_info(server_id))
        return added

    @staticmethod
    def server_info(server_id: ServerNum) -> ServerInfo:
        ip_addr = IPAddress(f"127.0.0.{server_id}")
        return ServerInfo(server_id, ip_addr, ip_addr, "dc1", "rack1", 1000 + server_id)

    @property
    def running(self) -> dict[ServerNum, SimpleNamespace]:
        return self.servers

    async def running_servers(self) -> list[ServerInfo]:
        return [self.server_info(server_id) for server_id in self.servers]

    all_servers = running_servers

    async def server_is_alive(self, server_id: ServerNum) -> bool:
        return server_id not in self.dead

    def take_log_savepoint(self) -> None:
        pass

    async def log_savepoints(self) -> dict[ServerNum, int]:
        return {}

    async def write_log_marker(self, marker: str) -> None:
        pass

    async def server_open_log(self, server_id: ServerNum) -> SimpleNamespace:
        self.record(f"server_open_log({server_id})")
        return SimpleNamespace(file=self.servers[server_id].log_filename)

    async def driver_connect(self) -> None:
        self.record(f"driver_connect(port={self.port}, ssl={self.use_ssl},"
                    f" auth={getattr(self.auth_provider, "username", None)})")
        self.cql = object()

    def driver_close(self) -> None:
        self.record("driver_close")
        self.cql = None
        if self.driver_close_error is not None:
            raise self.driver_close_error

    async def check_all_errors(self, all_errors: bool = False) -> dict[ServerInfo, dict[str, list[str] | str]]:
        self.record(f"check_all_errors(all_errors={all_errors})")
        return self.found_errors

    async def drain_operations(self) -> str:
        self.record("drain_operations")
        return self.leak

    async def seastar_io(self) -> dict[str, int]:
        return {"io_queue_total_operations": len(self.servers)}

    async def stop(self) -> None:
        self.record("stopped")

    async def recycle(self) -> None:
        self.record("recycled")

    def __str__(self) -> str:
        return self.name


class StandInServer:
    """Stands in for a running ScyllaServer: a real log file, with the real savepoint and marker, and the attributes a cluster reads."""

    take_log_savepoint = ScyllaServer.take_log_savepoint
    write_log_marker = ScyllaServer.write_log_marker

    def __init__(self, server_id: int, log_filename: pathlib.Path) -> None:
        self.server_id = ServerNum(server_id)
        self.ip_addr = self.rpc_address = IPAddress(f"127.0.0.{server_id}")
        self.workdir = log_filename.with_suffix("")
        self.log_filename = log_filename
        self.log_file = log_filename.open("wb")
        self.log_savepoint = 0
        self.maintenance_socket_dir = SimpleNamespace(cleanup=lambda: None)
        self.cmd = SimpleNamespace(pid=1000 + server_id, returncode=None)
        self.io = 0  # the value of each of its IO counters

    def log(self, *lines: str) -> None:
        self.log_file.write("".join(f"{line}\n" for line in lines).encode())
        self.log_file.flush()

    def server_info(self) -> ServerInfo:
        return ServerInfo(self.server_id, self.ip_addr, self.rpc_address, "dc1", "rack1", self.cmd.pid)

    async def stop(self) -> None:
        pass
