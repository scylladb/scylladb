#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import copy
import datetime
import enum
import functools
import itertools
import json
import logging
import os.path
from pathlib import Path
import re
import select
import shutil
import socket
import socketserver
import ssl
import subprocess
import tempfile
import threading
import time
import types
import uuid
from collections import namedtuple
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, override

import pytest
from cassandra import AlreadyExists, AuthenticationFailed, ConsistencyLevel, InvalidRequest, Unauthorized, Unavailable, WriteFailure
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import NoHostAvailable, Session, EXEC_PROFILE_DEFAULT
from cassandra.protocol import ServerError
from cassandra.connection import UnixSocketEndPoint
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra.query import BatchStatement, BatchType, SimpleStatement, named_tuple_factory
from botocore.exceptions import ClientError

from test.cluster.dtest.dtest_class import create_ks, wait_for
from test.cluster.dtest.tools.assertions import assert_invalid
from test.cluster.dtest.tools.data import rows_to_list, run_in_parallel

from test.cluster.test_alternator import alternator_config, get_alternator, get_secret_key, unique_table_name
from test.pylib.driver_utils import safe_driver_shutdown
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import read_barrier
from test.pylib.skip_types import skip_env
from test.pylib.util import wait_for as wait_for_async
from test.pylib.scylla_server import ScyllaVersionDescription

logger = logging.getLogger(__name__)

# Stable socket path for syslog backends, shared across tests to enable server reuse.
syslog_socket_path = tempfile.mktemp(prefix="/tmp/scylla-audit-", suffix=".socket")

# Keys that can be updated via SIGHUP (live-updatable).
LIVE_AUDIT_KEYS = {"audit_categories", "audit_keyspaces", "audit_tables", "audit_rules"}
# Auth config applied when user/password are requested.
AUTH_CONFIG = {
    "authenticator": "org.apache.cassandra.auth.PasswordAuthenticator",
    "authorizer": "org.apache.cassandra.auth.CassandraAuthorizer",
}


class AuditRowMustNotExistError(Exception):
    pass


class AuditTester:
    audit_default_settings = {"audit": "table", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks"}

    def __init__(self, manager: ScyllaClusterManager, rules_mode: bool = False):
        self.manager = manager
        self._prev_config_keys: set[str] = set()
        # When True, legacy audit_categories/keyspaces/tables config is
        # translated into an equivalent audit_rules entry so the same auditing
        # intent is exercised through the granular rules path.
        self.rules_mode = rules_mode

    def _legacy_config_as_rules(self, target_config: dict[str, Any]) -> dict[str, Any]:
        """Translate legacy audit_categories/keyspaces/tables into an equivalent
        single audit_rules entry, routed to the globally enabled sinks. The
        legacy filters are cleared so only the rule drives auditing.

        audit_rules is set as a native list (not a JSON string): the server
        config path serializes it to YAML, matching how the dedicated
        audit_rules tests pass it.
        """
        cfg = dict(target_config)
        sinks = [s.strip() for s in (cfg.get("audit") or "").split(",") if s.strip() and s.strip() != "none"]
        categories = [c.strip() for c in cfg.get("audit_categories", "").split(",") if c.strip()]
        patterns = [f"{ks.strip()}.*" for ks in cfg.get("audit_keyspaces", "").split(",") if ks.strip()]
        patterns += [t.strip() for t in cfg.get("audit_tables", "").split(",") if t.strip()]
        for key in ("audit_categories", "audit_keyspaces", "audit_tables"):
            cfg[key] = ""
        if sinks and categories:
            cfg["audit_rules"] = [{
                "sinks": sinks,
                "categories": categories,
                "qualified_table_names": patterns,
                "roles": ["*"],
            }]
        else:
            cfg["audit_rules"] = []
        return cfg

    def _build_server_config(self, target_config: dict[str, str],
                             enable_compact_storage: bool,
                             user: str | None) -> dict[str, Any]:
        """Build the full server config dict from audit settings, auth, and flags."""
        cfg: dict[str, Any] = dict(target_config)
        cfg["enable_create_table_with_compact_storage"] = enable_compact_storage
        if user:
            cfg.update(AUTH_CONFIG)
        return cfg

    async def _check_restart_needed(self, current: dict[str, str],
                                    target_config: dict[str, str],
                                    absent_keys: set[str],
                                    user: str | None) -> bool:
        """Decide whether a running server must be restarted.

        A restart is needed when any config key outside live-updatable
        audit config changed, or when auth config changed.
        """
        # Any config key that isn't live-updatable audit config must match; otherwise restart.
        restart = False
        for k, v in target_config.items():
            if k in LIVE_AUDIT_KEYS:
                continue
            if str(current.get(k, "")) != str(v):
                restart = True
                break

        # A previously set key outside live-updatable audit config must be removed when absent.
        if not restart:
            restart = any(k in current for k in absent_keys - LIVE_AUDIT_KEYS)

        # Auth config changes also require a restart.
        has_auth = any(str(current.get(k, "")) == str(v) for k, v in AUTH_CONFIG.items())
        if user:
            restart = restart or any(
                str(current.get(k, "")) != str(v)
                for k, v in AUTH_CONFIG.items()
            )
        elif has_auth:
            restart = True

        return restart

    async def _apply_config_to_running_servers(self, servers, target_config: dict[str, str],
                                               absent_keys: set[str],
                                               enable_compact_storage: bool,
                                               user: str | None,
                                               auth_provider) -> None:
        """Reconfigure a running server, restarting only if necessary."""
        for srv in servers:
            current = await self.manager.server_get_config(srv.server_id)

            needs_restart = await self._check_restart_needed(current, target_config, absent_keys, user)

            # Transitioning from auth to no-auth: remove auth keys before restart.
            has_auth = any(str(current.get(k, "")) == str(v) for k, v in AUTH_CONFIG.items())
            if not user and has_auth:
                for k in AUTH_CONFIG:
                    await self.manager.server_remove_config_option(srv.server_id, k)

            if needs_restart:
                # Remove absent keys so the server reverts to compiled-in defaults.
                for k in absent_keys:
                    await self.manager.server_remove_config_option(srv.server_id, k)
                await self.manager.server_stop_gracefully(srv.server_id)
                full_cfg = self._build_server_config(target_config, enable_compact_storage, user)
                await self.manager.server_update_config(srv.server_id, config_options=full_cfg)
                await self.manager.server_start(srv.server_id)
                await self.manager.driver_connect(auth_provider=auth_provider)
                await self.manager.get_ready_cql([srv])
            else:
                # Server stays up — only push live-updatable keys.
                live_cfg = {k: v for k, v in target_config.items() if k in LIVE_AUDIT_KEYS}
                live_cfg["enable_create_table_with_compact_storage"] = enable_compact_storage
                log_file = await self.manager.server_open_log(srv.server_id)
                # Each remove/update sends a SIGHUP.  Wait for each one's
                # "completed re-reading configuration file" before the next
                # so we never match a stale message.
                for k in absent_keys:
                    from_mark = await log_file.mark()
                    await self.manager.server_remove_config_option(srv.server_id, k)
                    await log_file.wait_for(r"completed re-reading configuration file", from_mark=from_mark, timeout=60)
                from_mark = await log_file.mark()
                await self.manager.server_update_config(srv.server_id, config_options=live_cfg)
                await log_file.wait_for(r"completed re-reading configuration file", from_mark=from_mark, timeout=60)

    async def _start_fresh_servers(self, target_config: dict[str, str],
                                   enable_compact_storage: bool,
                                   rf: int,
                                   user: str | None,
                                   auth_provider,
                                   property_file: list[dict[str, str]] | None = None,
                                   cmdline: list[str] | None = None) -> list[str]:
        """Add and start a brand new server with the given config.

        When the cluster already contains stopped servers, their stale seed
        IPs would poison newly added servers.  Detect this automatically and
        bootstrap the first server with an explicit self-seed.
        """
        audit_cmdline = ['--logger-log-level', 'audit=debug']
        if cmdline:
            audit_cmdline.extend(cmdline)
        cmdline = audit_cmdline

        cfg = self._build_server_config(target_config, enable_compact_storage, user)
        connect_opts: dict[str, Any] = {}
        if auth_provider:
            connect_opts["auth_provider"] = auth_provider
        if property_file is None:
            property_file = [{"dc": "dc1", "rack": f"rack{i + 1}"} for i in range(rf)]

        has_stopped_servers = len(await self.manager.all_servers()) > len(await self.manager.running_servers())
        if has_stopped_servers:
            # Add the first server without starting to learn its IP.
            first = await self.manager.server_add(
                config=cfg, property_file=property_file[0],
                cmdline=cmdline, start=False, connect_driver=False)
            # Start it with an explicit self-seed so it doesn't try the dead IP.
            # Defer the driver connection so it can be made with auth below.
            await self.manager.server_start(first.server_id, seeds=[first.ip_addr],
                                            connect_driver=False)
            server_infos = [first]
            if len(property_file) > 1:
                rest = await self.manager.servers_add(
                    servers_num=len(property_file) - 1, config=cfg,
                    property_file=property_file[1:],
                    cmdline=cmdline,
                    driver_connect_opts=connect_opts)
                server_infos.extend(rest)
            await self.manager.driver_connect(**connect_opts)
        else:
            server_infos = await self.manager.servers_add(
                servers_num=len(property_file), config=cfg,
                property_file=property_file,
                cmdline=cmdline,
                driver_connect_opts=connect_opts,
            )
        return [s.ip_addr for s in server_infos]

    async def prepare_audit_server(self, helper: AuditBackend,
                                   audit_settings: dict[str, str] = audit_default_settings,
                                   enable_compact_storage: bool = False,
                                   rf: int = 1,
                                   user: str | None = None,
                                   password: str | None = None,
                                   property_file: list[dict[str, str]] | None = None,
                                   cmdline: list[str] | None = None) -> list[str]:
        """Ensure a server is running with the correct audit config.

        Starts a new server if none exists, restarts if non-live config
        changed, or live-updates the running server. Clears audit logs.

        Returns:
            List of server IP addresses.
        """
        target_config = helper.update_audit_settings(audit_settings)
        if self.rules_mode:
            target_config = self._legacy_config_as_rules(target_config)
        absent_keys = self._prev_config_keys - target_config.keys()
        auth_provider = PlainTextAuthProvider(username=user, password=password or "") if user else None
        expected_servers = len(property_file) if property_file else rf

        servers = await self.manager.running_servers()
        if servers and len(servers) != expected_servers:
            self.manager.driver_close()
            for srv in servers:
                await self.manager.server_stop_gracefully(srv.server_id)
            servers = None

        if servers:
            server_ips = [srv.ip_addr for srv in servers]
            await self._apply_config_to_running_servers(
                servers, target_config, absent_keys, enable_compact_storage, user, auth_provider)
        else:
            server_ips = await self._start_fresh_servers(
                target_config, enable_compact_storage, rf, user, auth_provider,
                property_file=property_file, cmdline=cmdline)

        self._prev_config_keys = set(target_config.keys())

        current_servers = await self.manager.running_servers()
        cql, _ = await self.manager.get_ready_cql(current_servers)
        cql.get_execution_profile(EXEC_PROFILE_DEFAULT).consistency_level = ConsistencyLevel.ONE
        audit_mode = target_config.get("audit") or ""
        if "table" not in audit_mode:
            cql.execute("DROP KEYSPACE IF EXISTS audit")

        return server_ips

    async def prepare(self, helper: AuditBackend | None = None,
                      audit_settings: dict[str, str] = audit_default_settings,
                      create_keyspace: bool = True, rf: int = 1,
                      enable_compact_storage: bool = False,
                      user: str | None = None, password: str | None = None,
                      property_file: list[dict[str, str]] | None = None,
                      cmdline: list[str] | None = None) -> Session:
        """Prepare a server with the given audit config and return a CQL session.

        Ensures the server is running with the correct audit configuration,
        sets self.helper and self.server_addresses, optionally creates the
        test keyspace, and returns the CQL session.
        """
        self.helper = helper or AuditBackendTable()
        self.server_addresses = await self.prepare_audit_server(
            self.helper, audit_settings,
            enable_compact_storage=enable_compact_storage,
            rf=rf,
            user=user, password=password,
            property_file=property_file,
            cmdline=cmdline)
        session = self.manager.get_cql()
        session.execute("DROP KEYSPACE IF EXISTS ks")
        if create_keyspace:
            create_ks(session, "ks", rf)
        self.helper.clear_audit_logs(session)
        return session


@dataclass(eq=True, order=True)
class AuditEntry:
    category: str
    cl: str
    error: bool
    ks: str
    statement: str
    table: str
    user: str
    source: str = "127.0.0.1"


class AuditBackend:
    def __init__(self, socket_path: str | None = None) -> None:
        super().__init__()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def audit_mode(self) -> str:
        raise NotImplementedError

    def clear_audit_logs(self, session: Session | None = None) -> None:
        pass

    def update_audit_settings(self, audit_settings, modifiers=None):
        raise NotImplementedError

    def get_audit_log_dict(self, session, consistency_level):
        raise NotImplementedError


class AuditBackendTable(AuditBackend):
    AUDIT_LOG_QUERY = "SELECT * FROM audit.audit_log"

    audit_default_settings = {"audit": "table", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks"}

    def __init__(self, socket_path: str | None = None):
        super().__init__(socket_path=socket_path)

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    @override
    def audit_mode(self) -> str:
        return "table"

    @override
    def clear_audit_logs(self, session: Session | None = None) -> None:
        if session is None:
            return
        try:
            session.execute("TRUNCATE audit.audit_log")
        except InvalidRequest:
            pass  # audit keyspace may not exist yet

    def update_audit_settings(self, audit_settings, modifiers=None):
        if modifiers is None:
            modifiers = {}
        new_audit_settings = copy.deepcopy(audit_settings or self.audit_default_settings)
        for key in modifiers:
            new_audit_settings[key] = modifiers[key]
        return new_audit_settings

    @override
    def get_audit_log_dict(self, session, consistency_level):
        """_summary_
        returns a dictionary mapping audit mode name to a sorted list of audit log,
        the logs are sorted by the event times (time-uuid) with the node as tie breaker.
        """
        # We would like to have named tuples as results so we can verify the
        # order in which the fields are returned as the tests make assumptions about this.
        assert session.row_factory == named_tuple_factory
        res = session.execute(SimpleStatement(self.AUDIT_LOG_QUERY, consistency_level=consistency_level))
        res_list = list(res)
        res_list.sort(key=lambda row: (row.event_time.time, row.node))
        return { self.audit_mode(): res_list }


class UnixSockerListener:
    class UnixDatagramHandler(socketserver.BaseRequestHandler):

        def handle(self):
            with self.server.parent_instance.condition:
                data = self.request[0].decode("utf-8").strip()
                if data.startswith(self.server.parent_instance.notification_msg):
                    received_id = int(data[len(self.server.parent_instance.notification_msg):])
                    self.server.parent_instance.notification_id = received_id
                    self.server.parent_instance.condition.notify_all()
                elif data != "Initializing syslog audit backend.":
                    self.server.parent_instance.lines.append(data)

    class UnixDatagramServer(socketserver.UnixDatagramServer):
        def __init__(self, socket_path, handler, parent_instance, lock):
            self.parent_instance = parent_instance
            self.mutex = lock
            super().__init__(socket_path, handler)

    def __init__(self, socket_path):
        self.socket_path = socket_path
        self.lines = []
        self.server = self.UnixDatagramServer(socket_path, self.UnixDatagramHandler, self, threading.Lock())
        self.server.server_activate()

        self.notification_msg = "Notifying syslog server with id: "
        self.notification_id = 0
        self.condition = threading.Condition(self.server.mutex)

        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()

        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)

    def wait_for_newer_notification_id(self):
        with self.condition:
            expected_id = self.notification_id + 1
            self.sock.sendto(bytes(self.notification_msg + str(expected_id), 'utf-8'), self.socket_path)
            self.condition.wait_for(lambda: self.notification_id == expected_id)

    def get_lines(self):
        # Make sure all in-progress handle() calls are finished
        self.wait_for_newer_notification_id()
        return copy.deepcopy(self.lines)

    def shutdown(self):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()
        self.sock.close()


# Stopping a listener takes up to its 0.5 s poll interval, so each socket path keeps one listener for the whole module.
syslog_listeners: dict[str, UnixSockerListener] = {}


@pytest.fixture(scope="module", autouse=True)
def stop_syslog_listeners():
    global rfc5424_listener, rfc5424_tls_listener
    yield
    for socket_path, listener in syslog_listeners.items():
        listener.shutdown()
        if os.path.exists(socket_path):
            os.remove(socket_path)
    syslog_listeners.clear()
    if rfc5424_listener:
        rfc5424_listener.shutdown()
        rfc5424_listener = None
    if rfc5424_tls_listener:
        rfc5424_tls_listener.shutdown()
        rfc5424_tls_listener = None
        shutil.rmtree(rfc5424_tls_certificates)


class AuditBackendSyslog(AuditBackend):
    audit_default_settings = {"audit": "syslog", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks"}

    def __init__(self, socket_path: str | None = None):
        super().__init__(socket_path=socket_path)
        self.socket_path = socket_path or tempfile.mktemp(prefix="/tmp/scylla-audit-", suffix=".socket")
        if self.socket_path not in syslog_listeners:
            syslog_listeners[self.socket_path] = UnixSockerListener(self.socket_path)
        self.unix_socket_listener = syslog_listeners[self.socket_path]
        self.named_tuple_factory = namedtuple("Row", ["date", "node", "event_time", "category", "consistency", "error", "keyspace_name", "operation", "source", "table_name", "username"])

    def __enter__(self):
        return self

    @override
    def audit_mode(self) -> str:
        return "syslog"

    @override
    def clear_audit_logs(self, session: Session | None = None) -> None:
        self.unix_socket_listener.get_lines()
        self.unix_socket_listener.lines.clear()

    def update_audit_settings(self, audit_settings, modifiers=None):
        if modifiers is None:
            modifiers = {}
        new_audit_settings = copy.deepcopy(audit_settings or self.audit_default_settings)
        # This is a hack. The test framework uses "table" as "not none".
        # Appropriate audit mode should be passed from the test itself, and not set here.
        # This converts "table" to its own audit mode, or keeps "none" as is.
        if "audit" in new_audit_settings and new_audit_settings["audit"] == "table":
            new_audit_settings["audit"] = self.audit_mode()
        new_audit_settings["audit_unix_socket_path"] = self.socket_path
        for key in modifiers:
            new_audit_settings[key] = modifiers[key]
        return new_audit_settings

    @override
    def get_audit_log_dict(self, session, consistency_level):
        """_summary_
        returns a dictionary mapping audit mode name to a sorted list of audit log,
        the logs are sorted by the event times (time-uuid) with the node as tie breaker.
        """
        lines = self.unix_socket_listener.get_lines()
        entries = []
        for idx, line in enumerate(lines):
            entries.append(self.line_to_row(line, idx))
        return { self.audit_mode(): entries }

    @staticmethod
    def _parse_address(addr_port):
        """Extract IP from 'ip:port' (IPv4) or '[ip]:port' (IPv6)."""
        if addr_port.startswith("["):
            return addr_port[1:addr_port.index("]")]
        return addr_port.split(":")[0]

    def line_to_row(self, line, idx):
        metadata, data = line.split(": ", 1)
        data = "".join(data.splitlines()) # Remove newlines
        fields = ["node", "category", "cl", "error", "keyspace", "query", "client_ip", "table", "username"]
        regexp = ", ".join(f"{field}=\"(?P<{field}>.*)\"" for field in fields)
        match = re.match(regexp, data)

        # Arbitrary date because we don't really check the field. We just need to fill it with something
        # and make sure it doesn't change during the test (e.g. when the test is running at 23:59:59)
        date = datetime.datetime(2000, 1, 1, 0, 0)

        node = self._parse_address(match.group("node"))
        statement = match.group("query").replace("\\", "")
        source = self._parse_address(match.group("client_ip"))
        event_time = uuid.UUID(int=idx)
        t = self.named_tuple_factory(date, node, event_time, match.group("category"), match.group("cl"), match.group("error") == "true", match.group("keyspace"), statement, source, match.group("table"), match.group("username"))
        return t


class Rfc5424Listener:
    """A syslog server on 127.0.0.1 that collects the messages of every connection, which are lines, or over TLS
    are preceded by their length."""

    def __init__(self, bound: socket.socket | None = None, tls: ssl.SSLContext | None = None):
        """Listen on a new port, or on the port that `bound` holds, and take TLS connections with `tls`."""
        if bound:
            bound.listen()
            self.listener = bound
        else:
            self.listener = socket.create_server(("127.0.0.1", 0))
        self.listener.setblocking(False)
        self.address = f"127.0.0.1:{self.listener.getsockname()[1]}"
        self.tls = tls
        self.lock = threading.Lock()
        self.lines: list[str] = []
        self.unterminated: dict[socket.socket, bytes] = {}
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _poll(self) -> bool:
        """Accept new connections and read everything the connections have sent, and return whether anything arrived.
        The caller holds the lock."""
        received = False
        while True:
            try:
                connection, _ = self.listener.accept()
            except BlockingIOError:
                break
            connection.setblocking(False)
            if self.tls:
                connection = self.tls.wrap_socket(connection, server_side=True, do_handshake_on_connect=False)
            self.unterminated[connection] = b""
        for connection in list(self.unterminated):
            while True:
                try:
                    data = connection.recv(1 << 16)
                except (BlockingIOError, ssl.SSLWantReadError, ssl.SSLWantWriteError):
                    break
                except (ConnectionError, ssl.SSLError):
                    data = b""
                if not data:
                    del self.unterminated[connection]
                    connection.close()
                    break
                received = True
                self.unterminated[connection] += data
                self.lines.extend(message.decode() for message in self._take_messages(connection))
        return received

    def _take_messages(self, connection: socket.socket) -> list[bytes]:
        """Remove the whole messages from what `connection` has sent, and return them."""
        data = self.unterminated[connection]
        messages = []
        if self.tls:
            while (space := data.find(b" ")) != -1:
                length = int(data[:space])
                start = space + 1
                if len(data) - start < length:
                    break
                messages.append(data[start:start + length])
                data = data[start + length:]
        else:
            *messages, data = data.split(b"\n")
        self.unterminated[connection] = data
        return messages

    def _serve(self) -> None:
        while not self.stopping.is_set():
            poller = select.poll()
            with self.lock:
                for sock in [self.listener, *self.unterminated]:
                    poller.register(sock, select.POLLIN)
            # A socket that get_lines() closes meanwhile drops out of the next wait, at most 100 ms later.
            poller.poll(100)
            with self.lock:
                self._poll()

    def _drain(self) -> None:
        """Read until nothing has arrived for 50 ms and no connection holds part of a message,
        for at most 10 seconds. The caller holds the lock."""
        deadline = time.monotonic() + 10
        quiet_since = time.monotonic()
        while time.monotonic() < deadline:
            if self._poll():
                quiet_since = time.monotonic()
            elif not any(self.unterminated.values()) and time.monotonic() - quiet_since >= 0.05:
                return
            time.sleep(0.01)

    def get_lines(self) -> list[str]:
        """Return the messages received so far.

        A node's audit write ends once the kernel has the record. On the loopback interface
        the record arrives here at once, or under load a few milliseconds later.
        """
        with self.lock:
            self._drain()
            return list(self.lines)

    def clear(self) -> None:
        with self.lock:
            self._drain()
            self.lines.clear()

    def shutdown(self) -> None:
        self.stopping.set()
        self.thread.join()
        for connection in self.unterminated:
            connection.close()
        self.listener.close()


# One listener for the whole module, so that its address in the config stays the same and a test can reuse a running node.
rfc5424_listener: Rfc5424Listener | None = None

rfc5424_audit_field_value = r'(?:[^"\\]|\\.)*'
rfc5424_audit_record = re.compile(r"<13>1 \d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z \S+ scylla-audit - - - " + ", ".join(
    f'{field}="(?P<{field}>{rfc5424_audit_field_value})"'
    for field in ["node", "category", "cl", "error", "keyspace", "query", "client_ip", "table", "username"]))


class AuditBackendRfc5424(AuditBackend):
    """The rfc5424 backend, which sends RFC 5424 syslog messages over TCP."""
    audit_default_settings = {"audit": "rfc5424", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks"}

    def __init__(self, socket_path: str | None = None):
        super().__init__(socket_path=socket_path)
        self.listener = self._shared_listener()
        self.named_tuple_factory = namedtuple("Row", ["date", "node", "event_time", "category", "consistency", "error", "keyspace_name", "operation", "source", "table_name", "username"])

    @staticmethod
    def _shared_listener() -> Rfc5424Listener:
        global rfc5424_listener
        if rfc5424_listener is None:
            rfc5424_listener = Rfc5424Listener()
        return rfc5424_listener

    @override
    def audit_mode(self) -> str:
        return "rfc5424"

    @override
    def clear_audit_logs(self, session: Session | None = None) -> None:
        self.listener.clear()

    def update_audit_settings(self, audit_settings, modifiers=None):
        new_audit_settings = copy.deepcopy(audit_settings or self.audit_default_settings)
        # The shared tests use "table" for any enabled sink.
        if new_audit_settings.get("audit") == "table":
            new_audit_settings["audit"] = self.audit_mode()
        new_audit_settings["audit_rfc5424_address"] = self.listener.address
        new_audit_settings.update(self._encryption_settings())
        new_audit_settings.update(modifiers or {})
        return new_audit_settings

    def _encryption_settings(self) -> dict[str, Any]:
        return {}

    @override
    def get_audit_log_dict(self, session, consistency_level):
        lines = self.listener.get_lines()
        return {self.audit_mode(): [self._row(line, idx) for idx, line in enumerate(lines)]}

    @staticmethod
    def _unescape(value: str) -> str:
        """Undo the node's escaping, where \\xNN is a byte and \\uNNNN a code point."""
        def unescaped(escape: re.Match) -> bytes:
            if escape[1].startswith(b"x"):
                return bytes([int(escape[1][1:], 16)])
            if escape[1].startswith(b"u"):
                return chr(int(escape[1][1:], 16)).encode()
            return {b"n": b"\n", b"r": b"\r", b"t": b"\t"}.get(escape[1], escape[1])
        return re.sub(rb"\\(x[0-9a-f]{2}|u[0-9a-f]{4}|.)", unescaped, value.encode()).decode(errors="surrogateescape")

    def _row(self, line: str, idx: int):
        record = rfc5424_audit_record.fullmatch(line)
        assert record
        fields = {name: self._unescape(value) for name, value in record.groupdict().items()}
        # Arbitrary date because we don't really check the field.
        return self.named_tuple_factory(
            datetime.datetime(2000, 1, 1, 0, 0), AuditBackendSyslog._parse_address(fields["node"]), uuid.UUID(int=idx),
            fields["category"], fields["cl"], fields["error"] == "true", fields["keyspace"], fields["query"],
            AuditBackendSyslog._parse_address(fields["client_ip"]), fields["table"], fields["username"])


# Certificates and a TLS server for the whole module, like rfc5424_listener.
rfc5424_tls_certificates: str | None = None
rfc5424_tls_listener: Rfc5424Listener | None = None


def make_tls_certificates(directory: str) -> None:
    """Make ca.pem, and server.pem for 127.0.0.1 and client.pem, each with its .key, signed by ca.pem."""
    def make(name: str, subject: str, *extensions: str) -> None:
        args = ["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "1",
                "-subj", subject, "-keyout", f"{directory}/{name}.key", "-out", f"{directory}/{name}.pem"]
        for extension in extensions:
            args += ["-addext", extension]
        if name != "ca":
            args += ["-addext", "basicConstraints=critical,CA:FALSE", "-CA", f"{directory}/ca.pem", "-CAkey", f"{directory}/ca.key"]
        subprocess.run(args, check=True, capture_output=True)
    make("ca", "/CN=audit test CA")
    make("server", "/CN=localhost", "subjectAltName=IP:127.0.0.1")
    make("client", "/CN=audit test client")


class AuditBackendRfc5424MutualTls(AuditBackendRfc5424):
    """The rfc5424 backend over TLS, to a server that requires a client certificate."""

    @override
    @staticmethod
    def _shared_listener() -> Rfc5424Listener:
        global rfc5424_tls_certificates, rfc5424_tls_listener
        if rfc5424_tls_listener is None:
            rfc5424_tls_certificates = tempfile.mkdtemp()
            make_tls_certificates(rfc5424_tls_certificates)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(f"{rfc5424_tls_certificates}/server.pem", f"{rfc5424_tls_certificates}/server.key")
            context.load_verify_locations(f"{rfc5424_tls_certificates}/ca.pem")
            context.verify_mode = ssl.CERT_REQUIRED
            rfc5424_tls_listener = Rfc5424Listener(tls=context)
        return rfc5424_tls_listener

    @override
    def _encryption_settings(self) -> dict[str, Any]:
        return {"audit_rfc5424_encryption_options": {
            "enabled": "true",
            "truststore": f"{rfc5424_tls_certificates}/ca.pem",
            "certificate": f"{rfc5424_tls_certificates}/client.pem",
            "keyfile": f"{rfc5424_tls_certificates}/client.key",
        }}


class AuditBackendComposite(AuditBackend):
    """Combines a backend of each of `backend_classes`, which by default cover every sink."""

    backends: list[AuditBackend]

    def __init__(self, socket_path: str | None = None,
                 backend_classes: tuple[type[AuditBackend], ...] = (AuditBackendTable, AuditBackendSyslog, AuditBackendRfc5424)):
        super().__init__(socket_path=socket_path)
        self.backends = [backend_class(socket_path=socket_path) for backend_class in backend_classes]
        self.audit_default_settings = {"audit": self.audit_mode(), "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks"}

    def __exit__(self, exc_type, exc_val, exc_tb):
        for backend in reversed(self.backends):
            try:
                backend.__exit__(exc_type, exc_val, exc_tb)
            except Exception as e:
                logger.error(f"Error while exiting backend: {e}")

    @override
    def audit_mode(self) -> str:
        return ",".join([backend.audit_mode() for backend in self.backends])

    @override
    def clear_audit_logs(self, session: Session | None = None) -> None:
        for backend in self.backends:
            backend.clear_audit_logs(session)

    def update_audit_settings(self, audit_settings, modifiers=None):
        if modifiers is None:
            modifiers = {}
        new_audit_settings = copy.deepcopy(audit_settings or self.audit_default_settings)
        # This is a hack. The test framework uses "table" as "not none".
        # The syslog or rfc5424 backend may change "table" to its own mode before this is called.
        # Appropriate audit mode should be passed from the test itself, and not set here.
        # This converts "table", "syslog" or "rfc5424" to its own audit mode, or keeps "none" as is.
        for backend in self.backends:
            new_audit_settings = backend.update_audit_settings(new_audit_settings)
        if "audit" in new_audit_settings and new_audit_settings["audit"] in ("table", "syslog", "rfc5424"):
            new_audit_settings["audit"] = self.audit_mode()
        for key in modifiers:
            new_audit_settings[key] = modifiers[key]
        return new_audit_settings

    @override
    def get_audit_log_dict(self, session, consistency_level):
        """_summary_
        returns a dictionary mapping audit mode name to a sorted list of audit log,
        the logs are sorted by the event times (time-uuid) with the node as tie breaker.
        """
        rows_dict = dict[str, list[AuditEntry]]()
        for backend in self.backends:
            backend_rows_dict = backend.get_audit_log_dict(session, consistency_level)
            for mode, backend_rows in backend_rows_dict.items():
                assert mode not in rows_dict
                rows_dict[mode] = backend_rows
        return rows_dict


class CQLAuditTester(AuditTester):
    """
    Make sure CQL statements are audited
    """

    AUDIT_LOG_QUERY = "SELECT * FROM audit.audit_log"

    def __init__(self, manager: ScyllaClusterManager, helper: AuditBackend | None = None, rules_mode: bool = False):
        super().__init__(manager, rules_mode=rules_mode)
        self.server_addresses: list[str] = []
        self.helper: AuditBackend | None = helper

    def deduplicate_audit_entries(self, entries_dict):
        """
        Returns a dictionary mapping audit mode name to a list of audit entries with duplicate entries removed.
        """
        deduplicated_entries_dict = dict[str, list[AuditEntry]]()

        for mode, entries in entries_dict.items():
            unique = set()
            deduplicated_entries = list[AuditEntry]()
            for entry in entries:
                fields_subset = (entry.node, entry.category, entry.consistency, entry.error, entry.keyspace_name, entry.operation, entry.source, entry.table_name, entry.username)

                if fields_subset in unique:
                    continue

                unique.add(fields_subset)
                deduplicated_entries.append(entry)
            deduplicated_entries_dict[mode] = deduplicated_entries

        return deduplicated_entries_dict

    def get_audit_log_dict(self, session):
        """Returns a dictionary mapping audit mode name to a sorted list of audit log.

        The logs are sorted by the event times (time-uuid) with the node as tie breaker.
        """
        consistency_level = ConsistencyLevel.QUORUM if len(self.server_addresses) > 1 else ConsistencyLevel.ONE
        log_dict = self.helper.get_audit_log_dict(session, consistency_level)
        logger.debug(f"get_audit_log_dict: {log_dict}")
        return log_dict

    # This assert is added just in order to still fail the test if the order of columns is changed, this is an implied assumption
    def assert_audit_row_fields(self, row):
        expected_fields = ["date", "node", "event_time", "category", "consistency", "error", "keyspace_name", "operation", "source", "table_name", "username"]
        assert list(row._fields) == expected_fields

    def assert_audit_row_eq(  # noqa: PLR0913
        self,
        row,
        category,
        statement,
        table="",
        ks="ks",
        user="anonymous",
        cl="ONE",
        error=False,
        source="127.0.0.1",
    ):
        self.assert_audit_row_fields(row)
        assert row.node in self.server_addresses
        assert row.category == category
        assert row.consistency == cl
        assert row.error == error
        assert row.keyspace_name == ks
        assert row.operation == statement
        assert row.source == source
        assert row.table_name == table
        assert row.username == user

    def get_audit_entries_count_dict(self, session) -> dict[str, int]:
        """_summary_
        returns a dictionary mapping audit mode name to the count of audit log entries for that mode.
        """
        reg_dict = self.get_audit_log_dict(session)
        reg_dict = self.filter_out_noise(reg_dict, filter_out_all_auth=True, filter_out_use=True)
        for mode, reg_list in reg_dict.items():
            logger.debug(f"Printing audit {mode} content:")
            for row in reg_list:
                logger.debug("  %s", row)
        return { mode: len(reg_list) for mode, reg_list in reg_dict.items() }

    @contextmanager
    def assert_audit_entry_counts_by_mode_were_added(self, session: Session, expected_counts: dict[str, int]):
        counts_before = self.get_audit_entries_count_dict(session)
        yield

        counts_after: dict[str, int] = {}
        def counts_match():
            nonlocal counts_after
            counts_after = self.get_audit_entries_count_dict(session)
            for mode, expected_count in expected_counts.items():
                if counts_after.get(mode, 0) != counts_before.get(mode, 0) + expected_count:
                    return False
            return True

        wait_for(counts_match, timeout=60)

    @staticmethod
    def token_in_range(token, start_token, end_token):
        if end_token < start_token:
            # the case where the end_token circles back to negative values
            # {
            #     "start_token": "9216493101126045011",
            #     "end_token": "-9213846192999778351",
            #         "endpoints": [
            #         "172.19.0.6",
            #         "172.19.0.2",
            #         "172.19.0.3"
            #     ]
            # }
            return token >= start_token or token <= end_token
        else:
            return token >= start_token and token <= end_token

    async def get_partitions_for_token(self, ks, table, token):
        partitions = set()
        for node_ip in self.server_addresses:
            ranges = await self.manager.api.describe_ring(node_ip, ks, table)
            for token_range in ranges:
                start_token = int(token_range["start_token"])
                end_token = int(token_range["end_token"])
                if self.token_in_range(token, start_token, end_token):
                    logger.info(f"Found token {token} in token_range: {token_range}")
                    for e in token_range["endpoints"]:
                        partitions.add(e)
        return partitions

    async def get_audit_partitions_for_operation(self, session, operation):
        """Returns a list of IP addresses for the audit partitions of a given operation."""
        logger.info(f"get_audit_partitions_for_operation: {operation}")
        rows = rows_to_list(session.execute(f"SELECT token(date, node) FROM audit.audit_log WHERE operation = %s ALLOW FILTERING", [operation]))
        if len(rows) == 0:
            return None
        token = rows[0][0]

        partitions = await self.get_partitions_for_token("audit", "audit_log", token)

        assert len(partitions) > 0
        return list(partitions)

    @contextmanager
    def assert_exactly_n_audit_entries_were_added(self, session: Session, expected_entries: int):
        counts_before = self.get_audit_entries_count_dict(session)
        yield

        counts_after: dict[str, int] = {}

        def audit_entry_counts_reached_expected():
            nonlocal counts_after
            counts_after = self.get_audit_entries_count_dict(session)
            assert set(counts_before.keys()) == set(counts_after.keys()), f"audit modes changed (before: {list(counts_before.keys())} after: {list(counts_after.keys())})"
            return all(counts_after[mode] - count_before >= expected_entries for mode, count_before in counts_before.items())

        wait_for(audit_entry_counts_reached_expected, timeout=60)

        assert set(counts_before.keys()) == set(counts_after.keys()), f"audit modes changed (before: {list(counts_before.keys())} after: {list(counts_after.keys())})"
        for mode, count_before in counts_before.items():
            count_after = counts_after[mode]
            assert count_after == count_before + expected_entries, f"Expected {expected_entries} new audit entries, but got {count_after - count_before} new entries"

    @contextmanager
    def assert_no_audit_entries_were_added(self, session):
        counts_before = self.get_audit_entries_count_dict(session)
        yield
        counts_after = self.get_audit_entries_count_dict(session)
        assert set(counts_before.keys()) == set(counts_after.keys()), f"audit modes changed (before: {list(counts_before.keys())} after: {list(counts_after.keys())})"
        for mode, count_before in counts_before.items():
            count_after = counts_after[mode]
            assert count_before == count_after, f"audit entries count changed (before: {count_before} after: {count_after})"

    def execute_and_validate_new_audit_entry(  # noqa: PLR0913
        self,
        session: Session,
        query: Any,
        category: str,
        table: str = "",
        ks: str = "ks",
        cl: str = "ONE",
        user: str = "anonymous",
        bound_values: list[Any] | None = None,
        expected_operation: str | None = None,
        error: bool = False,
        session_for_audit_entry_validation: Session | None = None,
    ):
        """
        Execute a query and validate that an audit entry was added to the audit
        log table.
        """

        # In some cases, provided session does not have access to the audit
        # table. In that case, session_for_audit_entry_validation should be
        # provided.
        if session_for_audit_entry_validation is None:
            session_for_audit_entry_validation = session

        operation = query if expected_operation is None else expected_operation
        expected_entries = [AuditEntry(category, cl, error, ks, operation, table, user)]

        with self.assert_entries_were_added(session_for_audit_entry_validation, expected_entries):
            res = session.execute(query, bound_values)

        return res

    def execute_and_validate_if_category_enabled(  # noqa: PLR0913
        self,
        session: Session,
        query: Any,
        category: str,
        audit_settings: dict[str, str],
        table: str = "",
        ks: str = "ks",
        cl: str = "ONE",
        user: str = "anonymous",
        bound_values: list[Any] | None = None,
        expected_operation: str | None = None,
        session_for_audit_entry_validation: Session | None = None,
    ):
        """
        Execute a query and validate or skip audit entry validation based on
        whether the given category is enabled in audit_settings.
        """

        if session_for_audit_entry_validation is None:
            session_for_audit_entry_validation = session

        audit_categories = [c.strip() for c in audit_settings.get("audit_categories", "").split(",")]
        if category in audit_categories:
            return self.execute_and_validate_new_audit_entry(
                session, query, category,
                table=table, ks=ks, cl=cl, user=user,
                bound_values=bound_values,
                expected_operation=expected_operation,
                session_for_audit_entry_validation=session_for_audit_entry_validation,
            )
        else:
            with self.assert_no_audit_entries_were_added(session_for_audit_entry_validation):
                res = session.execute(query, bound_values)
            return res

    # Filter out queries that can appear in random moments of the tests,
    # such as LOGINs and USE statements.
    def filter_out_noise(self, rows_dict, filter_out_all_auth=False, filter_out_cassandra_auth=False, filter_out_use=False) -> dict[str, list[AuditEntry]]:
        for mode, rows in rows_dict.items():
            if filter_out_all_auth:
                rows = [row for row in rows if row.category != "AUTH"]
            if filter_out_cassandra_auth:
                rows = [row for row in rows if not (row.category == "AUTH" and row.username == "cassandra")]
            if filter_out_use:
                rows = [row for row in rows if "USE " not in row.operation]
            rows_dict[mode] = rows
        return rows_dict

    @contextmanager
    def assert_entries_were_added(self, session: Session, expected_entries: list[AuditEntry], merge_duplicate_rows: bool = True, filter_out_cassandra_auth: bool = False):
        # Get audit entries before executing the query, to later compare with
        # audit entries after executing the query.
        rows_before_dict = self.get_audit_log_dict(session)
        for mode, rows_before in rows_before_dict.items():
            set_of_rows_before = set(rows_before)
            assert len(set_of_rows_before) == len(rows_before), f"audit {mode} contains duplicate rows: {rows_before}"
        yield

        new_rows_dict = dict[str, list[AuditEntry]]()
        def is_number_of_new_rows_correct():
            rows_after_dict = self.get_audit_log_dict(session)
            for mode, rows_after in rows_after_dict.items():
                assert len(set(rows_after)) == len(rows_after), f"audit {mode} contains duplicate rows: {rows_after}"

            nonlocal new_rows_dict
            for mode, rows_after in rows_after_dict.items():
                # Different nodes can have different timestamps.
                # If rows from all the nodes are in one list, we can not be
                # sure that the new rows are the last rows in the list.
                # We need to check the new rows for each node separately.
                after_by_node: dict[str, list[AuditEntry]] = {}
                for row in rows_after:
                    after_by_node.setdefault(row.node, []).append(row)
                before_by_node: dict[str, list[AuditEntry]] = {}
                for row in rows_before_dict[mode]:
                    before_by_node.setdefault(row.node, []).append(row)

                new_rows: list[AuditEntry] = []
                for node, node_after in after_by_node.items():
                    node_before = before_by_node.get(node, [])
                    set_node_diff = set(node_after) - set(node_before)
                    new_rows.extend(set_node_diff)

                new_rows.sort(key=lambda row: (row.event_time.time, row.node))
                new_rows_dict[mode] = new_rows

            if merge_duplicate_rows:
                new_rows_dict = self.deduplicate_audit_entries(new_rows_dict)

            auth_not_expected = (len([entry for entry in expected_entries if entry.category == "AUTH"]) == 0)
            use_not_expected = (len([entry for entry in expected_entries if "USE " in entry.statement]) == 0)

            new_rows_dict = self.filter_out_noise(
                new_rows_dict,
                filter_out_all_auth=auth_not_expected,
                filter_out_cassandra_auth=filter_out_cassandra_auth,
                filter_out_use=use_not_expected
            )

            for new_rows in new_rows_dict.values():
                assert len(new_rows) <= len(expected_entries)
                if len(new_rows) != len(expected_entries):
                    return False

            return True

        wait_for(is_number_of_new_rows_correct, timeout=60)
        for mode, new_rows in new_rows_dict.items():
            sorted_new_rows = sorted(new_rows, key=lambda row: (row.node, row.category, row.consistency, row.error, row.keyspace_name, row.operation, row.source, row.table_name, row.username))
            assert len(sorted_new_rows) == len(expected_entries)
            for row, entry in zip(sorted_new_rows, sorted(expected_entries)):
                self.assert_audit_row_eq(row, entry.category, entry.statement, entry.table, entry.ks, entry.user, entry.cl, entry.error, entry.source)

    async def verify_keyspace(self, audit_settings=None, helper=None):
        """
        CREATE KEYSPACE, USE KEYSPACE, ALTER KEYSPACE, DROP KEYSPACE statements
        """
        session = await self.prepare(create_keyspace=False, audit_settings=audit_settings, helper=helper)

        self.execute_and_validate_new_audit_entry(
            session,
            "CREATE KEYSPACE ks WITH replication = { 'class':'SimpleStrategy', 'replication_factor':1} AND tablets = {'enabled': false} AND DURABLE_WRITES = true",
            category="DDL",
        )
        self.execute_and_validate_new_audit_entry(
            session,
            'USE "ks"',
            category="DML",
        )
        self.execute_and_validate_new_audit_entry(
            session,
            "ALTER KEYSPACE ks WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 1 } AND DURABLE_WRITES = false",
            category="DDL",
        )
        self.execute_and_validate_new_audit_entry(
            session,
            "DROP KEYSPACE ks",
            category="DDL",
        )

        # Test that the audit entries are not added if the keyspace is not
        # specified in the audit_keyspaces setting.
        keyspaces = audit_settings["audit_keyspaces"].split(",") if "audit_keyspaces" in audit_settings else []
        assert "ks2" not in keyspaces
        query_sequence = [
            "CREATE KEYSPACE ks2 WITH replication = { 'class':'SimpleStrategy', 'replication_factor':1} AND tablets = {'enabled': false} AND DURABLE_WRITES = true",
            'USE "ks2"',
            "ALTER KEYSPACE ks2 WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 1 } AND DURABLE_WRITES = false",
            "DROP KEYSPACE ks2",
        ]

        with self.assert_no_audit_entries_were_added(session):
            for query in query_sequence:
                session.execute(query)

    @pytest.mark.parametrize("helper_class", [AuditBackendTable, AuditBackendSyslog, AuditBackendComposite])
    async def _test_using_non_existent_keyspace(self, helper_class):
        """
        Test tha using a non-existent keyspace generates an audit entry with an
        error field set to True.
        """

        with helper_class() as helper:
            session = await self.prepare(create_keyspace=False, helper=helper)

            expected_entry = AuditEntry(category="DML", cl="ONE", error=True, ks="ks",
                                        statement='USE "ks"', table="", user="anonymous")
            with self.assert_entries_were_added(session, [expected_entry]):
                assert_invalid(session, 'USE "ks"', expected=InvalidRequest)  # ks doesn't exist because create_keyspace=False in prepare

    async def verify_table(self, audit_settings=AuditTester.audit_default_settings, helper=None, table_prefix="test", overwrite_audit_tables=False):
        """
        CREATE TABLE, ALTER TABLE, TRUNCATE TABLE, DROP TABLE statements
        """
        first_table = f"{table_prefix}_1_{uuid.uuid4().hex[:4]}"
        second_table = f"{table_prefix}_2_{uuid.uuid4().hex[:4]}"

        if helper is None:
            helper = AuditBackendTable()

        if overwrite_audit_tables:
            audit_settings["audit_tables"] = f"ks.{first_table}, ks.{second_table}"

        session = await self.prepare(audit_settings=audit_settings, helper=helper, enable_compact_storage=True)

        self.execute_and_validate_new_audit_entry(
            session,
            f"CREATE TABLE {first_table} (k int PRIMARY KEY, v1 int)",
            category="DDL",
            table=first_table,
        )
        self.execute_and_validate_new_audit_entry(
            session,
            f"CREATE TABLE {second_table} (k int, c1 int, v1 int, PRIMARY KEY (k, c1)) WITH COMPACT STORAGE",
            category="DDL",
            table=second_table,
        )
        self.execute_and_validate_new_audit_entry(
            session,
            f"ALTER TABLE {first_table} ADD v2 int",
            category="DDL",
            table=first_table,
        )

        for table in [first_table, second_table]:
            for i in range(10):
                if table == first_table:
                    columns = "(k, v1, v2)"
                else:
                    columns = "(k, c1, v1)"

                self.execute_and_validate_if_category_enabled(
                    session,
                    f"INSERT INTO {table} {columns} VALUES ({i}, {i}, {i})",
                    category="DML",
                    audit_settings=audit_settings,
                    table=f"{table}",
                )

            res = self.execute_and_validate_if_category_enabled(
                session,
                f"SELECT * FROM {table}",
                category="QUERY",
                audit_settings=audit_settings,
                table=f"{table}",
            )
            assert sorted(rows_to_list(res)) == [[i, i, i] for i in range(10)], res

            self.execute_and_validate_if_category_enabled(
                session,
                f"TRUNCATE {table}",
                category="DML",
                audit_settings=audit_settings,
                table=f"{table}",
            )

            res = self.execute_and_validate_if_category_enabled(
                session,
                f"SELECT * FROM {table}",
                category="QUERY",
                audit_settings=audit_settings,
                table=f"{table}",
            )
            assert rows_to_list(res) == [], res

            self.execute_and_validate_new_audit_entry(
                session,
                f"DROP TABLE {table}",
                category="DDL",
                table=f"{table}",
            )

            with self.assert_no_audit_entries_were_added(session):
                assert_invalid(session, f"SELECT * FROM {table}", expected=InvalidRequest)

        # Test that the audit entries are not added if the keyspace is not
        # specified in the audit_keyspaces setting.
        keyspaces = audit_settings["audit_keyspaces"].split(",") if "audit_keyspaces" in audit_settings else []
        assert "ks2" not in keyspaces
        query_sequence = [
            "CREATE KEYSPACE ks2 WITH replication = { 'class':'SimpleStrategy', 'replication_factor':1} AND tablets = {'enabled': false} AND DURABLE_WRITES = true",
            f"CREATE TABLE ks2.{first_table} (k int PRIMARY KEY, v1 int)",
            f"ALTER TABLE ks2.{first_table} ADD v2 int",
            f"INSERT INTO ks2.{first_table} (k, v1, v2) VALUES (1, 1, 1)",
            f"SELECT * FROM ks2.{first_table}",
            f"TRUNCATE ks2.{first_table}",
            f"DROP TABLE ks2.{first_table}",
            "DROP KEYSPACE ks2",
        ]

        with self.assert_no_audit_entries_were_added(session):
            for query in query_sequence:
                session.execute(query)

    async def _test_audit_keyspace(self, helper_class):
        with helper_class(socket_path=syslog_socket_path) as helper:
            await self.verify_keyspace(audit_settings=AuditTester.audit_default_settings, helper=helper)

    async def _test_audit_keyspace_extra_parameter(self, helper_class):
        with helper_class(socket_path=syslog_socket_path) as helper:
            await self.verify_keyspace(audit_settings={"audit": "table", "audit_categories": "ADMIN,AUTH,DML,DDL,DCL", "audit_keyspaces": "ks", "extra_parameter": "new"}, helper=helper)

    async def _test_audit_keyspace_many_ks(self, helper_class):
        with helper_class() as helper:
            await self.verify_keyspace(audit_settings={"audit": "table", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "a,b,c,ks"}, helper=helper)

    async def _test_audit_keyspace_table_not_exists(self, helper_class):
        with helper_class() as helper:
            await self.verify_keyspace(audit_settings={"audit": "table", "audit_categories": "DML,DDL", "audit_keyspaces": "ks", "audit_tables": "ks.fake"}, helper=helper)

    async def _test_audit_type_none(self):
        """
        'audit': None
         CREATE KEYSPACE, USE KEYSPACE, ALTER KEYSPACE, DROP KEYSPACE statements
         check audit KS not created
        """

        audit_settings = {"audit": None, "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks"}

        session = await self.prepare(create_keyspace=False, audit_settings=audit_settings)

        session.execute("CREATE KEYSPACE ks WITH replication = { 'class':'SimpleStrategy', 'replication_factor':1} AND tablets = {'enabled': false} AND DURABLE_WRITES = true")

        session.execute("USE ks")

        session.execute("ALTER KEYSPACE ks WITH replication = { 'class' : 'NetworkTopologyStrategy', 'dc1' : 1 } AND DURABLE_WRITES = false")

        session.execute("DROP KEYSPACE ks")
        assert_invalid(session, "use audit;", expected=InvalidRequest)

    async def _test_audit_type_invalid(self):
        """
        'audit': invalid
         check node not started
        """
        audit_settings = {"audit": "invalid", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks"}
        expected_error = r"Startup failed: audit::audit_exception: Bad configuration: invalid 'audit': invalid"

        servers = await self.manager.running_servers()
        if not servers:
            await self.manager.server_add(config=audit_settings, expected_error=expected_error)
        else:
            srv = servers[0]
            await self.manager.server_stop_gracefully(srv.server_id)
            await self.manager.server_update_config(srv.server_id, config_options=audit_settings)
            await self.manager.server_start(srv.server_id, expected_error=expected_error)

    async def _test_composite_audit_type_invalid(self):
        """
        'audit': table,syslog,invalid
         check node not started
        """
        audit_settings = {"audit": "table,syslog,invalid", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks"}
        expected_error = r"Startup failed: audit::audit_exception: Bad configuration: invalid 'audit': invalid"

        servers = await self.manager.running_servers()
        if not servers:
            await self.manager.server_add(config=audit_settings, expected_error=expected_error)
        else:
            srv = servers[0]
            await self.manager.server_stop_gracefully(srv.server_id)
            await self.manager.server_update_config(srv.server_id, config_options=audit_settings)
            await self.manager.server_start(srv.server_id, expected_error=expected_error)

    # TODO: verify that the syslog file doesn't exist
    async def _test_audit_empty_settings(self):
        """
        'audit': none
         check node started, ks audit not created
        """
        session = await self.prepare(create_keyspace=False, audit_settings={"audit": "none"})
        assert_invalid(session, "use audit;", expected=InvalidRequest)

    async def _test_composite_audit_empty_settings(self):
        """
        'audit': table,syslog,none
         check node started, ks audit not created
        """
        session = await self.prepare(create_keyspace=False, audit_settings={"audit": "table,syslog,none"})
        assert_invalid(session, "use audit;", expected=InvalidRequest)

    async def _test_audit_audit_ks(self):
        """
        'audit_keyspaces': 'audit'
        check node started, ks audit created
        """
        audit_settings = {"audit": "table", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "audit"}
        session = await self.prepare(create_keyspace=False, audit_settings=audit_settings)

        self.execute_and_validate_new_audit_entry(session, query=self.AUDIT_LOG_QUERY, category="QUERY", ks="audit", table="audit_log")

    async def _test_audit_categories_invalid(self):
        """
        'audit_categories': invalid
        check node not started
        """
        audit_settings = {"audit": "table", "audit_categories": "INVALID", "audit_keyspaces": "ks"}
        expected_error = r"Startup failed: audit::audit_exception: Bad configuration: invalid 'audit_categories': INVALID"

        servers = await self.manager.running_servers()
        if not servers:
            await self.manager.server_add(config=audit_settings, expected_error=expected_error)
        else:
            srv = servers[0]
            await self.manager.server_stop_gracefully(srv.server_id)
            await self.manager.server_update_config(srv.server_id, config_options=audit_settings)
            await self.manager.server_start(srv.server_id, expected_error=expected_error)

    # compact storage is current required for all tests that call verify_table
    @pytest.mark.cluster_options(enable_create_table_with_compact_storage=True)
    async def _test_audit_table(self):
        await self.verify_table(audit_settings=AuditTester.audit_default_settings, table_prefix="test_audit_table")

    @pytest.mark.cluster_options(enable_create_table_with_compact_storage=True)
    async def _test_audit_table_extra_parameter(self):
        await self.verify_table(audit_settings={"audit": "table", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks", "extra_parameter": "new"}, table_prefix="test_audit_table_extra_parameter")

    @pytest.mark.cluster_options(enable_create_table_with_compact_storage=True)
    async def _test_audit_table_audit_keyspaces_empty(self):
        await self.verify_table(audit_settings={"audit": "table", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL"}, table_prefix="test_audit_table_audit_keyspaces_empty", overwrite_audit_tables=True)

    @pytest.mark.cluster_options(enable_create_table_with_compact_storage=True)
    async def _test_audit_table_no_ks(self):
        await self.verify_table(audit_settings={"audit": "table", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL"}, table_prefix="test_audit_table_no_ks", overwrite_audit_tables=True)

    @pytest.mark.cluster_options(enable_create_table_with_compact_storage=True)
    async def _test_audit_categories_part1(self):
        await self.verify_table(audit_settings={"audit": "table", "audit_categories": "AUTH,QUERY,DDL"}, table_prefix="test_audit_categories_part1", overwrite_audit_tables=True)

    @pytest.mark.cluster_options(enable_create_table_with_compact_storage=True)
    # @pytest.mark.parametrize("helper_class", [AuditBackendTable, AuditBackendSyslog, AuditBackendComposite])
    async def _test_audit_categories_part2(self, helper_class):
        with helper_class() as helper:
            await self.verify_table(audit_settings={"audit": "table", "audit_categories": "DDL, ADMIN,AUTH,DCL", "audit_keyspaces": "ks"}, helper=helper, table_prefix="test_audit_categories_part2")

    @pytest.mark.cluster_options(enable_create_table_with_compact_storage=True)
    # @pytest.mark.parametrize("helper_class", [AuditBackendTable, AuditBackendSyslog, AuditBackendComposite])
    async def _test_audit_categories_part3(self, helper_class):
        with helper_class() as helper:
            await self.verify_table(audit_settings={"audit": "table", "audit_categories": "DDL, ADMIN,AUTH", "audit_keyspaces": "ks"}, helper=helper, table_prefix="test_audit_categories_part3")

    PasswordMaskingCase = namedtuple("PasswordMaskingCase", ["name", "password", "new_password"])

    # @pytest.mark.parametrize("helper_class", [AuditBackendTable, AuditBackendSyslog, AuditBackendComposite])
    async def _test_user_password_masking(self, helper_class):
        """
        CREATE USER, ALTER USER, DROP USER statements
        """
        with helper_class() as helper:
            session = await self.prepare(user="cassandra", password="cassandra", helper=helper)

            tests = [self.PasswordMaskingCase("user1", "secret", "Secret^%$#@!"), self.PasswordMaskingCase("user2", "", "")]
            for username, password, new_password in tests:
                self.execute_and_validate_new_audit_entry(
                    session,
                    f"CREATE USER {username} WITH PASSWORD '{password}'",
                    category="DCL",
                    expected_operation=f"CREATE USER {username} WITH PASSWORD '***'",
                    user="cassandra",
                    ks="",
                )
                self.execute_and_validate_new_audit_entry(
                    session,
                    f"ALTER USER {username} WITH PASSWORD '{new_password}'",
                    category="DCL",
                    expected_operation=f"ALTER USER {username} WITH PASSWORD '***'",
                    user="cassandra",
                    ks="",
                )
                self.execute_and_validate_new_audit_entry(
                    session,
                    f"DROP USER {username}",
                    category="DCL",
                    user="cassandra",
                    ks="",
                )

    async def _test_negative_audit_records_auth(self):
        """
        Test that failed AUTH attempts are audited.
        """
        session = await self.prepare(user="cassandra", password="cassandra")
        expected_entry = AuditEntry(category="AUTH", statement="LOGIN", table="", ks="", user="wrong_user", cl="", error=True)
        with self.assert_entries_were_added(session, [expected_entry], filter_out_cassandra_auth=True):
            try:
                servers = await self.manager.running_servers()
                bad_auth = PlainTextAuthProvider(username="wrong_user", password="wrong_password")
                bad_session = await self.manager.get_cql_exclusive(servers[0], auth_provider=bad_auth)
                pytest.fail()
            except NoHostAvailable as e:
                errors = e.errors.values()
                assert len(errors) == 1
                error = next(iter(errors))
                assert isinstance(error, AuthenticationFailed)

    async def _test_negative_audit_records_auth_no_login(self):
        """
        Test that a valid password on a role that is not permitted to log in is
        audited as a failed AUTH attempt (SCYLLADB-3964).
        """
        session = await self.prepare(user="cassandra", password="cassandra", create_keyspace=False)
        session.execute("CREATE ROLE no_login_role WITH PASSWORD = 'no_login_role' AND LOGIN = false")

        expected_entry = AuditEntry(category="AUTH", statement="LOGIN", table="", ks="", user="no_login_role", cl="", error=True)
        with self.assert_entries_were_added(session, [expected_entry], filter_out_cassandra_auth=True):
            try:
                servers = await self.manager.running_servers()
                no_login_auth = PlainTextAuthProvider(username="no_login_role", password="no_login_role")
                await self.manager.get_cql_exclusive(servers[0], auth_provider=no_login_auth)
                pytest.fail()
            except NoHostAvailable as e:
                errors = e.errors.values()
                assert len(errors) == 1
                error = next(iter(errors))
                assert isinstance(error, AuthenticationFailed)

        session.execute("DROP ROLE IF EXISTS no_login_role")

    async def _test_negative_audit_records_admin(self):
        """
        Test that failed ADMIN statements are audited.
        """
        session = await self.prepare(user="cassandra", password="cassandra")
        session.execute("CREATE ROLE test_role")

        stmt = "ATTACH SERVICE_LEVEL test_service_level TO test_role"

        expected_entry = AuditEntry(category="ADMIN", table="", ks="", user="cassandra", cl="ONE", error=True, statement=stmt)

        with self.assert_entries_were_added(session, [expected_entry]):
            assert_invalid(session, stmt, expected=InvalidRequest)

        session.execute("DROP ROLE IF EXISTS test_role")

    async def _test_negative_audit_records_ddl(self):
        """
        Test that failed DDL statements are audited.
        """
        session = await self.prepare(user="cassandra", password="cassandra", rf=3)

        stmt = "CREATE KEYSPACE ks WITH replication = { 'class':'NetworkTopologyStrategy', 'replication_factor': 1 }"

        expected_entry = AuditEntry(category="DDL", table="", ks="ks", user="cassandra", cl="ONE", error=True, statement=stmt)

        with self.assert_entries_were_added(session, [expected_entry]):
            assert_invalid(session, stmt, expected=AlreadyExists)

    async def _test_negative_audit_records_dml(self):
        """
        Test that failed DML statements are audited.
        """
        audit_settings = {"audit": "table", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks"}
        session = await self.prepare(user="cassandra", password="cassandra", audit_settings=audit_settings)

        session.execute("CREATE TABLE test1 (k int PRIMARY KEY, v1 int, v2 int)")

        stmt = SimpleStatement("INSERT INTO ks.test1 (k, v1, v2) VALUES (1, 1, 1)", consistency_level=ConsistencyLevel.TWO)

        expected_entry = AuditEntry(category="DML", table="test1", ks="ks", user="cassandra", cl="TWO", error=True, statement=stmt.query_string)

        # The driver wraps Unavailable in NoHostAvailable when all hosts fail,
        # so we catch NoHostAvailable and verify the inner error.
        with self.assert_entries_were_added(session, [expected_entry]):
            try:
                session.execute(stmt)
                pytest.fail("Expected Unavailable error")
            except NoHostAvailable as e:
                errors = list(e.errors.values())
                assert len(errors) == 1
                assert isinstance(errors[0], Unavailable)

    async def _test_negative_audit_records_dcl(self):
        """
        Test that failed DCL statements are audited.
        """
        session = await self.prepare(user="cassandra", password="cassandra")
        stmt = "GRANT SELECT ON ALL KEYSPACES TO test_role"

        expected_entry = AuditEntry(category="DCL", table="", ks="", user="cassandra", cl="ONE", error=True, statement=stmt)

        with self.assert_entries_were_added(session, [expected_entry]):
            assert_invalid(session, stmt, expected=InvalidRequest)

    async def _test_negative_audit_records_query(self):
        """
        Test that failed QUERY statements are audited.
        """
        audit_settings = {"audit": "table", "audit_categories": "ADMIN,AUTH,QUERY,DML,DDL,DCL", "audit_keyspaces": "ks"}
        session = await self.prepare(audit_settings=audit_settings)

        session.execute("CREATE TABLE test1 (k int PRIMARY KEY, v int)")

        stmt = SimpleStatement("SELECT * FROM ks.test1", consistency_level=ConsistencyLevel.TWO)

        expected_entry = AuditEntry(category="QUERY", table="test1", ks="ks", user="anonymous", cl="TWO", error=True, statement=stmt.query_string)

        # The driver wraps Unavailable in NoHostAvailable when all hosts fail,
        # so we catch NoHostAvailable and verify the inner error.
        with self.assert_entries_were_added(session, [expected_entry]):
            try:
                session.execute(stmt)
                pytest.fail("Expected Unavailable error")
            except NoHostAvailable as e:
                errors = list(e.errors.values())
                assert len(errors) == 1
                assert isinstance(errors[0], Unavailable)

    async def _test_negative_audit_records_anonymous(self):
        """
        Test that a role statement denied to an anonymous user is audited (SCYLLADB-7073).
        """
        session = await self.prepare()
        stmt = "CREATE ROLE test_role"

        expected_entry = AuditEntry(category="DCL", table="", ks="", user="anonymous", cl="ONE", error=True, statement=stmt)

        for request in [stmt, session.prepare(stmt)]:
            with self.assert_entries_were_added(session, [expected_entry]):
                assert_invalid(session, request, expected=Unauthorized)

    # @pytest.mark.parametrize("helper_class", [AuditBackendTable, AuditBackendSyslog, AuditBackendComposite])
    async def _test_role_password_masking(self, helper_class):
        """
        CREATE ROLE, ALTER ROLE, DROP ROLE statements
        """

        with helper_class() as helper:
            session = await self.prepare(user="cassandra", password="cassandra", helper=helper)

            # The passwords are written as CQL literals: a quote in a value
            # is doubled, and $$ quotes take a value as is.
            tests = [
                self.PasswordMaskingCase("role1", "'Secret!@#$'", "'Secret^%$#@!'"),
                self.PasswordMaskingCase("role2", "''", "''"),
                self.PasswordMaskingCase("role3", "'it''s'", "'a''b'''"),
                self.PasswordMaskingCase("role4", "$$se$cret$$", "$$$$"),
            ]
            for role_name, password, new_password in tests:
                self.execute_and_validate_new_audit_entry(
                    session,
                    f"CREATE ROLE {role_name} WITH PASSWORD = {password}",
                    category="DCL",
                    expected_operation=f"CREATE ROLE {role_name} WITH PASSWORD = '***'",
                    user="cassandra",
                    ks="",
                )
                self.execute_and_validate_new_audit_entry(
                    session,
                    f"ALTER ROLE {role_name} WITH PASSWORD = {new_password}",
                    category="DCL",
                    expected_operation=f"ALTER ROLE {role_name} WITH PASSWORD = '***'",
                    user="cassandra",
                    ks="",
                )
                self.execute_and_validate_new_audit_entry(
                    session,
                    f"DROP ROLE {role_name}",
                    category="DCL",
                    user="cassandra",
                    ks="",
                )

            # A hashed password is masked too.
            hashed_password = "$6$aaaabbbbccccdddd$47PHiBMQlMZ2bZrMSCBtJfD9XDivV/QICFRGlvQ9MCHNKevtLomBfhrHjuVqdit0ZE5wOS6MaloqwKlunupPo0"
            self.execute_and_validate_new_audit_entry(
                session,
                f"CREATE ROLE role3 WITH HASHED PASSWORD = '{hashed_password}'",
                category="DCL",
                expected_operation="CREATE ROLE role3 WITH HASHED PASSWORD = '***'",
                user="cassandra",
                ks="",
            )
            # ALTER ROLE doesn't support HASHED PASSWORD yet and fails with a
            # server error (SCYLLADB-5229), but the failed statement is
            # audited, and its hash must be masked too.
            expected_entry = AuditEntry(category="DCL", cl="ONE", error=True, ks="", table="", user="cassandra",
                                        statement="ALTER ROLE role3 WITH HASHED PASSWORD = '***'")
            with self.assert_entries_were_added(session, [expected_entry]):
                # Older drivers wrap the server error in NoHostAvailable.
                with pytest.raises((NoHostAvailable, ServerError), match="Server error"):
                    session.execute(f"ALTER ROLE role3 WITH HASHED PASSWORD = '{hashed_password}'")
            self.execute_and_validate_new_audit_entry(
                session,
                "DROP ROLE role3",
                category="DCL",
                user="cassandra",
                ks="",
            )

    async def _test_login(self):
        """
        USER LOGIN
        """
        session = await self.prepare(user="cassandra", password="cassandra", create_keyspace=False)
        session.execute("CREATE USER test WITH PASSWORD 'test'")

        expected_audit_entries = [AuditEntry(category="AUTH", statement="LOGIN", user="test", table="", ks="", cl="", error=False)]

        with self.assert_entries_were_added(session, expected_audit_entries, filter_out_cassandra_auth=True):
            servers = await self.manager.running_servers()
            test_auth = PlainTextAuthProvider(username="test", password="test")
            await self.manager.get_cql_exclusive(servers[0], auth_provider=test_auth)

        session.execute("DROP USER IF EXISTS test")

    async def _test_cassandra_login(self):
        """
        Test user login to default (cassandra) user
        """
        session = await self.prepare(user="cassandra", password="cassandra", create_keyspace=False)
        expected_audit_entries = [AuditEntry(category="AUTH", statement="LOGIN", user="cassandra", table="", ks="", cl="", error=False)]

        with self.assert_entries_were_added(session, expected_audit_entries, filter_out_cassandra_auth=False):
            servers = await self.manager.running_servers()
            test_auth = PlainTextAuthProvider(username="cassandra", password="cassandra")
            await self.manager.get_cql_exclusive(servers[0], auth_provider=test_auth)

    async def _test_categories(self):
        """
        Test filtering audit categories
        """
        session = await self.prepare(audit_settings={"audit": "table", "audit_categories": "DML", "audit_keyspaces": "ks"})

        with self.assert_no_audit_entries_were_added(session):
            session.execute("CREATE TABLE test1 (k int PRIMARY KEY, v1 int)")
            session.execute("ALTER TABLE test1 ADD v2 int")

        for i in range(10):
            self.execute_and_validate_new_audit_entry(
                session,
                f"INSERT INTO test1 (k, v1, v2) VALUES ({i}, {i}, {i})",
                category="DML",
                table="test1",
            )

        with self.assert_no_audit_entries_were_added(session):
            res = sorted(session.execute("SELECT * FROM test1"))
            assert rows_to_list(res) == [[i, i, i] for i in range(10)], res

        self.execute_and_validate_new_audit_entry(
            session,
            "TRUNCATE test1",
            category="DML",
            table="test1",
        )

        with self.assert_no_audit_entries_were_added(session):
            res = session.execute("SELECT * FROM test1")
            assert rows_to_list(res) == [], res

            session.execute("DROP TABLE test1")

    def _get_attempt_count(self, session: Session, *, execution_profile=EXEC_PROFILE_DEFAULT, consistency_level: ConsistencyLevel = ConsistencyLevel.ONE) -> int:
        # FlakyRetryPolicy (dtest) has max_retries=5; the default RetryPolicy
        # rethrows immediately on Unavailable, so 0 retries → 1 attempt.
        cl_profile = session.execution_profile_clone_update(execution_profile, consistency_level=consistency_level)
        policy = cl_profile.retry_policy
        retries = getattr(policy, "max_retries", 0)
        return 1 + retries

    async def _test_insert_failure_doesnt_report_success_assign_nodes(self, session: Session):
        servers = await self.manager.running_servers()
        assert len(servers) == 7

        address_to_server = {srv.ip_addr: srv for srv in servers}
        node_to_audit_nodes: dict[int, set[str]] = {}

        for index, srv in enumerate(servers):
            conn = await self.manager.get_cql_exclusive(srv)
            stmt = SimpleStatement("INSERT INTO ks.test1 (k, v1) VALUES (1000, 1000)", consistency_level=ConsistencyLevel.THREE)
            conn.execute(stmt)
            # The audit log entry may not be visible immediately after the
            # insert, so retry with exponential backoff until it appears.
            audit_node_ips = await wait_for_async(
                lambda: self.get_audit_partitions_for_operation(session, stmt.query_string),
                deadline=time.time() + 10,
                period=0.05,
                label=f"audit entry for node {index}")
            node_to_audit_nodes[index] = set(audit_node_ips)

        all_addresses = set(srv.ip_addr for srv in servers)
        # the number here is arbitrary
        for i in range(256):
            stmt = SimpleStatement(f"INSERT INTO ks.test1 (k, v1) VALUES ({i}, 1337)", consistency_level=ConsistencyLevel.THREE)
            session.execute(stmt)
            attempt_count = self._get_attempt_count(session, consistency_level=ConsistencyLevel.THREE)

            token = rows_to_list(session.execute(f"SELECT token(k) FROM ks.test1 WHERE k = {i}"))[0][0]

            partitions = await self.get_partitions_for_token("ks", "test1", token)

            for index, audit_nodes in node_to_audit_nodes.items():
                common = audit_nodes & partitions
                if not common:
                    insert_addr = all_addresses - partitions - audit_nodes
                    if len(all_addresses) != 7 or len(partitions) != 3 or len(audit_nodes) != 3 or len(insert_addr) != 1:
                        skip_env("Failed to assign nodes for insert failure test")
                    audit_partition_servers = [address_to_server[addr] for addr in audit_nodes]
                    insert_server = address_to_server[insert_addr.pop()]
                    kill_server = address_to_server[partitions.pop()]
                    return audit_partition_servers, insert_server, kill_server, stmt.query_string, attempt_count

        return [], None, None, None, None

    async def _test_insert_failure_doesnt_report_success(self):
        """
        Test that if an insert fails, the audit log doesn't report the insert
        as successful.

        The test works by creating a table with RF=3, and then stopping one of
        the nodes. Then, an insert is executed with CL=THREE. This insert will
        fail, since the node that is stopped is a replica for the inserted
        partition. The test verifies that the audit log doesn't report the
        insert as successful and reports unsuccessful inserts as expected.
        """
        # 7 nodes: rack1=3, rack2=2, rack3=2
        topology = [{"dc": "dc1", "rack": "rack1"}] * 3 + [{"dc": "dc1", "rack": "rack2"}] * 2 + [{"dc": "dc1", "rack": "rack3"}] * 2
        session: Session = await self.prepare(rf=3, property_file=topology)

        servers = await self.manager.running_servers()
        conn = await self.manager.get_cql_exclusive(servers[0])
        stmt = SimpleStatement("CREATE TABLE ks.test1 (k int PRIMARY KEY, v1 int)")
        with self.assert_exactly_n_audit_entries_were_added(session, 1):
            conn.execute(stmt)

        # Disable tablet balancing before sampling so the chosen tablet can't
        # be migrated out from under the CL=THREE insert below (SCYLLADB-2527).
        await self.manager.api.disable_tablet_balancing(servers[0].ip_addr)

        audit_partition_servers, insert_server, server_to_stop, query_to_fail, query_fail_count = await self._test_insert_failure_doesnt_report_success_assign_nodes(session=session)

        # TODO: remove the loop when scylladb#24473 is fixed
        # We call get_host_id only to cache host_id
        for srv in audit_partition_servers + [insert_server, server_to_stop]:
            if srv is not None:
                await self.manager.get_host_id(srv.server_id)

        if len(audit_partition_servers) != 3 or server_to_stop is None or insert_server is None:
            logger.warning("test_insert_failure: no disjoint data/audit replica set found; skipping")
            skip_env("Failed to assign nodes for insert failure test")

        for srv in audit_partition_servers:
            logger.debug(f"audit_partition_server: {srv.server_id} {srv.ip_addr}")
        logger.debug(f"server_to_stop: {server_to_stop.server_id} {server_to_stop.ip_addr}")
        logger.debug(f"insert_server: {insert_server.server_id} {insert_server.ip_addr}")

        insert_conn = await self.manager.get_cql_exclusive(insert_server)
        stmt = SimpleStatement("INSERT INTO ks.test1 (k, v1) VALUES (1, 1)", consistency_level=ConsistencyLevel.THREE)
        with self.assert_exactly_n_audit_entries_were_added(session, 1):
            insert_conn.execute(stmt)

        await self.manager.server_stop_gracefully(server_to_stop.server_id)

        insert_conn = await self.manager.get_cql_exclusive(insert_server)
        # The driver wraps Unavailable in NoHostAvailable when all hosts fail,
        # so we catch NoHostAvailable and verify the inner error.
        try:
            stmt = SimpleStatement(query_to_fail, consistency_level=ConsistencyLevel.THREE)
            insert_conn.execute(stmt)
            pytest.fail("Expected insert to fail")
        except NoHostAvailable as e:
            errors = list(e.errors.values())
            assert len(errors) == 1
            assert isinstance(errors[0], Unavailable)

        await self.manager.server_start(server_to_stop.server_id)

        rows_dict = dict[str, list[AuditEntry]]()
        timestamp_before = datetime.datetime.now()
        for i in itertools.count(start=1):
            if datetime.datetime.now() - timestamp_before > datetime.timedelta(seconds=60):
                pytest.fail(f"audit log not updated after {i} iterations")

            rows_dict = self.get_audit_log_dict(session)
            # We need to satisfy the end state condition for all audit modes.
            # If any audit mode is not done yet, continue polling.
            all_modes_done = True
            for mode, rows in rows_dict.items():
                rows_with_error = [row for row in rows if row.error and row.operation == query_to_fail]
                if len(rows_with_error) == query_fail_count:
                    logger.info(f"audit mode {mode} log updated after {i} iterations ({i / 10}s)")
                    assert rows_with_error[0].error is True
                    assert rows_with_error[0].consistency == "THREE"

                    # We expect the initial insert to be in the audit log.
                    # it is executed in _test_insert_failure_doesnt_report_success_assign_nodes
                    rows_without_error = [row for row in rows if row.operation == query_to_fail and not row.error]
                    assert len(rows_without_error) == 1
                else:
                    # An audit mode is not done yet, early exit to continue polling.
                    all_modes_done = False
                    break
            if all_modes_done:
                break

    async def _test_prepare(self, helper_class):
        """Test prepare statement"""
        with helper_class() as helper:
            session = await self.prepare(helper=helper)

            session.execute(
                """
                CREATE TABLE cf (
                    k varchar PRIMARY KEY,
                    c int,
                )
            """
            )

            with self.assert_no_audit_entries_were_added(session):
                query = "INSERT INTO cf (k, c) VALUES (?, ?);"
                pq = session.prepare(query)

            self.execute_and_validate_new_audit_entry(
                session,
                pq,
                bound_values=["foo", 4],
                category="DML",
                expected_operation="INSERT INTO cf (k, c) VALUES (?, ?);",
                table="cf",
            )

    async def _test_permissions(self, helper_class):
        """Test user permissions"""

        with helper_class() as helper:
            session = await self.prepare(user="cassandra", password="cassandra", helper=helper)
            session.execute("CREATE TABLE test1 (k int PRIMARY KEY, v1 int)")
            session.execute("CREATE USER test WITH PASSWORD 'test'")
            session.execute("GRANT SELECT ON ks.test1 TO test")
            session.execute("INSERT INTO test1 (k, v1) VALUES (1, 1)")

            logging.info("Waiting for appling permissions")
            servers = await self.manager.running_servers()
            for srv in servers:
                await read_barrier(self.manager.api, srv.ip_addr)

            test_session = await self.manager.get_cql_exclusive(servers[0], auth_provider=PlainTextAuthProvider(username="test", password="test"))
            test_session.get_execution_profile(EXEC_PROFILE_DEFAULT).consistency_level = ConsistencyLevel.ONE

            self.execute_and_validate_new_audit_entry(
                test_session,
                "SELECT * FROM ks.test1",
                category="QUERY",
                table="test1",
                user="test",
                session_for_audit_entry_validation=session,
            )

            expected_entry = AuditEntry(category="DML", cl="ONE", error=True, ks="ks",
                                        statement="INSERT INTO ks.test1 (k, v1) VALUES (2, 2)", table="test1", user="test")
            with self.assert_entries_were_added(session, [expected_entry]):
                assert_invalid(test_session, "INSERT INTO ks.test1 (k, v1) VALUES (2, 2)", expected=Unauthorized)

            # A denied EXECUTE is audited like the denied QUERY above (SCYLLADB-7073).
            prepared_insert = test_session.prepare("INSERT INTO ks.test1 (k, v1) VALUES (?, ?)")
            expected_entry = AuditEntry(category="DML", cl="ONE", error=True, ks="ks",
                                        statement="INSERT INTO ks.test1 (k, v1) VALUES (?, ?)", table="test1", user="test")
            with self.assert_entries_were_added(session, [expected_entry]):
                assert_invalid(test_session, prepared_insert.bind([3, 3]), expected=Unauthorized)

            session.execute("DROP USER IF EXISTS test")

    async def _test_batch(self, helper_class):
        """
        BATCH statement
        """
        with helper_class() as helper:
            session = await self.prepare(helper=helper)

            session.execute(
                """
                CREATE TABLE test8 (
                    userid text PRIMARY KEY,
                    name text,
                    password text
                )
            """
            )

            batch_query = SimpleStatement(
                """
                    BEGIN BATCH
                        INSERT INTO test8 (userid, password, name) VALUES ('user1', 'ch@ngem3b', 'second user');
                        UPDATE test8 SET password = 'ps22dhds' WHERE userid = 'user3';
                        INSERT INTO test8 (userid, password) VALUES ('user4', 'ch@ngem3c');
                        DELETE name FROM test8 WHERE userid = 'user1';
                    APPLY BATCH;
                """,
                consistency_level=ConsistencyLevel.QUORUM,
            )

            expected_audit_operations = [
                "INSERT INTO test8 (userid, password, name) VALUES (user1, ch@ngem3b, second user)",
                "UPDATE test8 SET password = ps22dhds WHERE userid = user3",
                "INSERT INTO test8 (userid, password) VALUES (user4, ch@ngem3c)",
                "DELETE name FROM test8 WHERE userid = user1",
            ]
            expected_entries = list(map(lambda query: AuditEntry(category="DML", statement=query, table="test8", ks="ks", user="anonymous", cl="QUORUM", error=False), expected_audit_operations))

            with self.assert_entries_were_added(session, expected_entries, merge_duplicate_rows=False):
                session.execute(batch_query)

    async def _test_batch_native_protocol(self, helper_class):
        """
        Native protocol BATCH message (as opposed to CQL text batch).

        Reproducer for a bug where batches sent via the native
        protocol BATCH message were not audited.  The driver's BatchStatement
        sends a native-protocol BATCH (opcode 0x0D) which is handled by
        process_batch_internal in transport/server.cc — a different code path
        from a textual BEGIN BATCH … APPLY BATCH sent as a QUERY message.
        """
        with helper_class() as helper:
            session = await self.prepare(helper=helper)

            session.execute(
                """
                CREATE TABLE test_batch_native (
                    pk int PRIMARY KEY,
                    v text
                )
            """
            )

            # Unprepared native-protocol batch (SimpleStatement inside BatchStatement)
            batch = BatchStatement(batch_type=BatchType.UNLOGGED)
            batch.add(SimpleStatement("INSERT INTO test_batch_native (pk, v) VALUES (%s, %s)"), (1, "val1"))
            batch.add(SimpleStatement("INSERT INTO test_batch_native (pk, v) VALUES (%s, %s)"), (2, "val2"))

            expected_entries = [
                AuditEntry(category="DML", statement="INSERT INTO test_batch_native (pk, v) VALUES (1, 'val1')", table="test_batch_native", ks="ks", user="anonymous", cl="ONE", error=False),
                AuditEntry(category="DML", statement="INSERT INTO test_batch_native (pk, v) VALUES (2, 'val2')", table="test_batch_native", ks="ks", user="anonymous", cl="ONE", error=False),
            ]

            with self.assert_entries_were_added(session, expected_entries, merge_duplicate_rows=False):
                session.execute(batch)

            # Prepared native-protocol batch
            prepared = session.prepare("INSERT INTO test_batch_native (pk, v) VALUES (?, ?)")
            batch_prepared = BatchStatement(batch_type=BatchType.UNLOGGED)
            batch_prepared.add(prepared, (3, "val3"))
            batch_prepared.add(prepared, (4, "val4"))

            expected_entries_prepared = [
                AuditEntry(category="DML", statement="INSERT INTO test_batch_native (pk, v) VALUES (?, ?)", table="test_batch_native", ks="ks", user="anonymous", cl="ONE", error=False),
                AuditEntry(category="DML", statement="INSERT INTO test_batch_native (pk, v) VALUES (?, ?)", table="test_batch_native", ks="ks", user="anonymous", cl="ONE", error=False),
            ]

            with self.assert_entries_were_added(session, expected_entries_prepared, merge_duplicate_rows=False):
                session.execute(batch_prepared)

    async def _test_service_level_statements(self):
        """
        Test auditing service level statements - ones that use the ADMIN audit category.
        """
        audit_settings = {"audit": "table", "audit_categories": "ADMIN"}
        session = await self.prepare(user="cassandra", password="cassandra", audit_settings=audit_settings, cmdline=["--smp", "1"])

        # Create role to which a service level can be attached.
        session.execute("CREATE ROLE test_role")

        query_sequence = [
            "CREATE SERVICE_LEVEL test_service_level WITH SHARES = 1",
            "ATTACH SERVICE_LEVEL test_service_level TO test_role",
            "DETACH SERVICE_LEVEL FROM test_role",
            "LIST SERVICE_LEVEL test_service_level",
            "LIST ALL SERVICE_LEVELS",
            "LIST ATTACHED SERVICE_LEVEL OF test_role",
            "LIST ALL ATTACHED SERVICE_LEVELS",
            "ALTER SERVICE_LEVEL test_service_level WITH SHARES = 2",
            "DROP SERVICE_LEVEL test_service_level",
        ]

        # Execute previously defined service level statements.
        # Validate that the audit log contains the expected entries.
        for query in query_sequence:
            self.execute_and_validate_new_audit_entry(session, query, category="ADMIN", ks="", user="cassandra")

        # Create a session with the ADMIN category disabled to validate that
        # the service level statements are not audited in that case.
        session = await self.prepare(user="cassandra", password="cassandra", audit_settings={"audit": "table", "audit_categories": "QUERY,DML,DDL,DCL"})

        # Execute previously defined service level statements.
        # Validate that the audit log does not contain any entries.
        with self.assert_no_audit_entries_were_added(session):
            for query in query_sequence:
                session.execute(query)

    async def _test_empty_keyspace_ddl(self, helper_class):
        """Verify CREATE/DROP FUNCTION and CREATE/DROP AGGREGATE are audited
        with ks="" regardless of whether the target keyspace exists.

        Both existing-keyspace and nonexistent-keyspace variants are tested.
        DROP ... IF EXISTS succeeds even for non-existent keyspaces.
        """
        with helper_class() as helper:
            audit_settings = helper.update_audit_settings({
                **self.audit_default_settings,
                "audit_categories": "DDL",
                "audit_keyspaces": "ks",
                "enable_user_defined_functions": True,
            })
            session = await self.prepare(helper=helper, audit_settings=audit_settings)

            # Existing keyspace — all statements succeed, run in the order shown.
            self.execute_and_validate_new_audit_entry(
                session,
                "CREATE OR REPLACE FUNCTION ks.audit_probe(s int, v int) "
                "CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return s + v'",
                category="DDL", ks="")
            self.execute_and_validate_new_audit_entry(
                session,
                "CREATE OR REPLACE AGGREGATE ks.audit_agg(int) "
                "SFUNC audit_probe STYPE int",
                category="DDL", ks="")
            self.execute_and_validate_new_audit_entry(
                session, "DROP AGGREGATE IF EXISTS ks.audit_agg",
                category="DDL", ks="")
            self.execute_and_validate_new_audit_entry(
                session, "DROP FUNCTION IF EXISTS ks.audit_probe",
                category="DDL", ks="")

            # Non-existent keyspace — CREATE fails, DROP IF EXISTS succeeds.
            error_cases = [
                ("CREATE OR REPLACE FUNCTION non_existing_keyspace.audit_probe(s int, v int) "
                 "CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return s + v'", True),
                ("DROP FUNCTION IF EXISTS non_existing_keyspace.audit_probe", False),
                ("CREATE OR REPLACE AGGREGATE non_existing_keyspace.audit_agg(int) "
                 "SFUNC audit_probe STYPE int", True),
                ("DROP AGGREGATE IF EXISTS non_existing_keyspace.audit_agg", False),
            ]
            for stmt, error in error_cases:
                expected = [AuditEntry(category="DDL", cl="ONE", error=error,
                                       ks="", statement=stmt, table="",
                                       user="anonymous")]
                with self.assert_entries_were_added(session, expected):
                    try:
                        session.execute(stmt)
                    except Exception:
                        assert error, f"Expected statement to fail: {stmt!r}"

    class AuditConfigChanger:
        class ExpectedResult(enum.Enum):
            SUCCESS = 1
            FAILURE_UNPARSABLE_VALUE = 2
            FAILURE_UNUPDATABLE_PARAM = 3

        def __init__(self) -> None:
            super().__init__()

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_val, exc_tb):
            pass

        async def change_config(self, test, settings, expected_result):
            assert False, "change_config not implemented in AuditConfigChanger"

        async def verify_change(self, test, srv, param, value, old_value, from_mark, expected_result):
            current_value = await test.manager.api.get_config(srv.ip_addr, param)
            match expected_result:
                case self.ExpectedResult.SUCCESS:
                    assert current_value == value, f"response: {current_value}, expected: {value}"
                    log_file = await test.manager.server_open_log(srv.server_id)
                    await log_file.wait_for(r"Audit configuration is updated", from_mark=from_mark, timeout=60)
                case self.ExpectedResult.FAILURE_UNPARSABLE_VALUE:
                    assert current_value == value, f"response: {current_value}, expected: {value}"
                    log_file = await test.manager.server_open_log(srv.server_id)
                    await log_file.wait_for(r"Audit configuration update failed ", from_mark=from_mark, timeout=60)
                case self.ExpectedResult.FAILURE_UNUPDATABLE_PARAM:
                    assert current_value == old_value

    class AuditSighupConfigChanger(AuditConfigChanger):
        async def change_config(self, test, settings, expected_result):
            for srv in await test.manager.running_servers():
                logger.info(f"Changing config via manager.server_update_config: Node={srv.ip_addr} settings={settings}")
                log_file = await test.manager.server_open_log(srv.server_id)
                mark = await log_file.mark()
                old_values = {}
                for param in settings:
                    old_values[param] = await test.manager.api.get_config(srv.ip_addr, param)
                for param, value in settings.items():
                    mark_per_param = await log_file.mark()
                    logger.info(f"server_update_config: param={param} value={value}")
                    await test.manager.server_update_config(srv.server_id, param, value)
                    await log_file.wait_for(r"completed re-reading configuration file", from_mark=mark_per_param, timeout=60)
                for param, value in settings.items():
                    await self.verify_change(test, srv, param, value, old_values[param], mark, expected_result)

    class AuditCqlConfigChanger(AuditConfigChanger):
        async def change_config(self, test, settings, expected_result):
            expect_rejection = expected_result == self.ExpectedResult.FAILURE_UNUPDATABLE_PARAM
            for srv in await test.manager.running_servers():
                log_file = await test.manager.server_open_log(srv.server_id)
                mark = await log_file.mark()
                old_values = {}
                for param in settings:
                    old_values[param] = await test.manager.api.get_config(srv.ip_addr, param)
                for param in settings:
                    session = await test.manager.get_cql_exclusive(srv)
                    value = settings[param] if isinstance(settings[param], str) else json.dumps(settings[param])
                    logger.debug(f"Changing config via CQL: Node={srv.ip_addr} param={param} value={value}")
                    rejected = False
                    try:
                        session.execute(f"UPDATE system.config SET value='{value}' where name='{param}';")
                    except WriteFailure:
                        rejected = True
                    assert rejected == expect_rejection
                for param in settings:
                    await self.verify_change(test, srv, param, settings[param], old_values[param], mark, expected_result)

    async def _test_config_liveupdate(self, helper_class, audit_config_changer):
        """
        Test liveupdate config changes in audit.
        Liveupdate categories, tables, and keyspaces and confirm proper audit behavior.
        Execute with each audit sink (Table, Syslog, Rfc5424) and both liveupdate methods (SIGHUP, CQL).
        Use multi-node configuration (nodes=3).
        """
        with helper_class() as helper, audit_config_changer() as config_changer:
            # self.fixture_dtest_setup.allow_log_errors = True

            default_categories = copy.deepcopy(self.audit_default_settings["audit_categories"])
            enabled_but_empty_audit_config = helper.update_audit_settings(self.audit_default_settings, modifiers={"audit_categories": "", "audit_tables": "", "audit_keyspaces": ""})

            session = await self.prepare(helper=helper, rf=3, audit_settings=enabled_but_empty_audit_config)

            session.execute(
                """
                CREATE TABLE test_config_lifeupdate (
                    userid text PRIMARY KEY,
                    name text,
                    password text
                )
            """
            )

            auditted_query = SimpleStatement("INSERT INTO test_config_lifeupdate (userid, password, name) VALUES ('user2', 'password2', 'second user');", consistency_level=ConsistencyLevel.QUORUM)
            expected_new_entries = [AuditEntry(category="DML", statement=auditted_query.query_string, table="test_config_lifeupdate", ks="ks", user="anonymous", cl="QUORUM", error=False)]

            # Started with enabled_but_empty_audit_config config: no auditing
            with self.assert_no_audit_entries_were_added(session):
                session.execute(auditted_query)

            # Config modified with correct categories, multiple tables, and multiple keyspaces: audit works
            await config_changer.change_config(self, {"audit_categories": default_categories, "audit_tables": "test.table1,test.table2", "audit_keyspaces": "ks,ks2,ks3"}, expected_result=self.AuditConfigChanger.ExpectedResult.SUCCESS)
            with self.assert_entries_were_added(session, expected_new_entries, merge_duplicate_rows=False):
                session.execute(auditted_query)

            # Conifg modified with invalid categories: audit works, because previous audit configuration is used
            await config_changer.change_config(self, {"audit_categories": "INVALID_CATEGORIES"}, expected_result=self.AuditConfigChanger.ExpectedResult.FAILURE_UNPARSABLE_VALUE)
            with self.assert_entries_were_added(session, expected_new_entries, merge_duplicate_rows=False):
                session.execute(auditted_query)

            # Conifg modified with valid categories but invalid tables and and non-existing keyspaces: no auditing
            await config_changer.change_config(
                self, {"audit_categories": default_categories, "audit_tables": "invalid.table.twodots", "audit_keyspaces": "non-existing"}, expected_result=self.AuditConfigChanger.ExpectedResult.FAILURE_UNPARSABLE_VALUE
            )
            with self.assert_no_audit_entries_were_added(session):
                session.execute(auditted_query)

            # Config modified with valid tables and empty keyspaces: audit works
            await config_changer.change_config(self, {"audit_tables": "ks.test_config_lifeupdate", "audit_keyspaces": ""}, expected_result=self.AuditConfigChanger.ExpectedResult.SUCCESS)
            with self.assert_entries_were_added(session, expected_new_entries, merge_duplicate_rows=False):
                session.execute(auditted_query)

            # Set empty categories, tables, keyspaces: no auditing
            await config_changer.change_config(self, {"audit_categories": "", "audit_tables": "", "audit_keyspaces": ""}, expected_result=self.AuditConfigChanger.ExpectedResult.SUCCESS)
            with self.assert_no_audit_entries_were_added(session):
                session.execute(auditted_query)

    async def _test_config_no_liveupdate(self, helper_class, audit_config_changer):
        """
        Test audit config parameters that don't allow config changes.
        Modification of "audit", "audit_unix_socket_path", "audit_rfc5424_address" and "audit_rfc5424_encryption_options" should be forbidden.
        """
        with helper_class() as helper, audit_config_changer() as config_changer:
            session = await self.prepare(helper=helper)

            session.execute(
                """
                CREATE TABLE test_config_no_lifeupdate (
                    userid text PRIMARY KEY,
                    name text,
                    password text
                )
            """
            )

            auditted_query = SimpleStatement("INSERT INTO test_config_no_lifeupdate (userid, password, name) VALUES ('user2', 'password2', 'second user');", consistency_level=ConsistencyLevel.QUORUM)
            expected_new_entries = [AuditEntry(category="DML", statement=auditted_query.query_string, table="test_config_no_lifeupdate", ks="ks", user="anonymous", cl="QUORUM", error=False)]

            # Modifications of "audit", "audit_unix_socket_path", "audit_rfc5424_address" and "audit_rfc5424_encryption_options" are forbidden and will fail
            await config_changer.change_config(self, {"audit": "none"}, expected_result=self.AuditConfigChanger.ExpectedResult.FAILURE_UNUPDATABLE_PARAM)
            await config_changer.change_config(self, {"audit_unix_socket_path": "/path/"}, expected_result=self.AuditConfigChanger.ExpectedResult.FAILURE_UNUPDATABLE_PARAM)
            await config_changer.change_config(self, {"audit_rfc5424_address": "127.0.0.1:1"}, expected_result=self.AuditConfigChanger.ExpectedResult.FAILURE_UNUPDATABLE_PARAM)
            await config_changer.change_config(self, {"audit_rfc5424_encryption_options": {"enabled": "true"}}, expected_result=self.AuditConfigChanger.ExpectedResult.FAILURE_UNUPDATABLE_PARAM)

            # Despite unsuccesful attempts to change config, audit works as expected
            with self.assert_entries_were_added(session, expected_new_entries, merge_duplicate_rows=False):
                session.execute(auditted_query)

    async def _test_parallel_syslog_audit(self, helper_class):
        """
        Test that cluster doesn't fail if multiple queries are audited in parallel
        """
        with helper_class() as helper:
            audit_settings = helper.update_audit_settings(self.audit_default_settings, modifiers={"audit_keyspaces": "ks,kss"})
            session = await self.prepare(helper=helper, audit_settings=audit_settings, rf=3)

            try:
                session.execute("CREATE KEYSPACE kss WITH replication = { 'class':'NetworkTopologyStrategy', 'replication_factor': 3 }")
                run_in_parallel([{"func": lambda: session.execute("use ks;")}, {"func": lambda: session.execute("use kss;")}] * 1000)
            finally:
                session.execute("DROP KEYSPACE IF EXISTS kss")

    # Unix domain sockets have no IP peer address.  Seastar's
    # socket_address::addr() falls through to the default case for
    # AF_UNIX and returns a zero-initialised in6_addr, i.e. "::".
    MAINTENANCE_SOCKET_SOURCE = "::"

    async def _test_audit_maintenance_socket_user_creation(self, manager, helper_class):
        with helper_class() as helper:
            session = await self.prepare(
                user="cassandra", password="cassandra",
                helper=helper,
                audit_settings={**helper.audit_default_settings, "audit_categories": "DCL", "audit_keyspaces": ""},
                create_keyspace=False,
            )

            servers = await manager.running_servers()
            server = servers[0]
            socket_path = await manager.server_get_maintenance_socket_path(server.server_id)

            logger.info("Connecting to maintenance socket")
            endpoint = UnixSocketEndPoint(socket_path)
            maint_cluster = manager.con_gen([endpoint],
                                        load_balancing_policy=WhiteListRoundRobinPolicy([endpoint]))
            maint_session = maint_cluster.connect()

            role_name = "audit_test_admin"
            create_stmt = f"CREATE ROLE {role_name} WITH PASSWORD = 'secret' AND SUPERUSER = true AND LOGIN = true"
            expected_operation = f"CREATE ROLE {role_name} WITH PASSWORD = '***' AND SUPERUSER = true AND LOGIN = true"

            logger.info("Creating superuser via maintenance socket and verifying audit entry")
            expected_entries = [AuditEntry(category="DCL", statement=expected_operation,
                                          user="anonymous", table="", ks="", cl="LOCAL_QUORUM", error=False,
                                          source=self.MAINTENANCE_SOCKET_SOURCE)]
            with self.assert_entries_were_added(session, expected_entries):
                maint_session.execute(create_stmt)

            logger.info("Cleaning up created role")
            maint_session.execute(f"DROP ROLE IF EXISTS {role_name}")
            safe_driver_shutdown(maint_cluster)

    async def _test_audit_rules_matching(self):
        """Verify rule matching, non-matches, and audit_categories/audit_keyspaces coexistence."""
        rules = [
            {
                "sinks": ["table"],
                "categories": [],
                "qualified_table_names": ["ks.ignored_tbl"],
                "roles": ["*"],
            },
            {
                "sinks": ["table"],
                "categories": ["DML"],
                "qualified_table_names": ["ks.ignored_tbl"],
                "roles": [],
            },
            {
                "sinks": ["table"],
                "categories": ["DML"],
                "qualified_table_names": ["ks.rules_tbl"],
                "roles": ["*"],
            },
        ]
        audit_settings = {
            "audit": "table",
            "audit_categories": "DDL",
            "audit_keyspaces": "ks",
            "audit_tables": "",
            "audit_rules": rules,
        }
        session = await self.prepare(audit_settings=audit_settings)

        logger.info("Verifying DDL on ks is audited by audit_categories")
        self.execute_and_validate_new_audit_entry(
            session, "CREATE TABLE rules_tbl (id int PRIMARY KEY, v text)",
            category="DDL", table="rules_tbl", ks="ks")
        self.execute_and_validate_new_audit_entry(
            session, "CREATE TABLE other_tbl (id int PRIMARY KEY, v text)",
            category="DDL", table="other_tbl", ks="ks")
        self.execute_and_validate_new_audit_entry(
            session, "CREATE TABLE ignored_tbl (id int PRIMARY KEY, v text)",
            category="DDL", table="ignored_tbl", ks="ks")

        logger.info("Verifying DML on rules_tbl is audited by rules path")
        self.execute_and_validate_new_audit_entry(
            session, "INSERT INTO rules_tbl (id, v) VALUES (1, 'hello')",
            category="DML", table="rules_tbl", ks="ks")

        logger.info("Verifying DML on other_tbl and ignored_tbl is NOT audited")
        expected = [AuditEntry(category="DML", cl="ONE", error=False, ks="ks",
                                statement="INSERT INTO ks.rules_tbl (id, v) VALUES (2, 'fence')",
                                table="rules_tbl", user="anonymous")]
        with self.assert_entries_were_added(session, expected):
            session.execute("INSERT INTO ks.other_tbl (id, v) VALUES (1, 'hello')")
            session.execute("INSERT INTO ks.ignored_tbl (id, v) VALUES (1, 'ignored')")
            session.execute("INSERT INTO ks.rules_tbl (id, v) VALUES (2, 'fence')")

    async def _test_audit_rules_auth_with_empty_tables(self):
        """Verify that AUTH category works with empty qualified_table_names."""
        rules = [
            {
                "sinks": ["table"],
                "categories": ["AUTH"],
                "qualified_table_names": [],
                "roles": ["*"],
            }
        ]
        audit_settings = {
            "audit": "table",
            "audit_categories": "",
            "audit_keyspaces": "",
            "audit_tables": "",
            "audit_rules": rules,
        }
        session = await self.prepare(
            user="cassandra", password="cassandra",
            audit_settings=audit_settings, create_keyspace=False)

        logger.info("Opening a fresh connection to generate a fresh AUTH entry")
        auth_provider = PlainTextAuthProvider(username="cassandra", password="cassandra")
        expected_entry = AuditEntry(category="AUTH", statement="LOGIN", table="", ks="", user="cassandra", cl="", error=False)
        with self.assert_entries_were_added(session, [expected_entry], filter_out_cassandra_auth=False):
            servers = await self.manager.running_servers()
            await self.manager.get_cql_exclusive(servers[0], auth_provider=auth_provider)

    async def _test_audit_rules_liveupdate(self):
        """Verify audit_rules live updates and system.config serialization."""
        initial_rules = [
            {
                "sinks": ["table"],
                "categories": ["DML"],
                "qualified_table_names": ["rules_update_ks.tbl_a"],
                "roles": ["*"],
            }
        ]
        session = await self.prepare(audit_settings={
            "audit": "table",
            "audit_categories": "",
            "audit_keyspaces": "",
            "audit_tables": "",
            "audit_rules": initial_rules,
        }, create_keyspace=False)
        srv = (await self.manager.running_servers())[0]
        server_log = await self.manager.server_open_log(srv.server_id)

        session.execute(
            "CREATE KEYSPACE IF NOT EXISTS rules_update_ks "
            "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
            " AND tablets = {'enabled': false}"
        )
        session.execute("CREATE TABLE IF NOT EXISTS rules_update_ks.tbl_a (id int PRIMARY KEY, v text)")
        session.execute("CREATE TABLE IF NOT EXISTS rules_update_ks.tbl_b (id int PRIMARY KEY, v text)")
        session.execute("CREATE TABLE IF NOT EXISTS rules_update_ks.tbl_c (id int PRIMARY KEY, v text)")

        config_rows = list(session.execute("SELECT value FROM system.config WHERE name = 'audit_rules'"))
        assert len(config_rows) == 1
        loaded = json.loads(config_rows[0].value)
        assert loaded[0]["qualified_table_names"] == ["rules_update_ks.tbl_a"]

        self.execute_and_validate_new_audit_entry(
            session,
            "INSERT INTO rules_update_ks.tbl_a (id, v) VALUES (1, 'a')",
            category="DML",
            table="tbl_a",
            ks="rules_update_ks",
        )

        new_rules = [
            {
                "sinks": ["table"],
                "categories": ["DML"],
                "qualified_table_names": ["rules_update_ks.tbl_b"],
                "roles": ["*"],
            }
        ]
        log_mark = await server_log.mark()
        await self.manager.server_update_config(srv.server_id, "audit_rules", new_rules)
        await server_log.wait_for("Audit rules updated: 1 rules configured", from_mark=log_mark, timeout=30)

        self.execute_and_validate_new_audit_entry(
            session,
            "INSERT INTO rules_update_ks.tbl_b (id, v) VALUES (1, 'b')",
            category="DML",
            table="tbl_b",
            ks="rules_update_ks",
        )

        expected_entries = [
            AuditEntry(
                category="DML", cl="ONE", error=False, ks="rules_update_ks",
                statement="INSERT INTO rules_update_ks.tbl_b (id, v) VALUES (2, 'b2')",
                table="tbl_b", user="anonymous")
        ]
        with self.assert_entries_were_added(session, expected_entries):
            session.execute("INSERT INTO rules_update_ks.tbl_a (id, v) VALUES (2, 'a2')")
            session.execute("INSERT INTO rules_update_ks.tbl_b (id, v) VALUES (2, 'b2')")

        cql_rules = [
            {
                "sinks": ["table"],
                "categories": ["DML"],
                "qualified_table_names": ["rules_update_ks.tbl_c"],
                "roles": ["*"],
            }
        ]
        log_mark = await server_log.mark()
        session.execute(
            "UPDATE system.config SET value = %s WHERE name = 'audit_rules'",
            [json.dumps(cql_rules)],
        )
        await server_log.wait_for("Audit rules updated: 1 rules configured", from_mark=log_mark, timeout=30)

        expected_entries = [
            AuditEntry(
                category="DML", cl="ONE", error=False, ks="rules_update_ks",
                statement="INSERT INTO rules_update_ks.tbl_c (id, v) VALUES (1, 'c')",
                table="tbl_c", user="anonymous")
        ]
        with self.assert_entries_were_added(session, expected_entries):
            session.execute("INSERT INTO rules_update_ks.tbl_b (id, v) VALUES (3, 'b3')")
            session.execute("INSERT INTO rules_update_ks.tbl_c (id, v) VALUES (1, 'c')")

        logger.info("Verifying invalid audit_rules update keeps previous rules")
        before = json.loads(list(session.execute("SELECT value FROM system.config WHERE name = 'audit_rules'"))[0].value)
        with pytest.raises(WriteFailure):
            session.execute("UPDATE system.config SET value = %s WHERE name = 'audit_rules'", ["{not json}"])
        after = json.loads(list(session.execute("SELECT value FROM system.config WHERE name = 'audit_rules'"))[0].value)
        assert after == before
        expected_entries = [
            AuditEntry(
                category="DML", cl="ONE", error=False, ks="rules_update_ks",
                statement="INSERT INTO rules_update_ks.tbl_c (id, v) VALUES (2, 'c2')",
                table="tbl_c", user="anonymous")
        ]
        with self.assert_entries_were_added(session, expected_entries):
            session.execute("INSERT INTO rules_update_ks.tbl_b (id, v) VALUES (4, 'b4')")
            session.execute("INSERT INTO rules_update_ks.tbl_c (id, v) VALUES (2, 'c2')")

    async def _test_audit_rules_sink_routing(self):
        """Verify that matching rules route events only to their sinks."""
        rules = [
            {
                "sinks": ["table"],
                "categories": ["DML"],
                "qualified_table_names": ["route_ks.table_sink"],
                "roles": ["*"],
            },
            {
                "sinks": ["syslog"],
                "categories": ["DML"],
                "qualified_table_names": ["route_ks.syslog_sink"],
                "roles": ["*"],
            },
            {
                "sinks": ["table", "syslog"],
                "categories": ["DML"],
                "qualified_table_names": ["route_ks.both_sinks"],
                "roles": ["*"],
            },
        ]
        audit_settings = {
            "audit": "table,syslog",
            "audit_categories": "",
            "audit_keyspaces": "",
            "audit_tables": "",
            "audit_rules": rules,
        }
        with AuditBackendComposite(socket_path=syslog_socket_path, backend_classes=(AuditBackendTable, AuditBackendSyslog)) as helper:
            session = await self.prepare(helper=helper, audit_settings=audit_settings, create_keyspace=False)
            session.execute(
                "CREATE KEYSPACE route_ks "
                "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
                " AND tablets = {'enabled': false}"
            )
            for table in ["table_sink", "syslog_sink", "both_sinks", "no_sink"]:
                session.execute(f"CREATE TABLE route_ks.{table} (id int PRIMARY KEY, v text)")

            self.helper.clear_audit_logs(session)

            logger.info("Verifying table-only audit rule sink routing")
            with self.assert_audit_entry_counts_by_mode_were_added(session, {"table": 1, "syslog": 0}):
                session.execute("INSERT INTO route_ks.table_sink (id, v) VALUES (1, 'table')")

            logger.info("Verifying syslog-only audit rule sink routing")
            with self.assert_audit_entry_counts_by_mode_were_added(session, {"table": 0, "syslog": 1}):
                session.execute("INSERT INTO route_ks.syslog_sink (id, v) VALUES (1, 'syslog')")

            logger.info("Verifying combined audit rule sink routing")
            with self.assert_audit_entry_counts_by_mode_were_added(session, {"table": 1, "syslog": 1}):
                session.execute("INSERT INTO route_ks.both_sinks (id, v) VALUES (1, 'both')")

            logger.info("Verifying non-matching table is not audited")
            with self.assert_audit_entry_counts_by_mode_were_added(session, {"table": 0, "syslog": 0}):
                session.execute("INSERT INTO route_ks.no_sink (id, v) VALUES (1, 'none')")

    async def _test_audit_rules_role_filtering(self):
        """Verify that audit_rules use the authenticated role for matching."""
        rules = [
            {
                "sinks": ["table"],
                "categories": ["DML"],
                "qualified_table_names": ["role_ks.tbl"],
                "roles": ["audit_user"],
            }
        ]
        session = await self.prepare(user="cassandra", password="cassandra", audit_settings={
            "audit": "table",
            "audit_categories": "",
            "audit_keyspaces": "",
            "audit_tables": "",
            "audit_rules": rules,
        }, create_keyspace=False)

        session.execute(
            "CREATE KEYSPACE role_ks "
            "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
            " AND tablets = {'enabled': false}"
        )
        session.execute("CREATE TABLE role_ks.tbl (id int PRIMARY KEY, v text)")
        session.execute("CREATE ROLE audit_user WITH PASSWORD = 'audit_user' AND LOGIN = true")
        session.execute("CREATE ROLE other_user WITH PASSWORD = 'other_user' AND LOGIN = true")
        session.execute("GRANT MODIFY ON role_ks.tbl TO audit_user")
        session.execute("GRANT MODIFY ON role_ks.tbl TO other_user")

        servers = await self.manager.running_servers()
        for srv in servers:
            await read_barrier(self.manager.api, srv.ip_addr)

        audit_session = await self.manager.get_cql_exclusive(
            servers[0], auth_provider=PlainTextAuthProvider(username="audit_user", password="audit_user"))
        audit_session.get_execution_profile(EXEC_PROFILE_DEFAULT).consistency_level = ConsistencyLevel.ONE
        other_session = await self.manager.get_cql_exclusive(
            servers[0], auth_provider=PlainTextAuthProvider(username="other_user", password="other_user"))
        other_session.get_execution_profile(EXEC_PROFILE_DEFAULT).consistency_level = ConsistencyLevel.ONE

        self.execute_and_validate_new_audit_entry(
            audit_session,
            "INSERT INTO role_ks.tbl (id, v) VALUES (1, 'audited')",
            category="DML",
            table="tbl",
            ks="role_ks",
            user="audit_user",
            session_for_audit_entry_validation=session,
        )

        logger.info("Verifying DML by other_user is NOT audited")
        other_session.execute("INSERT INTO role_ks.tbl (id, v) VALUES (2, 'ignored')")
        logger.info("Flushing audit pipeline with a known-auditable statement")
        expected = [AuditEntry(category="DML", cl="ONE", error=False, ks="role_ks",
                               statement="INSERT INTO role_ks.tbl (id, v) VALUES (3, 'fence')",
                               table="tbl", user="audit_user")]
        with self.assert_entries_were_added(session, expected):
            audit_session.execute("INSERT INTO role_ks.tbl (id, v) VALUES (3, 'fence')")

    async def _test_audit_rules_cache_notifications(self):
        """Verify that role and schema changes update audit rule caches."""
        rules = [
            {
                "sinks": ["table"],
                "categories": ["DML"],
                "qualified_table_names": ["notify_ks.*"],
                "roles": ["cassandra"],
            }
        ]
        session = await self.prepare(user="cassandra", password="cassandra", audit_settings={
            "audit": "table",
            "audit_categories": "",
            "audit_keyspaces": "",
            "audit_tables": "",
            "audit_rules": rules,
        }, create_keyspace=False, rf=2)
        logs = [await self.manager.server_open_log(srv.server_id) for srv in await self.manager.running_servers()]

        logger.info("Creating audit_reader and waiting for audit cache notifications")
        marks = [await log.mark() for log in logs]
        session.execute("CREATE ROLE audit_reader")
        for log, mark in zip(logs, marks):
            await log.wait_for("Audit: known role added: audit_reader", from_mark=mark, timeout=30)

        logger.info("Altering audit_reader and waiting for audit cache notifications")
        marks = [await log.mark() for log in logs]
        session.execute("ALTER ROLE audit_reader WITH PASSWORD = 'newpass'")
        for log, mark in zip(logs, marks):
            await log.wait_for("Audit: known role added: audit_reader", from_mark=mark, timeout=30)

        session.execute(
            "CREATE KEYSPACE IF NOT EXISTS notify_ks "
            "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"
            " AND tablets = {'enabled': false}"
        )

        logger.info("Creating matching table and waiting for audit table cache notifications")
        marks = [await log.mark() for log in logs]
        session.execute("CREATE TABLE notify_ks.audited_tbl (id int PRIMARY KEY, v text)")
        for log, mark in zip(logs, marks):
            await log.wait_for("Audit: table notify_ks.audited_tbl created, adding to known tables", from_mark=mark, timeout=30)

        self.execute_and_validate_new_audit_entry(
            session,
            "INSERT INTO notify_ks.audited_tbl (id, v) VALUES (1, 'test')",
            category="DML",
            table="audited_tbl",
            ks="notify_ks",
            user="cassandra",
        )

        logger.info("Dropping matching table and waiting for audit table cache notifications")
        marks = [await log.mark() for log in logs]
        session.execute("DROP TABLE notify_ks.audited_tbl")
        for log, mark in zip(logs, marks):
            await log.wait_for("Audit: table notify_ks.audited_tbl dropped, removing from known tables", from_mark=mark, timeout=30)

        logger.info("Dropping audit_reader and waiting for audit cache notifications")
        marks = [await log.mark() for log in logs]
        session.execute("DROP ROLE audit_reader")
        for log, mark in zip(logs, marks):
            await log.wait_for("Audit: known role removed: audit_reader", from_mark=mark, timeout=30)

    async def _test_audit_rules_cache_notifications_mv(self):
        """Verify that materialized view create/drop updates the audit rule cache."""
        rules = [
            {
                "sinks": ["table"],
                "categories": ["DML", "QUERY"],
                "qualified_table_names": ["mv_notify_ks.*"],
                "roles": ["cassandra"],
            }
        ]
        session = await self.prepare(user="cassandra", password="cassandra", audit_settings={
            "audit": "table",
            "audit_categories": "",
            "audit_keyspaces": "",
            "audit_tables": "",
            "audit_rules": rules,
        }, create_keyspace=False, rf=2)
        logs = [await self.manager.server_open_log(srv.server_id) for srv in await self.manager.running_servers()]

        session.execute(
            "CREATE KEYSPACE IF NOT EXISTS mv_notify_ks "
            "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"
            " AND tablets = {'enabled': false}"
        )
        session.execute("CREATE TABLE mv_notify_ks.base_tbl (id int PRIMARY KEY, v text)")

        logger.info("Creating materialized view and waiting for audit table cache notification")
        marks = [await log.mark() for log in logs]
        session.execute(
            "CREATE MATERIALIZED VIEW mv_notify_ks.mv_tbl AS "
            "SELECT id, v FROM mv_notify_ks.base_tbl WHERE v IS NOT NULL AND id IS NOT NULL "
            "PRIMARY KEY (v, id)"
        )
        for log, mark in zip(logs, marks):
            await log.wait_for("Audit: table mv_notify_ks.mv_tbl created, adding to known tables", from_mark=mark, timeout=30)

        logger.info("Verifying that a query on the materialized view is audited")
        session.execute("INSERT INTO mv_notify_ks.base_tbl (id, v) VALUES (1, 'hello')")
        self.execute_and_validate_new_audit_entry(
            session,
            "SELECT * FROM mv_notify_ks.mv_tbl",
            category="QUERY",
            table="mv_tbl",
            ks="mv_notify_ks",
            user="cassandra",
        )

        logger.info("Dropping materialized view and waiting for audit table cache notification")
        marks = [await log.mark() for log in logs]
        session.execute("DROP MATERIALIZED VIEW mv_notify_ks.mv_tbl")
        for log, mark in zip(logs, marks):
            await log.wait_for("Audit: table mv_notify_ks.mv_tbl dropped, removing from known tables", from_mark=mark, timeout=30)

    async def _test_audit_rules_sink_mismatch_warning(self):
        """Verify that rule sinks must be enabled by the global audit config."""
        rules = [
            {
                "sinks": ["syslog"],
                "categories": ["DML"],
                "qualified_table_names": ["mismatch_ks.*"],
                "roles": ["*"],
            }
        ]
        await self.prepare(audit_settings={
            "audit": "table",
            "audit_categories": "",
            "audit_keyspaces": "",
            "audit_tables": "",
            "audit_rules": [],
        }, create_keyspace=False)
        srv = (await self.manager.running_servers())[0]
        server_log = await self.manager.server_open_log(srv.server_id)
        log_mark = await server_log.mark()
        await self.manager.server_update_config(srv.server_id, "audit_rules", rules)
        await server_log.wait_for(
            "Audit rule 0 references sink 'syslog' but the global 'audit' config does not enable it",
            from_mark=log_mark,
            timeout=30)

# AuditBackendTable, no auth, rf=1

# Run the behavioral audit tests under both the legacy
# audit_categories/keyspaces/tables config and an equivalent audit_rules
# config, so the granular rules path is verified to produce the same results.
verify_legacy_and_rules = pytest.mark.parametrize("rules_mode", [
    pytest.param(False, id="legacy"),
    pytest.param(True, id="rules"),
])


@verify_legacy_and_rules
async def test_audit_table_noauth(manager: ScyllaClusterManager, rules_mode: bool):
    """Table backend, no auth, single node — groups all tests that share this config."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    await t._test_using_non_existent_keyspace(AuditBackendTable)
    await t._test_audit_keyspace(AuditBackendTable)
    await t._test_audit_keyspace_extra_parameter(AuditBackendTable)
    await t._test_audit_keyspace_many_ks(AuditBackendTable)
    await t._test_audit_keyspace_table_not_exists(AuditBackendTable)
    await t._test_audit_audit_ks()
    await t._test_audit_table()
    await t._test_audit_table_extra_parameter()
    await t._test_audit_table_audit_keyspaces_empty()
    await t._test_audit_table_no_ks()
    await t._test_audit_categories_part1()
    await t._test_audit_categories_part2(AuditBackendTable)
    await t._test_audit_categories_part3(AuditBackendTable)
    await t._test_categories()
    await t._test_negative_audit_records_query()
    await t._test_negative_audit_records_anonymous()
    await t._test_prepare(AuditBackendTable)
    await t._test_batch(AuditBackendTable)
    await t._test_batch_native_protocol(AuditBackendTable)
    await t._test_empty_keyspace_ddl(AuditBackendTable)


# AuditBackendTable, auth (cassandra), rf=1

@verify_legacy_and_rules
async def test_audit_table_auth(manager: ScyllaClusterManager, rules_mode: bool):
    """Table backend, auth enabled, single node."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    await t._test_user_password_masking(AuditBackendTable)
    await t._test_negative_audit_records_auth()
    await t._test_negative_audit_records_auth_no_login()
    await t._test_negative_audit_records_admin()
    await t._test_negative_audit_records_dml()
    await t._test_negative_audit_records_dcl()
    await t._test_role_password_masking(AuditBackendTable)
    await t._test_login()
    await t._test_cassandra_login()
    await t._test_permissions(AuditBackendTable)


# AuditBackendTable, auth (cassandra), rf=3

@verify_legacy_and_rules
async def test_audit_table_auth_multinode(manager: ScyllaClusterManager, rules_mode: bool):
    """Table backend, auth enabled, multi-node (rf=3)."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    await t._test_negative_audit_records_ddl()


# AuditBackendTable, standalone / special config

async def test_audit_type_none_standalone(manager: ScyllaClusterManager):
    """audit=None — verify no auditing occurs."""
    await CQLAuditTester(manager)._test_audit_type_none()


async def test_audit_type_invalid_standalone(manager: ScyllaClusterManager):
    """audit=invalid — server should fail to start."""
    await CQLAuditTester(manager)._test_audit_type_invalid()


async def test_composite_audit_type_invalid_standalone(manager: ScyllaClusterManager):
    """audit=table,syslog,invalid — server should fail to start."""
    await CQLAuditTester(manager)._test_composite_audit_type_invalid()


async def test_audit_empty_settings_standalone(manager: ScyllaClusterManager):
    """audit=none — verify no auditing occurs."""
    await CQLAuditTester(manager)._test_audit_empty_settings()


async def test_composite_audit_empty_settings_standalone(manager: ScyllaClusterManager):
    """audit=table,syslog,none — verify no auditing occurs."""
    await CQLAuditTester(manager)._test_composite_audit_empty_settings()


async def test_audit_categories_invalid_standalone(manager: ScyllaClusterManager):
    """Invalid audit_categories — server should fail to start."""
    await CQLAuditTester(manager)._test_audit_categories_invalid()


# No verify_legacy_and_rules, because it's a replica failure test, so it's enough to test it in one mode
async def test_insert_failure_standalone(manager: ScyllaClusterManager):
    """7-node topology, audit=table, no auth — standalone due to unique topology."""
    await CQLAuditTester(manager)._test_insert_failure_doesnt_report_success()


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_audit_write_timeout_follows_write_request_timeout(manager: ScyllaClusterManager):
    """An audit write gets as long as a client write before it times out (SCYLLADB-5625)."""
    server = await manager.server_add(config={
        "audit": "table",
        "authenticator": "AllowAllAuthenticator",
        "authorizer": "AllowAllAuthorizer",
        "write_request_timeout_in_ms": 20000,
    })
    cql, _ = await manager.get_ready_cql([server])

    async def write_timeouts() -> float:
        metrics = await manager.metrics.query(server.ip_addr)
        return metrics.get("scylla_storage_proxy_coordinator_write_timeouts") or 0

    timeouts_before = await write_timeouts()

    await manager.api.enable_injection(server.ip_addr, "database_apply", one_shot=False,
                                       parameters={"ks_name": "audit", "cf_name": "audit_log", "what": "wait"})
    statement = cql.run_async("LIST ALL SERVICE LEVELS")
    await manager.api.wait_for_injection_enter(server.ip_addr, "database_apply")
    logger.info("Holding the audit write past the 5s audit write timeout floor")
    await asyncio.sleep(6)
    # the statement can't finish while the injection holds its audit write
    assert not statement.done()
    await manager.api.disable_injection(server.ip_addr, "database_apply")
    await statement
    assert await write_timeouts() == timeouts_before


@verify_legacy_and_rules
async def test_service_level_statements_standalone(manager: ScyllaClusterManager, rules_mode: bool):
    """audit=table, auth, cmdline=--smp 1 — standalone due to special cmdline."""
    await CQLAuditTester(manager, rules_mode=rules_mode)._test_service_level_statements()


@verify_legacy_and_rules
async def test_audit_maintenance_socket_user_creation(manager: ScyllaClusterManager, rules_mode: bool):
    """Verify that creating a superuser via the maintenance socket is audited."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    await t._test_audit_maintenance_socket_user_creation(manager, AuditBackendTable)
    Syslog = functools.partial(AuditBackendSyslog, socket_path=syslog_socket_path)
    await t._test_audit_maintenance_socket_user_creation(manager, Syslog)
    await t._test_audit_maintenance_socket_user_creation(manager, AuditBackendRfc5424)


# AuditBackendSyslog, no auth, rf=1

@verify_legacy_and_rules
async def test_audit_syslog_noauth(manager: ScyllaClusterManager, rules_mode: bool):
    """Syslog backend, no auth, single node."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    Syslog = functools.partial(AuditBackendSyslog, socket_path=syslog_socket_path)
    await t._test_using_non_existent_keyspace(Syslog)
    await t._test_audit_keyspace(Syslog)
    await t._test_audit_keyspace_extra_parameter(Syslog)
    await t._test_audit_keyspace_many_ks(Syslog)
    await t._test_audit_keyspace_table_not_exists(Syslog)
    await t._test_audit_categories_part2(Syslog)
    await t._test_audit_categories_part3(Syslog)
    await t._test_prepare(Syslog)
    await t._test_batch(Syslog)
    await t._test_batch_native_protocol(Syslog)
    await t._test_empty_keyspace_ddl(Syslog)


# AuditBackendSyslog, auth, rf=1

@verify_legacy_and_rules
async def test_audit_syslog_auth(manager: ScyllaClusterManager, rules_mode: bool):
    """Syslog backend, auth enabled, single node."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    Syslog = functools.partial(AuditBackendSyslog, socket_path=syslog_socket_path)
    await t._test_user_password_masking(Syslog)
    await t._test_role_password_masking(Syslog)
    await t._test_permissions(Syslog)


# AuditBackendComposite, no auth, rf=1

@verify_legacy_and_rules
async def test_audit_composite_noauth(manager: ScyllaClusterManager, rules_mode: bool):
    """Composite backend (table+syslog+rfc5424), no auth, single node."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    Composite = functools.partial(AuditBackendComposite, socket_path=syslog_socket_path)
    await t._test_using_non_existent_keyspace(Composite)
    await t._test_audit_keyspace(Composite)
    await t._test_audit_keyspace_extra_parameter(Composite)
    await t._test_audit_keyspace_many_ks(Composite)
    await t._test_audit_keyspace_table_not_exists(Composite)
    await t._test_audit_categories_part2(Composite)
    await t._test_audit_categories_part3(Composite)
    await t._test_prepare(Composite)
    await t._test_batch(Composite)
    await t._test_batch_native_protocol(Composite)
    await t._test_empty_keyspace_ddl(Composite)


# AuditBackendComposite, auth, rf=1

@verify_legacy_and_rules
async def test_audit_composite_auth(manager: ScyllaClusterManager, rules_mode: bool):
    """Composite backend (table+syslog+rfc5424), auth enabled, single node."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    Composite = functools.partial(AuditBackendComposite, socket_path=syslog_socket_path)
    await t._test_user_password_masking(Composite)
    await t._test_role_password_masking(Composite)
    await t._test_permissions(Composite)


@verify_legacy_and_rules
async def test_audit_rfc5424_noauth(manager: ScyllaClusterManager, rules_mode: bool):
    """RFC 5424 backend, no auth, single node."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    await t._test_using_non_existent_keyspace(AuditBackendRfc5424)
    await t._test_audit_keyspace(AuditBackendRfc5424)
    await t._test_audit_keyspace_extra_parameter(AuditBackendRfc5424)
    await t._test_audit_keyspace_many_ks(AuditBackendRfc5424)
    await t._test_audit_keyspace_table_not_exists(AuditBackendRfc5424)
    await t._test_audit_categories_part2(AuditBackendRfc5424)
    await t._test_audit_categories_part3(AuditBackendRfc5424)
    await t._test_prepare(AuditBackendRfc5424)
    await t._test_batch(AuditBackendRfc5424)
    await t._test_batch_native_protocol(AuditBackendRfc5424)
    await t._test_empty_keyspace_ddl(AuditBackendRfc5424)


@verify_legacy_and_rules
async def test_audit_table_and_rfc5424_noauth(manager: ScyllaClusterManager, rules_mode: bool):
    """Composite backend (table+rfc5424), no auth, single node."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    TableAndRfc5424 = functools.partial(AuditBackendComposite, backend_classes=(AuditBackendTable, AuditBackendRfc5424))
    await t._test_audit_keyspace(TableAndRfc5424)
    await t._test_audit_categories_part2(TableAndRfc5424)
    await t._test_batch(TableAndRfc5424)


@verify_legacy_and_rules
async def test_audit_syslog_and_rfc5424_noauth(manager: ScyllaClusterManager, rules_mode: bool):
    """Composite backend (syslog+rfc5424), no auth, single node."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    SyslogAndRfc5424 = functools.partial(AuditBackendComposite, socket_path=syslog_socket_path, backend_classes=(AuditBackendSyslog, AuditBackendRfc5424))
    await t._test_audit_keyspace(SyslogAndRfc5424)
    await t._test_audit_categories_part2(SyslogAndRfc5424)
    await t._test_batch(SyslogAndRfc5424)


@verify_legacy_and_rules
async def test_audit_rfc5424_auth(manager: ScyllaClusterManager, rules_mode: bool):
    """RFC 5424 backend, auth enabled, single node."""
    t = CQLAuditTester(manager, rules_mode=rules_mode)
    await t._test_user_password_masking(AuditBackendRfc5424)
    await t._test_role_password_masking(AuditBackendRfc5424)
    await t._test_permissions(AuditBackendRfc5424)


async def test_audit_rfc5424_mutual_tls(manager: ScyllaClusterManager):
    """RFC 5424 backend over TLS, with a client certificate, no auth, single node."""
    t = CQLAuditTester(manager)
    await t._test_audit_keyspace(AuditBackendRfc5424MutualTls)
    await t._test_batch(AuditBackendRfc5424MutualTls)


async def test_audit_rfc5424_multiline_query(manager: ScyllaClusterManager):
    """A query with quotes, backslashes and a line break reaches the syslog server
    of the rfc5424 sink as one line, from which it is read back unchanged."""
    t = CQLAuditTester(manager)
    with AuditBackendRfc5424() as helper:
        session = await t.prepare(helper=helper)
        session.execute("CREATE TABLE ks.t (p int PRIMARY KEY, v text)")
        query = "INSERT INTO ks.t (p, v) VALUES (1, 'a \"quoted\"\nmultiline\\value')"
        with t.assert_entries_were_added(session, [AuditEntry(category="DML", cl="ONE", error=False, ks="ks", statement=query, table="t", user="anonymous")]):
            session.execute(query)


async def test_audit_rfc5424_server_starts_late(manager: ScyllaClusterManager):
    """Audit messages reach a syslog server that starts after the node."""
    # A bound socket that does not listen yet refuses connections, and keeps the port for later.
    reserved = socket.socket()
    listener = None
    try:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
        helper = AuditBackendRfc5424()
        helper.listener = types.SimpleNamespace(address=f"127.0.0.1:{port}")
        await CQLAuditTester(manager).prepare_audit_server(helper, {"audit": "rfc5424", "audit_categories": "DDL", "audit_keyspaces": "ks"})
        cql = manager.get_cql()
        logger.info("Running an audited statement while nothing listens")
        cql.execute("DROP KEYSPACE IF EXISTS ks")

        listener = helper.listener = Rfc5424Listener(reserved)
        query = "CREATE KEYSPACE IF NOT EXISTS ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"

        def audited() -> bool:
            cql.execute(query)
            rows = helper.get_audit_log_dict(cql, ConsistencyLevel.ONE)["rfc5424"]
            return any(row.operation == query for row in rows)

        logger.info("Waiting for the audit message of a statement to reach the syslog server")
        wait_for(audited, step=0.5, timeout=60)
    finally:
        if listener:
            listener.shutdown()
        reserved.close()


async def test_audit_rfc5424_invalid_config_standalone(manager: ScyllaClusterManager, tmp_path):
    """A new node with an invalid audit_rfc5424_address or audit_rfc5424_encryption_options, or with files that do not load, stops before it joins the cluster."""
    make_tls_certificates(str(tmp_path))
    (tmp_path / "malformed.pem").write_text("not a certificate\n")

    def tls(**options: str | None) -> dict[str, Any]:
        return {"audit_rfc5424_address": "127.0.0.1:514", "audit_rfc5424_encryption_options": {"enabled": "true", **options}}

    invalid_option = "Bad configuration: invalid 'audit_rfc5424_encryption_options': "
    unloadable_files = "Bad configuration: cannot load the files of 'audit_rfc5424_encryption_options'"
    invalid_settings = [
        ({"audit_rfc5424_address": "tcp://127.0.0.1:514"},
         r"Bad configuration: invalid 'audit_rfc5424_address' \"tcp://127.0.0.1:514\": expected <host>:<port>, without a scheme"),
        ({"audit_rfc5424_address": ""}, "Bad configuration: 'audit' includes rfc5424, but 'audit_rfc5424_address' is not set"),
        ({"audit_rfc5424_address": "127.0.0.1:514", "audit_rfc5424_encryption_options": None},
         "bad conversion : audit_rfc5424_encryption_options"),
        (tls(truststore="/nonexistent/ca.pem"), invalid_option + 'cannot read the truststore "/nonexistent/ca.pem"'),
        (tls(certificate=f"{tmp_path}/client.pem"), invalid_option + "'certificate' and 'keyfile' must be set together"),
        (tls(certificate=f"{tmp_path}/client.pem", keyfile=None), "bad conversion : audit_rfc5424_encryption_options"),
        (tls(priority_string="NOT-A-PRIORITY"), invalid_option + "'priority_string' is invalid"),
        (tls(certificate=f"{tmp_path}/client.pem", keyfile=f"{tmp_path}/server.key"), unloadable_files),
        (tls(certificate=f"{tmp_path}/malformed.pem", keyfile=f"{tmp_path}/client.key"), unloadable_files),
    ]

    await manager.server_add()
    cql = manager.get_cql()
    members_query = "SELECT host_id FROM system.topology WHERE key = 'topology'"
    members = cql.execute(members_query).all()
    for settings, expected_error in invalid_settings:
        logger.info("Starting a node with %s", settings)
        await manager.server_add(config={"audit": "rfc5424", "audit_categories": "DDL", **settings}, expected_error=expected_error)
        current_members = cql.execute(members_query).all()
        assert current_members == members


_syslog = functools.partial(AuditBackendSyslog, socket_path=syslog_socket_path)
_composite = functools.partial(AuditBackendComposite, socket_path=syslog_socket_path)


@pytest.mark.parametrize("helper_class,config_changer", [
    pytest.param(AuditBackendTable, CQLAuditTester.AuditSighupConfigChanger, id="table-sighup"),
    pytest.param(AuditBackendTable, CQLAuditTester.AuditCqlConfigChanger, id="table-cql"),
    pytest.param(_syslog, CQLAuditTester.AuditSighupConfigChanger, id="syslog-sighup"),
    pytest.param(_syslog, CQLAuditTester.AuditCqlConfigChanger, id="syslog-cql"),
    pytest.param(_composite, CQLAuditTester.AuditSighupConfigChanger, id="composite-sighup"),
    pytest.param(_composite, CQLAuditTester.AuditCqlConfigChanger, id="composite-cql"),
    pytest.param(AuditBackendRfc5424, CQLAuditTester.AuditSighupConfigChanger, id="rfc5424-sighup"),
    pytest.param(AuditBackendRfc5424, CQLAuditTester.AuditCqlConfigChanger, id="rfc5424-cql"),
])
async def test_config_no_liveupdate(manager: ScyllaClusterManager, helper_class, config_changer):
    """Non-live audit config params (audit, audit_unix_socket_path, audit_rfc5424_address, audit_rfc5424_encryption_options) must be unmodifiable."""
    await CQLAuditTester(manager)._test_config_no_liveupdate(helper_class, config_changer)


@pytest.mark.parametrize("helper_class,config_changer", [
    pytest.param(AuditBackendTable, CQLAuditTester.AuditSighupConfigChanger, id="table-sighup"),
    pytest.param(AuditBackendTable, CQLAuditTester.AuditCqlConfigChanger, id="table-cql"),
    pytest.param(_syslog, CQLAuditTester.AuditSighupConfigChanger, id="syslog-sighup"),
    pytest.param(_syslog, CQLAuditTester.AuditCqlConfigChanger, id="syslog-cql"),
    pytest.param(_composite, CQLAuditTester.AuditSighupConfigChanger, id="composite-sighup"),
    pytest.param(_composite, CQLAuditTester.AuditCqlConfigChanger, id="composite-cql"),
    pytest.param(AuditBackendRfc5424, CQLAuditTester.AuditSighupConfigChanger, id="rfc5424-sighup"),
    pytest.param(AuditBackendRfc5424, CQLAuditTester.AuditCqlConfigChanger, id="rfc5424-cql"),
])
async def test_config_liveupdate(manager: ScyllaClusterManager, helper_class, config_changer):
    """Live-updatable audit config params (categories, keyspaces, tables) must be modifiable at runtime."""
    await CQLAuditTester(manager)._test_config_liveupdate(helper_class, config_changer)


@pytest.mark.parametrize("helper_class", [
    pytest.param(AuditBackendTable, id="table"),
    pytest.param(_syslog, id="syslog"),
    pytest.param(_composite, id="composite"),
    pytest.param(AuditBackendRfc5424, id="rfc5424"),
])
async def test_parallel_syslog_audit(manager: ScyllaClusterManager, helper_class):
    """Cluster must not fail when multiple queries are audited in parallel."""
    await CQLAuditTester(manager)._test_parallel_syslog_audit(helper_class)

async def test_upgrade_preserves_ddl_audit_for_tables(
        manager: ScyllaClusterManager,
        scylla_2025_1: ScyllaVersionDescription,
        scylla_binary: Path):
    """Verify that upgrading from 2025.1 to master preserves DDL auditing
    for table-scoped audit configurations (SCYLLADB-1155).
    """
    keyspace = "test_audit_upgrade_ks"
    table = "audited_tbl"
    fq_table = f"{keyspace}.{table}"

    audit_settings = {
        "audit": "table",
        "audit_tables": fq_table,
        "audit_keyspaces": keyspace,
    }

    logger.info("Starting server with version 2025.1 and DDL audit config")
    server = await manager.server_add(
        version=scylla_2025_1,
        config=audit_settings,
    )
    cql, _ = await manager.get_ready_cql([server])

    await cql.run_async(
        f"CREATE KEYSPACE IF NOT EXISTS {keyspace}"
        f" WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}")
    await cql.run_async(f"CREATE TABLE {fq_table} (pk int PRIMARY KEY, v int)")

    t = CQLAuditTester(manager, helper=AuditBackendTable())
    t.server_addresses = [server.ip_addr]
    cql.get_execution_profile(EXEC_PROFILE_DEFAULT).consistency_level = ConsistencyLevel.ONE

    logger.info("Verifying DDL is audited before upgrade (2025.1)")
    t.helper.clear_audit_logs(cql)
    t.execute_and_validate_new_audit_entry(
        cql,
        f"ALTER TABLE {fq_table} ADD v2 int",
        category="DDL",
        table=table,
        ks=keyspace,
    )

    logger.info("Upgrading server to current binary")
    await manager.server_change_version(server.server_id, scylla_binary)
    cql, _ = await manager.get_ready_cql([server])
    cql.get_execution_profile(EXEC_PROFILE_DEFAULT).consistency_level = ConsistencyLevel.ONE

    logger.info("Verifying DDL is audited after upgrade (master)")
    t.helper.clear_audit_logs(cql)
    t.execute_and_validate_new_audit_entry(
        cql,
        f"ALTER TABLE {fq_table} ADD v3 int",
        category="DDL",
        table=table,
        ks=keyspace,
    )


async def test_audit_rules(manager: ScyllaClusterManager):
    """Behaviors specific to audit_rules that the legacy config cannot express."""
    await CQLAuditTester(manager)._test_audit_rules_matching()
    await CQLAuditTester(manager)._test_audit_rules_liveupdate()
    await CQLAuditTester(manager)._test_audit_rules_sink_routing()
    await CQLAuditTester(manager)._test_audit_rules_sink_mismatch_warning()


async def test_audit_rules_with_auth(manager: ScyllaClusterManager):
    """audit_rules behaviors that require authentication: role filtering and cache notifications."""
    await CQLAuditTester(manager)._test_audit_rules_role_filtering()
    await CQLAuditTester(manager)._test_audit_rules_auth_with_empty_tables()
    await CQLAuditTester(manager)._test_audit_rules_cache_notifications()
    await CQLAuditTester(manager)._test_audit_rules_cache_notifications_mv()


# Alternator audit regression test

async def test_alternator_basic_ops_audit_disabled(manager: ScyllaClusterManager):
    # Basic Alternator operations must not crash when audit is disabled.
    config = alternator_config | {'audit': 'none'}
    server = await manager.server_add(config=config)
    alternator = get_alternator(server.ip_addr)
    client = alternator.meta.client

    table_name = unique_table_name()
    try:
        # DDL: CreateTable
        table = alternator.create_table(
            TableName=table_name,
            BillingMode='PAY_PER_REQUEST',
            KeySchema=[
                {'AttributeName': 'p', 'KeyType': 'HASH'},
                {'AttributeName': 'c', 'KeyType': 'RANGE'},
            ],
            AttributeDefinitions=[
                {'AttributeName': 'p', 'AttributeType': 'S'},
                {'AttributeName': 'c', 'AttributeType': 'S'},
            ],
        )
        # DML: PutItem
        table.put_item(Item={'p': 'pk0', 'c': 'ck0', 'v': 'val0'})
        # DML: UpdateItem
        table.update_item(
            Key={'p': 'pk0', 'c': 'ck0'},
            AttributeUpdates={'v': {'Value': 'updated0', 'Action': 'PUT'}},
        )
        # QUERY: GetItem — verify data correctness
        resp = table.get_item(Key={'p': 'pk0', 'c': 'ck0'}, ConsistentRead=True)
        assert resp['Item']['v'] == 'updated0'
        # QUERY: Query
        qr = table.query(
            KeyConditionExpression='p = :p',
            ExpressionAttributeValues={':p': 'pk0'},
            ConsistentRead=True,
        )
        assert qr['Count'] >= 1
        # QUERY: Scan
        sr = table.scan(ConsistentRead=True)
        assert sr['Count'] >= 1
        # DML: DeleteItem
        table.delete_item(Key={'p': 'pk0', 'c': 'ck0'})
        # Verify deletion
        resp = table.get_item(Key={'p': 'pk0', 'c': 'ck0'}, ConsistentRead=True)
        assert 'Item' not in resp
    finally:
        try:
            client.delete_table(TableName=table_name)
        except ClientError:
            pass


async def test_alternator_batch_audit_username_composite_sink(manager: ScyllaClusterManager):
    """Reproduces #33351: when an Alternator batch request is audited to the
    table sink together with other sinks, every audit entry must carry the name
    of the authenticated user. The table entry is written first, asynchronously,
    so the syslog entry is written after audit::log() has returned, and it
    used to read the user name from a temporary already destroyed by then.
    """
    sinks = AuditBackendComposite(socket_path=syslog_socket_path)
    config = alternator_config | AUTH_CONFIG | sinks.update_audit_settings({
        'audit': 'table',
        'audit_categories': '',
        'audit_keyspaces': '',
        'audit_tables': '',
    }) | {
        'alternator_enforce_authorization': True,
        'audit_rules': [{'sinks': sinks.audit_mode().split(','), 'categories': ['DML'],
                         'qualified_table_names': ['alternator_*.*'], 'roles': ['*']}],
    }
    servers = await manager.servers_add(1, config=config,
        driver_connect_opts={'auth_provider': PlainTextAuthProvider(username='cassandra', password='cassandra')})
    cql = manager.get_cql()
    # A name longer than 14 characters is not kept inline in the sstring, but
    # in a heap buffer. So without the fix, the syslog entry can't get the
    # right name by chance.
    user = 'alternator_audit_batch_user'
    cql.execute(f"CREATE ROLE {user} WITH PASSWORD = '{user}' AND LOGIN = true AND SUPERUSER = true")
    alternator = get_alternator(servers[0].ip_addr, user, await get_secret_key(cql, user))
    table = alternator.create_table(TableName=unique_table_name(), BillingMode='PAY_PER_REQUEST',
        KeySchema=[{'AttributeName': 'p', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'p', 'AttributeType': 'S'}])
    sinks.clear_audit_logs()

    table.meta.client.batch_write_item(RequestItems={table.name: [{'PutRequest': {'Item': {'p': 'batch_item'}}}]})

    def batch_usernames():
        logs = sinks.get_audit_log_dict(cql, ConsistencyLevel.ONE)
        usernames_by_sink = {}
        for sink, rows in logs.items():
            usernames = [row.username for row in rows if 'BatchWriteItem' in row.operation]
            if not usernames:
                return None
            usernames_by_sink[sink] = usernames
        return usernames_by_sink

    # Check that each sink has one entry of the batch, with the user's name.
    usernames_by_sink = wait_for(batch_usernames, timeout=60)
    for sink, usernames in usernames_by_sink.items():
        assert usernames == [user], sink
