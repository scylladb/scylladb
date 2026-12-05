#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Large CQL requests, over plain and TLS connections. A request is accepted if
# it, with its overhead, fits in a shard's commitlog as a whole (#19472).

import ssl

import pytest
from cassandra import InvalidRequest, WriteFailure  # type: ignore
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT, NoHostAvailable, Session  # type: ignore
from cassandra.policies import WhiteListRoundRobinPolicy  # type: ignore

from test.pylib.driver_utils import safe_shutting_down
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

_TLS_PORT = 9143


async def _add_server(manager: ScyllaClusterManager, commitlog_total_mb: int, commitlog_segment_mb: int | None = None):
    config = {
        'commitlog_total_space_in_mb': commitlog_total_mb,
        # The manager's driver needs the plain ports; see test_auth_certificate_or_password.py.
        'native_transport_port': 9042,
        'native_shard_aware_transport_port': 19042,
        'native_transport_port_ssl': _TLS_PORT,
        'native_shard_aware_transport_port_ssl': 19142,
        'client_encryption_options': {
            'enabled': True,
            'certificate': 'conf/scylla.crt',
            'keyfile': 'conf/scylla.key',
        },
    }
    if commitlog_segment_mb:
        config['commitlog_segment_size_in_mb'] = commitlog_segment_mb
    # test_request_too_large's math needs 2 shards; CQL caps a request at a tenth of shard memory.
    return await manager.server_add(config=config, cmdline=['--smp', '2', '-m', '4G'])


def _make_cluster(host: str, tls: bool) -> Cluster:
    ssl_ctx = None
    if tls:
        # Negotiates the highest version the server allows (TLS 1.3 by default).
        ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ssl_ctx.check_hostname = False
        ssl_ctx.verify_mode = ssl.CERT_NONE
    profile = ExecutionProfile(load_balancing_policy=WhiteListRoundRobinPolicy([host]), request_timeout=120)
    return Cluster(execution_profiles={EXEC_PROFILE_DEFAULT: profile}, contact_points=[host],
                   port=_TLS_PORT if tls else 9042, ssl_context=ssl_ctx, protocol_version=4,
                   connect_timeout=30, control_connection_timeout=30,
                   shard_aware_options={'disable_shardaware_port': True})


def _create_table(session: Session) -> None:
    session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")
    session.execute("CREATE TABLE ks.t (id int PRIMARY KEY, s text)")


def _insert(session: Session, s: str) -> None:
    session.execute("INSERT INTO ks.t (id, s) VALUES (17, %s)", (s,))


def _select(session: Session) -> list:
    return session.execute("SELECT s FROM ks.t WHERE id = 17").all()


@pytest.mark.parametrize("tls", [False, True], ids=["plain", "tls"])
async def test_accepted_large_request(manager: ScyllaClusterManager, tls: bool):
    """A 30 MiB write that fits the commitlog is stored and read back."""
    server = await _add_server(manager, commitlog_total_mb=1024)
    with safe_shutting_down(_make_cluster(server.ip_addr, tls)) as cluster:
        session = cluster.connect()
        _create_table(session)
        long_string = "scylla" * 5 * 1024 * 1024
        _insert(session, long_string)
        assert _select(session)[0].s == long_string
        short_string = "scylla" * 1024 * 1024
        _insert(session, short_string)
        assert _select(session)[0].s == short_string


@pytest.mark.parametrize("tls", [False, True], ids=["plain", "tls"])
async def test_request_too_large(manager: ScyllaClusterManager, tls: bool):
    """A write too large for the commitlog fails, stores nothing, and leaves the node usable."""
    # 30 MiB per shard minus one 6 MiB segment caps a mutation at 24 MiB, below the 30 MiB string.
    server = await _add_server(manager, commitlog_total_mb=60, commitlog_segment_mb=6)
    manager.ignore_log_patterns.append(r"Could not write mutation ks:t.*std::invalid_argument.*Mutation.*is too large")
    with safe_shutting_down(_make_cluster(server.ip_addr, tls)) as cluster:
        session = cluster.connect()
        _create_table(session)
        with pytest.raises((NoHostAvailable, WriteFailure, InvalidRequest)):
            _insert(session, "scylla" * 5 * 1024 * 1024)
        log = await manager.server_open_log(server.server_id)
        assert await log.grep(r"Mutation of \d+ bytes is too large")
        assert not _select(session)
        short_string = "scylla" * 1024 * 1024
        _insert(session, short_string)
        assert _select(session)[0].s == short_string
