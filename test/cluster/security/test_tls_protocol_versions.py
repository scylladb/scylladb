#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Every TLS listener of a node agrees to TLS 1.3 and refuses TLS 1.2, by default and when
its priority_string option is given but empty.

Since the merge of #33814 (SCYLLADB-6893) the default GnuTLS priority string is
"SECURE128:-VERS-ALL:+VERS-TLS1.3:-GROUP-FFDHE2048" (db/config.hh, default_tls_priority),
TLS 1.3 only, and configure_tls_creds_builder() gives it to the inter-node, CQL and
Alternator listeners alike (db/config.cc:2437-2443; main.cc:1824,
transport/controller.cc:125, alternator/controller.cc:152). No other test asserts that a
listener refuses TLS 1.2: test/cqlpy/test_ssl.py::test_tls_versions and
test/alternator/test_https.py::test_tls_versions accept TLS 1.2 either agreed or refused
(and run only when those suites are started with TLS), and the inter-node listener has
no test of its TLS versions at all.

An empty priority_string replaces the default with "" (db/config.cc:2441-2443).
Seastar applies a priority only when the string is not empty (seastar/src/net/tls-impl.cc,
credentials_builder::apply_to), and a session without one keeps GnuTLS's default
priority, the system crypto policy (seastar/src/net/tls_gnutls.cc:485, :513-516), which
usually allows TLS 1.2. PR #34287 (SCYLLADB-7521, open on 2026-12-21) names this ("Until
now, an empty value fell back to the system crypto policy without any warning") and
makes an empty value mean the default; its test checks the parsing of the default
strings, not a listener.

The probe (test/cluster/security/probes.py:negotiated_tls_version) offers one version
only, and counts only the server's refusal alerts as a refusal; a client that cannot
offer the version raises.
"""
import asyncio
import logging
import pathlib
import ssl
from dataclasses import dataclass

import pytest

from test.cluster.security.certs import CertificateAuthority
from test.cluster.security.probes import negotiated_tls_version
from test.pylib.internal_types import IPAddress
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)

INTERNODE_TLS_PORT = 7001
CQL_TLS_PORT = 9142
ALTERNATOR_HTTPS_PORT = 8043


@dataclass(frozen=True)
class Listener:
    name: str
    option: str  # the scylla.yaml map of its TLS options
    port: int


LISTENERS = (
    Listener("internode", "server_encryption_options", INTERNODE_TLS_PORT),
    Listener("cql", "client_encryption_options", CQL_TLS_PORT),
    Listener("alternator", "alternator_encryption_options", ALTERNATOR_HTTPS_PORT),
)
BY_NAME = {listener.name: listener for listener in LISTENERS}


def node_config(tmp_path: pathlib.Path, empty_priority_for: str | None = None) -> dict:
    """TLS on all three listeners; `empty_priority_for` names the listener given priority_string: ""."""
    ca = CertificateAuthority(tmp_path, "ca")
    node = ca.issue("node")
    options = {
        "server_encryption_options": {"internode_encryption": "all", "truststore": str(ca.cert_path)},
        "client_encryption_options": {"enabled": True},
        "alternator_encryption_options": {},
    }
    for value in options.values():
        value.update({"certificate": str(node.cert_path), "keyfile": str(node.key_path)})
    if empty_priority_for:
        options[BY_NAME[empty_priority_for].option]["priority_string"] = ""
    return options | {
        # Without the plain ports set, setting the TLS ones leaves no plain-text CQL listener
        # (transport/controller.cc:107-118), and the test harness talks plain text on 9042.
        "native_transport_port": 9042,
        "native_shard_aware_transport_port": 19042,
        "native_transport_port_ssl": CQL_TLS_PORT,
        # Without it the shard-aware port 19042 would speak TLS (transport/controller.cc:138-144).
        "native_shard_aware_transport_port_ssl": 19142,
        "alternator_https_port": ALTERNATOR_HTTPS_PORT,
        "alternator_write_isolation": "only_rmw_uses_lwt",
    }


def assert_tls13_only(host: IPAddress, listener: Listener, when: str) -> None:
    # Control: the port speaks TLS, and the probe completes a handshake there.
    assert negotiated_tls_version(host, listener.port, ssl.TLSVersion.TLSv1_3) == "TLSv1.3", \
        f"{when}: the {listener.name} listener did not agree to TLS 1.3"
    agreed = negotiated_tls_version(host, listener.port, ssl.TLSVersion.TLSv1_2)
    assert agreed is None, f"{when}: the {listener.name} listener on port {listener.port} agreed to {agreed}"


async def test_tls12_refused_by_default(manager: ScyllaClusterManager, tmp_path):
    """Every TLS listener, the inter-node one included, refuses TLS 1.2 with the default priority string."""
    server = await manager.server_add(config=node_config(tmp_path))
    for listener in LISTENERS:
        await asyncio.to_thread(assert_tls13_only, server.ip_addr, listener, "default priority_string")


@pytest.mark.xfail(strict=True, reason="SCYLLADB-7521: an empty priority_string falls back to the system crypto policy")
@pytest.mark.parametrize("listener", BY_NAME)
async def test_empty_priority_string_does_not_allow_tls12(manager: ScyllaClusterManager, tmp_path, listener):
    """priority_string: "" on one listener must not bring back TLS 1.2 there, and leaves the other listeners alone."""
    server = await manager.server_add(config=node_config(tmp_path, empty_priority_for=listener))
    # The other listeners keep the default: each map goes through its own configure_tls_creds_builder() call.
    for other in LISTENERS:
        if other.name != listener:
            await asyncio.to_thread(assert_tls13_only, server.ip_addr, other, f'priority_string: "" on {listener} only')
    await asyncio.to_thread(assert_tls13_only, server.ip_addr, BY_NAME[listener], 'priority_string: ""')
