#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
An unrecognised value of a TLS option must not silently turn the protection off.

The options in server_encryption_options and client_encryption_options are plain
strings, and the code that reads them has no branch for a value it does not know:
  - internode_encryption is compared with "all", "dc", "rack" and "transitional"
    exactly (main.cc); anything else, e.g. "ALL", leaves the default: no encryption;
  - "enabled" and "require_client_auth" go through utils::is_true() (db/config.hh),
    which accepts only "true" and "1" in any letter case; "yes" or "on" mean false.
The node starts without a warning in each case, so the operator who wrote such a
value believes that the traffic is encrypted or that peers are authenticated.

Every case below comes in two tests: a control with the documented value, which
shows that the probe sees the protection when it is on, and a reproducer with a
value the code does not recognise. The reproducers assert that the protection is
on, and fail today (marked xfail with the ticket). A fix may instead refuse to start
with such a value; the reproducers then need expected_error.
"""
import asyncio

import pytest

from test.cluster.security.probes import Outcome, cql_options, port_is_open, tls_handshake, tls_peer_is_accepted, wait_for_port
from test.pylib.internal_types import IPAddress
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

# The reproducers below fail until the ticket is fixed.
UNRECOGNISED_VALUE_IS_OFF = pytest.mark.xfail(
    strict=True, reason="SCYLLADB-7675: an unrecognised TLS option value silently means off")

STORAGE_PORT = 7000
SSL_STORAGE_PORT = 7001
CQL_PORT = 9042

# How long a plain-text OPTIONS request waits for SUPPORTED before the port counts as not serving it.
PLAINTEXT_ANSWER_TIMEOUT = 10

# The certificates the test harness gives every node.
NODE_CERTIFICATE = {
    "certificate": "conf/scylla.crt",
    "keyfile": "conf/scylla.key",
    "truststore": "conf/scyllacadb.pem",
}


def plaintext_cql_is_served(host: IPAddress, port: int) -> bool:
    """Sends a CQL OPTIONS request without TLS. True if the server answers it with SUPPORTED.

    False if the listener closes, stays silent or answers something else. A refused
    port raises: every caller has seen the port open, so a refusal is not the TLS
    listener at work.
    """
    outcome = cql_options(host, port, answer_timeout=PLAINTEXT_ANSWER_TIMEOUT)
    if outcome is Outcome.REFUSED:
        raise ConnectionRefusedError(f"CQL port {port} on {host} refused the connection")
    return outcome is Outcome.ANSWERED


async def start_with_internode_encryption(manager: ScyllaClusterManager, value: str) -> IPAddress:
    # server_add() returns when the node reports all its listeners ready, so a
    # closed port after it is the final state.
    server = await manager.server_add(server_encryption=value)
    return server.ip_addr


async def test_internode_encryption_all_closes_plaintext_port(manager: ScyllaClusterManager) -> None:
    """Control: with internode_encryption "all" the node does not listen on the plain-text messaging port."""
    host = await start_with_internode_encryption(manager, "all")
    assert not await asyncio.to_thread(port_is_open, host, STORAGE_PORT)


@UNRECOGNISED_VALUE_IS_OFF
async def test_internode_encryption_unrecognised_value_is_not_ignored(manager: ScyllaClusterManager) -> None:
    """Reproducer: internode_encryption "ALL" (upper case) starts the node with inter-node encryption off."""
    value = "ALL"
    host = await start_with_internode_encryption(manager, value)
    assert not await asyncio.to_thread(port_is_open, host, STORAGE_PORT), \
        f"internode_encryption: {value} was accepted without a warning and the node serves plain-text inter-node connections on port {STORAGE_PORT}"


async def start_with_require_client_auth(manager: ScyllaClusterManager, value: str) -> IPAddress:
    server = await manager.server_add(config={
        "server_encryption_options": {
            "internode_encryption": "all",
            "require_client_auth": value,
            **NODE_CERTIFICATE,
        },
    })
    return server.ip_addr


async def test_require_client_auth_true_rejects_peer_without_certificate(manager: ScyllaClusterManager) -> None:
    """Control: with require_client_auth "true" a peer that presents no certificate is rejected."""
    host = await start_with_require_client_auth(manager, "true")
    assert not await asyncio.to_thread(tls_peer_is_accepted, host, SSL_STORAGE_PORT)


@UNRECOGNISED_VALUE_IS_OFF
async def test_require_client_auth_unrecognised_value_is_not_ignored(manager: ScyllaClusterManager) -> None:
    """Reproducer: require_client_auth "yes" starts the node without inter-node client authentication."""
    value = "yes"
    host = await start_with_require_client_auth(manager, value)
    assert not await asyncio.to_thread(tls_peer_is_accepted, host, SSL_STORAGE_PORT), \
        f"require_client_auth: {value} was accepted without a warning and the node accepts an inter-node peer that presents no certificate"


async def start_with_client_encryption(manager: ScyllaClusterManager, value: str) -> IPAddress:
    # No separate TLS port is configured, so enabling TLS switches the standard CQL
    # port to TLS. The harness's driver speaks plain text and cannot be used here.
    server = await manager.server_add(connect_driver=False, config={
        "client_encryption_options": {
            "enabled": value,
            "certificate": NODE_CERTIFICATE["certificate"],
            "keyfile": NODE_CERTIFICATE["keyfile"],
        },
    })
    await wait_for_port(server.ip_addr, CQL_PORT)
    return server.ip_addr


async def test_client_encryption_enabled_true_serves_only_tls(manager: ScyllaClusterManager) -> None:
    """Control: with client_encryption_options.enabled "true" the CQL port speaks TLS and does not answer plain text."""
    host = await start_with_client_encryption(manager, "true")
    assert await asyncio.to_thread(tls_handshake, host, CQL_PORT) is Outcome.ANSWERED
    assert not await asyncio.to_thread(plaintext_cql_is_served, host, CQL_PORT)


@UNRECOGNISED_VALUE_IS_OFF
async def test_client_encryption_enabled_unrecognised_value_is_not_ignored(manager: ScyllaClusterManager) -> None:
    """Reproducer: client_encryption_options.enabled "yes" starts the node with a plain-text CQL port."""
    value = "yes"
    host = await start_with_client_encryption(manager, value)
    assert not await asyncio.to_thread(plaintext_cql_is_served, host, CQL_PORT), \
        f"client_encryption_options.enabled: {value} was accepted without a warning and the node serves CQL without TLS on port {CQL_PORT}"
