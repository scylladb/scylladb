#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Which plain-text listeners stay open when TLS is configured.

The documentation states more than every mode delivers:
  - docs/operating-scylla/security/node-node-encryption.rst:6:
      "Once enabled, all communication between the nodes is transmitted over TLS."
  - docs/operating-scylla/security/client-node-encryption.rst:5:
      "Once enabled, all communication between the client and the node is transmitted over TLS."
The same documents and the configuration reference narrow these sentences down, and the
code does what the narrower text says:
  - node-node-encryption.rst:19-23:
      "``none`` (default) - No traffic is encrypted."
      "``all`` - Encrypts all traffic"
      "``dc`` - Encrypts the traffic between the data centers."
      "``rack`` - Encrypts the traffic between the racks."
      "``transitional`` - Encrypts all outgoing traffic, but allows non-encrypted incoming."
  - node-node-encryption.rst:26-27:
      "A node accepts an unencrypted connection only from an address it knows to belong to a
      node in the same DC (with ``dc``) or the same DC and rack (with ``rack``)."
  - node-node-encryption.rst:72 (certificates with internode_encryption none):
      "This will enable a passive TLS connector on each node."
  - conf/scylla.yaml:128-131 and db/config.cc:1361-1366 (native_transport_port_ssl):
      "Setting native_transport_port_ssl to a different value from native_transport_port will
      use encryption for native_transport_port_ssl while keeping native_transport_port
      unencrypted."
  - docs/dev/protocols.md:116-133: the table of CQL ports per (np, nps, ceo, eq).
So every test here is coverage of documented behaviour, expected green. The two
"Once enabled" sentences are documentation issues, not code bugs: a reader of
only those pages believes that, for example, internode_encryption: dc or a separate
native_transport_port_ssl leaves no plain-text listener.

What the code does, per inter-node mode (main.cc:1792-1800 maps the string; any other
value is "none"; the harness always passes certificates, test/pylib/scylla_server.py:139-144):
  - the plain-text listener on storage_port exists unless the mode is "all"
    (message/messaging_service.cc:457);
  - on it, "dc" and "rack" install a filter on the peer's source address: the address
    must map to a host id that is in the topology and in the same DC (and rack)
    (message/messaging_service.cc:466-476, :353-371; the mapper, main.cc:2734-2746,
    resolves the node's own broadcast/CQL address to its own host id and any other
    address through gossip, an unknown one to an empty host id). A connection the
    filter refuses is accepted and dropped at once (seastar/src/rpc/rpc.cc:1442-1444).
    "none" and "transitional" have no filter (message/messaging_service.cc:463-465);
  - the TLS listener on ssl_storage_port exists in every mode once certificates are
    configured (main.cc:1820-1824 builds the credentials for "none" too when
    ssl_storage_port != 0 and a certificate is given; message/messaging_service.cc:497);
  - the sender chooses TLS per destination (message/messaging_service.cc:1198-1212):
    never in "none", always in "all" and "transitional" and for gossip verbs
    (TOPOLOGY_INDEPENDENT_IDX), otherwise only across DCs ("dc") or racks ("rack").
Nothing in the plain-text path proves who the peer is: admission in "dc"/"rack" is by
source address alone, which is what the documentation describes.

The probes (test/cluster/security/probes.py) tell apart "refused" (nothing listens),
"closed" (accepted, then closed or reset without an answer), "silent" (open, nothing
within probes.ANSWER_TIMEOUT) and "answered" (the server spoke the probe's protocol).
A connect or TLS handshake that times out raises: it is neither verdict. "silent" is
accepted only where the same port has just answered the same protocol over TLS, so
silence there cannot be a hung node.
"""
import asyncio
import ipaddress
import logging
import re

import pytest

from test.cluster.security.probes import Outcome, cql_options, rpc_negotiation, tls_handshake
from test.pylib.internal_types import IPAddress, ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)

STORAGE_PORT = 7000
SSL_STORAGE_PORT = 7001
CQL_PORT = 9042
CQL_SHARD_AWARE_PORT = 19042
CQL_SSL_PORT = 9142

# A peer address that is not a cluster member. The harness leases node addresses from
# 127.<1..254>.*.* and never from 127.0.*.* (test/pylib/host_registry.py:66-71); on
# loopback the test process may use any 127/8 address as its source.
OUTSIDER_ADDRESS = "127.0.0.1"

CLIENT_TLS = {
    "enabled": True,
    "certificate": "conf/scylla.crt",
    "keyfile": "conf/scylla.key",
}

# Logged once the CQL listeners are up (main.cc:3082 starts them, :3107 logs this).
INITIALIZATION_COMPLETED = r"initialization completed\."


def assert_loopback_outsider(server: ServerInfo, servers: list[ServerInfo]) -> None:
    assert ipaddress.ip_address(server.ip_addr).is_loopback, \
        f"the probe needs a loopback node address to pick its source address, the node has {server.ip_addr}"
    assert OUTSIDER_ADDRESS not in {s.ip_addr for s in servers}, \
        f"{OUTSIDER_ADDRESS} is a cluster member, the probe needs an outsider address"


# For each mode: what a peer that is not a cluster member gets on the plain-text port.
# REFUSED: no listener. CLOSED: the dc/rack source-address filter drops the connection.
INTERNODE_PLAINTEXT_FOR_OUTSIDER = {
    "none": Outcome.ANSWERED,
    "transitional": Outcome.ANSWERED,
    "dc": Outcome.CLOSED,
    "rack": Outcome.CLOSED,
    "all": Outcome.REFUSED,
}


@pytest.mark.parametrize("mode", list(INTERNODE_PLAINTEXT_FOR_OUTSIDER))
async def test_internode_listeners_per_mode(manager: ScyllaClusterManager, mode: str) -> None:
    """
    The inter-node listeners of each internode_encryption mode.

    One node. Every mode keeps the TLS listener on ssl_storage_port (the harness gives
    certificates; for "none" this is the documented "passive TLS connector"); only "all"
    closes the plain-text storage_port. On the plain-text port a non-member is served
    in "none" and "transitional" and dropped by the source-address filter in "dc" and
    "rack". Both agree with node-node-encryption.rst:19-27, and contradict only its
    general sentence "Once enabled, all communication between the nodes is transmitted
    over TLS." (line 6), a documentation finding. The mode "all" is the control for the
    plain-text probe: the same probe is refused there.
    """
    # server_add() waits for SERVING (sd_notify "serving", main.cc:3105), sent after the
    # messaging listeners start (main.cc:2734), so a refused port is the final state.
    server = await manager.server_add(server_encryption=mode)
    host = server.ip_addr
    assert_loopback_outsider(server, await manager.all_servers())
    log = await manager.server_open_log(server.server_id)

    logger.info("mode %s: the listeners the node reports (message/messaging_service.cc:518-529)", mode)
    plain_logged = await log.grep(rf"Starting Messaging Service on address {re.escape(host)} port {STORAGE_PORT}\b")
    tls_logged = await log.grep(rf"Starting Encrypted Messaging Service on SSL address {re.escape(host)} port {SSL_STORAGE_PORT}\b")
    assert bool(plain_logged) == (mode != "all"), \
        f"mode {mode}: the plain-text messaging listener was {'' if plain_logged else 'not '}logged"
    assert tls_logged, f"mode {mode}: the TLS messaging listener on port {SSL_STORAGE_PORT} was not logged"

    logger.info("mode %s: the TLS port negotiates RPC over TLS and not in plain text", mode)
    over_tls = await asyncio.to_thread(rpc_negotiation, host, SSL_STORAGE_PORT, source=OUTSIDER_ADDRESS, tls=True)
    assert over_tls is Outcome.ANSWERED, \
        f"mode {mode}: the TLS messaging port {SSL_STORAGE_PORT} did not negotiate RPC over TLS: {over_tls.value}"
    plain_on_tls_port = await asyncio.to_thread(rpc_negotiation, host, SSL_STORAGE_PORT, source=OUTSIDER_ADDRESS)
    assert plain_on_tls_port in (Outcome.CLOSED, Outcome.SILENT, Outcome.OTHER), \
        f"mode {mode}: the TLS messaging port {SSL_STORAGE_PORT} gave a plain-text RPC probe: {plain_on_tls_port.value}"

    logger.info("mode %s: the plain-text port, probed from the non-member %s", mode, OUTSIDER_ADDRESS)
    plain = await asyncio.to_thread(rpc_negotiation, host, STORAGE_PORT, source=OUTSIDER_ADDRESS)
    expected = INTERNODE_PLAINTEXT_FOR_OUTSIDER[mode]
    assert plain is expected, \
        f"mode {mode}: a plain-text RPC probe on port {STORAGE_PORT} from a non-member got {plain.value}, expected {expected.value}"


@pytest.mark.parametrize("mode", ["dc", "rack"])
async def test_internode_plaintext_listener_admits_by_source_address(manager: ScyllaClusterManager, mode: str) -> None:
    """
    In modes "dc" and "rack" the plain-text listener admits a peer by its
    source address alone.

    One node. The filter (message/messaging_service.cc:466-476) maps the source address to a
    host id and checks only that the host is in the topology and in the same DC (and rack).
    A connection from the node's own address, which the mapper resolves to the node itself
    (main.cc:2737-2738), is a same-DC, same-rack member, and gets a plain-text RPC session
    without any proof of identity; the same probe from a non-member address is dropped.
    node-node-encryption.rst:26-27 documents exactly this ("A node accepts an unencrypted
    connection only from an address it knows to belong to a node in the same DC ..."), so
    this is coverage. The fact for the audit: anything that can send from a member's address
    (another process on a member host, or a peer that is on-path) is an RPC peer in plain
    text. Controls: test_internode_listeners_per_mode shows the same probe refused in mode
    "all" and unanswered on the TLS port.
    """
    server = await manager.server_add(server_encryption=mode)
    host = server.ip_addr
    assert_loopback_outsider(server, await manager.all_servers())
    logger.info("mode %s: node %s in dc %s rack %s", mode, host, server.datacenter, server.rack)

    # The precondition: the filter is active. Without it, the member probe below proves nothing.
    outsider = await asyncio.to_thread(rpc_negotiation, host, STORAGE_PORT, source=OUTSIDER_ADDRESS)
    assert outsider is Outcome.CLOSED, \
        f"mode {mode}: the plain-text port {STORAGE_PORT} gave the non-member {OUTSIDER_ADDRESS}: {outsider.value}, " \
        f"expected the source-address filter to drop the connection"

    member = await asyncio.to_thread(rpc_negotiation, host, STORAGE_PORT, source=host)
    assert member is Outcome.ANSWERED, \
        f"mode {mode}: a plain-text RPC probe from the member address {host} got {member.value}, " \
        f"expected the documented plain-text session for a same-{mode} member"


async def start_with_client_tls(manager: ScyllaClusterManager, ports: dict[str, int]) -> IPAddress:
    # The harness's driver speaks plain text and may meet a TLS-only port, so it is not
    # connected. connect_driver=False returns at HOST_ID_QUERIED, before the CQL listeners
    # (test/pylib/scylla_cluster.py:1615-1616); the log line below follows them.
    server = await manager.server_add(connect_driver=False, config={**ports, "client_encryption_options": CLIENT_TLS})
    log = await manager.server_open_log(server.server_id)
    await log.wait_for(INITIALIZATION_COMPLETED, timeout=300)
    for line, _ in await log.grep(r"Starting listening for CQL clients on"):
        logger.info("%s", line.rstrip())
    return server.ip_addr


async def assert_cql_tls_only(host: IPAddress, port: int) -> None:
    handshake = await asyncio.to_thread(tls_handshake, host, port)
    assert handshake is Outcome.ANSWERED, f"CQL port {port} did not complete a TLS handshake: {handshake.value}"
    over_tls = await asyncio.to_thread(cql_options, host, port, tls=True)
    assert over_tls is Outcome.ANSWERED, f"CQL port {port} did not answer OPTIONS over TLS: {over_tls.value}"
    plain = await asyncio.to_thread(cql_options, host, port)
    assert plain in (Outcome.CLOSED, Outcome.SILENT, Outcome.OTHER), \
        f"CQL port {port} gave a plain-text OPTIONS request: {plain.value}"


async def test_cql_separate_ssl_port_keeps_standard_port_plaintext(manager: ScyllaClusterManager) -> None:
    """
    With client_encryption_options.enabled and a separate
    native_transport_port_ssl, the standard CQL port keeps serving plain text.

    One node, configured as the shipped conf/scylla.yaml with native_transport_port_ssl
    uncommented: native_transport_port set (conf/scylla.yaml:119), native_transport_port_ssl
    9142. transport/controller.cc:107-113 opens 9042 without credentials and :129-134 adds
    9142 with them; this is row (1, 1, 1, 0) of docs/dev/protocols.md and the documented
    meaning of native_transport_port_ssl (conf/scylla.yaml:128-131), against the general
    sentence of client-node-encryption.rst:5. The shard-aware port, whose own _ssl twin is
    not set, gets the credentials instead (controller.cc:138-145) and serves only TLS, as
    test_auth_certificate_or_password.py:_server_config notes. The control without
    native_transport_port_ssl, where the standard port serves only TLS, is
    test_tls_option_values.py::test_client_encryption_enabled_true_serves_only_tls.
    """
    host = await start_with_client_tls(manager, {"native_transport_port": CQL_PORT, "native_transport_port_ssl": CQL_SSL_PORT})

    await assert_cql_tls_only(host, CQL_SSL_PORT)
    await assert_cql_tls_only(host, CQL_SHARD_AWARE_PORT)

    plain = await asyncio.to_thread(cql_options, host, CQL_PORT)
    assert plain is Outcome.ANSWERED, \
        f"with native_transport_port_ssl {CQL_SSL_PORT}, the standard CQL port {CQL_PORT} gave plain-text OPTIONS: " \
        f"{plain.value}, expected the documented plain-text service"


async def test_cql_ssl_port_alone_disables_standard_port(manager: ScyllaClusterManager) -> None:
    """
    native_transport_port_ssl without an explicit native_transport_port
    serves CQL only over TLS, and the standard port is not opened at all.

    One node. transport/controller.cc:107-108 opens the standard port only if
    native_transport_port is set or neither port is; this is row (0, 1, 1, *) of
    docs/dev/protocols.md. The plain-text standard port of the previous test therefore
    comes from setting native_transport_port explicitly, as the shipped conf/scylla.yaml
    does, not from native_transport_port_ssl itself. The harness does not set
    native_transport_port (test/pylib/scylla_server.py:56-155).
    """
    host = await start_with_client_tls(manager, {"native_transport_port_ssl": CQL_SSL_PORT})

    await assert_cql_tls_only(host, CQL_SSL_PORT)
    await assert_cql_tls_only(host, CQL_SHARD_AWARE_PORT)

    plain = await asyncio.to_thread(cql_options, host, CQL_PORT)
    assert plain is Outcome.REFUSED, \
        f"with only native_transport_port_ssl {CQL_SSL_PORT} set, the standard CQL port {CQL_PORT} gave " \
        f"plain-text OPTIONS: {plain.value}, expected no listener"
