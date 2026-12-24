#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Negative tests for inter-node TLS mutual authentication.

With server_encryption_options.internode_encryption=all and
require_client_auth=true, a node must present a certificate on the encrypted
messaging port (7001) and the server must verify it against its truststore
(main.cc:1770-1824 -> db/config.cc:2437 configure_tls_creds_builder, which sets
client_auth REQUIRE and loads the truststore). The existing inter-node TLS tests
(test_tls.py, test_replace_with_encryption.py, test_topology_ops_encrypted.py)
are all positive: they confirm nodes using the trusted certificate talk to each
other. None checks that an untrusted or absent peer certificate is rejected.

This test connects to the encrypted messaging port with a raw TLS client and
asserts the server's enforcement at the TLS layer:
  - a client presenting no certificate is rejected (require_client_auth),
  - a client presenting a certificate signed by an untrusted CA is rejected,
  - a client presenting a certificate signed by the trusted CA is accepted
    (positive control).

Detecting the rejection reliably needs care: under TLS 1.3 the server requests
the client certificate and, with client_auth REQUIRE, rejects a missing or
untrusted one *after* the client's own do_handshake() has returned (the fatal
alert arrives on the next read). So the probe reads one byte after the
handshake. A rejected connection surfaces the alert, a reset, or a clean close
promptly; an accepted connection is handed to the RPC layer, which waits for the
client to speak first, so the read blocks and times out. "read times out" is
therefore the accept signal, "handshake raised / alert / close" the reject
signal. The RPC protocol itself is never spoken. The probe is
test/cluster/security/probes.py:tls_peer_is_accepted; a timeout in the connect or
the handshake raises there instead of counting as a rejection.
"""
import logging
import pathlib

from test.cluster.security.certs import CertificateAuthority, IssuedCertificate
from test.cluster.security.probes import tls_peer_is_accepted
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)

# The encrypted inter-node messaging port used when internode_encryption=all
# (see test_tls.py mode2ports: "all" -> [7001]).
_SSL_STORAGE_PORT = 7001


def _paths(*holders: CertificateAuthority | IssuedCertificate) -> dict[str, str]:
    """The certificate and key files of each holder, by file name ("node.crt", "node.key", ...)."""
    return {path.name: str(path) for holder in holders for path in (holder.cert_path, holder.key_path)}


def _gen_certs(d: pathlib.Path) -> dict[str, str]:
    """A trusted CA and node/client certs it signs, plus a rogue CA and a client
    cert signed by it. Returns a dict of file paths."""
    ca = CertificateAuthority(d, "ca", common_name="TrustedCA")
    # The node's own server certificate, and a client certificate signed by the trusted CA (the happy path).
    node = ca.issue("node")
    trusted = ca.issue("trusted", common_name="peer")
    # A rogue CA and a client certificate signed by it (not trusted by the node).
    rogue_ca = CertificateAuthority(d, "ca2", common_name="RogueCA")
    rogue = rogue_ca.issue("rogue", common_name="peer")
    return _paths(ca, node, trusted, rogue_ca, rogue)


async def test_internode_tls_rejects_untrusted_peer_certificate(
        manager: ScyllaClusterManager, tmp_path):
    certs = _gen_certs(tmp_path)
    server = await manager.server_add(config={
        "server_encryption_options": {
            "internode_encryption": "all",
            "require_client_auth": "true",
            "certificate": certs["node.crt"],
            "keyfile": certs["node.key"],
            "truststore": certs["ca.crt"],
        },
    })
    host = server.ip_addr

    # Positive control: a certificate signed by the trusted CA is accepted (the
    # port is up, TLS works, and the trusted chain is honoured).
    assert tls_peer_is_accepted(host, _SSL_STORAGE_PORT, certfile=certs["trusted.crt"], keyfile=certs["trusted.key"]), \
        "the node rejected a peer certificate signed by its own trusted CA"

    # require_client_auth=true must reject a peer that presents no certificate.
    assert not tls_peer_is_accepted(host, _SSL_STORAGE_PORT), \
        "the node accepted an inter-node TLS peer that presented no certificate " \
        "although require_client_auth=true"

    # A certificate signed by a CA the node does not trust must be rejected.
    assert not tls_peer_is_accepted(host, _SSL_STORAGE_PORT, certfile=certs["rogue.crt"], keyfile=certs["rogue.key"]), \
        "the node accepted an inter-node TLS peer whose certificate was signed by " \
        "an untrusted CA"


def _gen_crl_certs(d: pathlib.Path) -> dict[str, str]:
    """A CA, a node cert, two client certs it signs (one of which is then
    revoked), and a CRL that revokes it. Returns a dict of file paths."""
    ca = CertificateAuthority(d, "ca", common_name="TrustedCA")
    node = ca.issue("node")
    good = ca.issue("good")
    revoked = ca.issue("revoked")
    # Revoke one cert and publish a CRL.
    ca.revoke(revoked)
    return _paths(ca, node, good, revoked) | {"crl.pem": str(ca.write_crl())}


async def test_internode_tls_rejects_revoked_peer_certificate(
        manager: ScyllaClusterManager, tmp_path):
    """A peer certificate that is signed by the trusted CA but has been revoked
    must be rejected on the encrypted messaging port when a CRL is configured.

    The CRL is configured as "certficate_revocation_list" (sic), the only spelling
    the server reads (SCYLLADB-7676).
    """
    certs = _gen_crl_certs(tmp_path)
    server = await manager.server_add(config={
        "server_encryption_options": {
            "internode_encryption": "all",
            "require_client_auth": "true",
            "certificate": certs["node.crt"],
            "keyfile": certs["node.key"],
            "truststore": certs["ca.crt"],
            "certficate_revocation_list": certs["crl.pem"],
        },
    })
    host = server.ip_addr

    # Positive control: a valid, non-revoked certificate is accepted.
    assert tls_peer_is_accepted(host, _SSL_STORAGE_PORT, certfile=certs["good.crt"], keyfile=certs["good.key"]), \
        "the node rejected a valid, non-revoked peer certificate"

    # The revoked certificate must be rejected, since a CRL is configured.
    assert not tls_peer_is_accepted(host, _SSL_STORAGE_PORT, certfile=certs["revoked.crt"], keyfile=certs["revoked.key"]), \
        "the node accepted an inter-node TLS peer whose certificate is revoked by " \
        "the configured CRL"
