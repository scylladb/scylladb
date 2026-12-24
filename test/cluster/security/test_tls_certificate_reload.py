#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
A node reloads its TLS certificate and key when the files change on disk, on every
TLS listener and every shard, and keeps the certificate it has when the new files
are broken.

The documentation states: "certificates and key files ... will continue to be
monitored and reloaded if modified on disk ... uses them for subsequent connections"
(docs/operating-scylla/security/_common/ssl-hot-reload.rst). Three listeners build
reloadable credentials: the inter-node messaging service (message/messaging_service.cc:319),
the CQL server (transport/generic_server.cc:325) and Alternator's HTTPS server
(alternator/server.cc:1163). Seastar watches the files with inotify, rebuilds shard 0's
credentials and calls back; the callback rebuilds the other shards' and logs
"Reloaded <files>", or logs "Exception loading <files>" if the rebuild failed
(seastar/src/net/tls-impl.cc:490-565). A rebuild builds a new credentials object and
swaps it in only when it was built (tls-impl.cc:665-673), so a broken file should leave
the old certificate in use.

What scylla-dtest already covers: CQL picks up a new certificate written over the old
files (native_transport_ssl_test.py::test_reload_certificates), and the inter-node
listener logs a reload while the cluster keeps working
(internode_ssl_test.py::test_putget_with_reloaded_certificates). Neither checks
Alternator, which certificate each shard presents, files replaced by a rename or by
a Kubernetes secret volume update, nor a broken file.

Here, per listener: the certificate presented before the change (the control), after
a valid pair replaced the files (the three ways of test/cluster/security/tls_files.py),
and after a broken file (truncated, empty, a key that does not match the
certificate, a deleted certificate), then after the files are repaired.

Which shard answers (test/cluster/security/probes.py:presented_certificates): the
inter-node port picks it by the client's port, so the probe's ports cover every shard;
the CQL ports are asked over the connection itself (SCYLLA_SHARD in SUPPORTED);
Alternator gives each new connection to its least busy shard, so connections held open
together cover every shard, which the test cannot observe.
"""
import asyncio
import logging
import pathlib
import socket
import time
from collections.abc import Callable
from dataclasses import dataclass

import pytest

from test.cluster.security.certs import CertificateAuthority, IssuedCertificate
from test.cluster.security.probes import Outcome, cql_options, presented_certificates, probe, rpc_negotiation
from test.cluster.security.tls_files import WRITE_STYLES, TlsFileStore, reload_line, wait_for_reload
from test.cqlpy.cql_frames import supported
from test.pylib.internal_types import IPAddress
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)

SMP = 2
INTERNODE_TLS_PORT = 7001
CQL_PORT = 9042
CQL_SHARD_AWARE_PORT = 19042
CQL_TLS_PORT = 9142
CQL_SHARD_AWARE_TLS_PORT = 19142
ALTERNATOR_HTTPS_PORT = 8043
# How long the node may take to act on changed files: inotify reports the change at once.
RELOAD_TIMEOUT = 60
# A deleted file is not reloaded and not logged; how long to give the node to act on it.
SETTLE_TIME = 3


def _alternator_http(host: IPAddress, port: int, *, tls: bool) -> Outcome:
    return probe(host, port, b"GET / HTTP/1.1\r\nHost: probe\r\n\r\n", 5, lambda data: data.startswith(b"HTTP/"), tls=tls)


def _rpc(host: IPAddress, port: int, *, tls: bool) -> Outcome:
    return rpc_negotiation(host, port, tls=tls)


def _cql(host: IPAddress, port: int, *, tls: bool) -> Outcome:
    return cql_options(host, port, tls=tls)


def _cql_shard(sock: socket.socket) -> int:
    return int(supported(sock)["SCYLLA_SHARD"][0])


@dataclass(frozen=True)
class Port:
    number: int
    # How the probe knows every shard answered: "client_port" (the shard is the client's
    # port mod smp), "cql" (asked over the connection), or None (not observable).
    shards_by: str | None


@dataclass(frozen=True)
class Listener:
    name: str  # also the base name of its certificate files
    ports: tuple[Port, ...]
    protocol_probe: Callable[..., Outcome]  # (host, port, tls=...) -> ANSWERED if the port speaks the protocol


LISTENERS = (
    Listener("internode", (Port(INTERNODE_TLS_PORT, "client_port"),), _rpc),
    Listener("cql", (Port(CQL_TLS_PORT, "cql"), Port(CQL_SHARD_AWARE_TLS_PORT, "cql")), _cql),
    Listener("alternator", (Port(ALTERNATOR_HTTPS_PORT, None),), _alternator_http),
)


class Node:
    """One node whose three TLS listeners each have a certificate pair of their own.

    The CA issues into ca_dir; the node reads the files of a TlsFileStore, so issuing a
    certificate never touches a watched file, and each test chooses how the files are written.
    """

    def __init__(self, manager: ScyllaClusterManager, tmp_path: pathlib.Path, style: str):
        self.manager = manager
        ca_dir = tmp_path / "ca"
        ca_dir.mkdir()
        self.ca = CertificateAuthority(ca_dir, "ca", common_name="ReloadTestCA")
        self.store = TlsFileStore(tmp_path / "node", style)
        self._issued = 0
        self.server = None
        self.log = None
        self.shards = 0

    def cert_path(self, listener: Listener) -> pathlib.Path:
        return self.store.path(f"{listener.name}.crt")

    def key_path(self, listener: Listener) -> pathlib.Path:
        return self.store.path(f"{listener.name}.key")

    def issue(self, listener: Listener) -> IssuedCertificate:
        self._issued += 1
        return self.ca.issue(f"{listener.name}-{self._issued}")

    def install(self, listener: Listener, issued: IssuedCertificate) -> None:
        """Writes a pair over the listener's files, the key first."""
        self.store.write({f"{listener.name}.key": issued.key_path.read_bytes(),
                          f"{listener.name}.crt": issued.cert_path.read_bytes()})

    async def start(self) -> dict[str, IssuedCertificate]:
        """Starts the node with a fresh pair per listener; returns the pairs by listener name."""
        first = {listener.name: self.issue(listener) for listener in LISTENERS}
        files = {}
        for listener in LISTENERS:
            files[f"{listener.name}.key"] = first[listener.name].key_path.read_bytes()
            files[f"{listener.name}.crt"] = first[listener.name].cert_path.read_bytes()
        self.store.write(files)
        by_name = {listener.name: listener for listener in LISTENERS}
        self.server = await self.manager.server_add(cmdline=["--smp", str(SMP)], config={
            "server_encryption_options": {
                "internode_encryption": "all",
                "certificate": str(self.cert_path(by_name["internode"])),
                "keyfile": str(self.key_path(by_name["internode"])),
                "truststore": str(self.ca.cert_path),
            },
            # Without the plain ports set, setting the TLS ones leaves no plain-text CQL listener
            # (transport/controller.cc:107-118), and the test harness talks plain text on 9042.
            "native_transport_port": CQL_PORT,
            "native_shard_aware_transport_port": CQL_SHARD_AWARE_PORT,
            "native_transport_port_ssl": CQL_TLS_PORT,
            "native_shard_aware_transport_port_ssl": CQL_SHARD_AWARE_TLS_PORT,
            "client_encryption_options": {
                "enabled": True,
                "certificate": str(self.cert_path(by_name["cql"])),
                "keyfile": str(self.key_path(by_name["cql"])),
            },
            "alternator_https_port": ALTERNATOR_HTTPS_PORT,
            "alternator_write_isolation": "only_rmw_uses_lwt",
            "alternator_encryption_options": {
                "certificate": str(self.cert_path(by_name["alternator"])),
                "keyfile": str(self.key_path(by_name["alternator"])),
            },
        })
        self.log = await self.manager.server_open_log(self.server.server_id)
        # The real shard count: a --smp given to the whole run overrides the one above.
        with socket.create_connection((self.server.ip_addr, CQL_PORT), timeout=30) as sock:
            self.shards = int(supported(sock)["SCYLLA_NR_SHARDS"][0])
        assert self.shards >= 2, f"the node runs {self.shards} shard(s): the test cannot tell shards apart"
        return first

    def presented_serials(self, listener: Listener) -> dict[int, set[int]]:
        """The serial numbers each port of the listener presents, by port. Checks that every shard answered where it can."""
        result = {}
        for port in listener.ports:
            presented = presented_certificates(self.server.ip_addr, port.number, connections=4 * self.shards,
                                               shards=self.shards, ask=_cql_shard if port.shards_by == "cql" else None)
            if port.shards_by == "client_port":
                shards = {p.local_port % self.shards for p in presented}
            elif port.shards_by == "cql":
                shards = {p.answer for p in presented}
            else:
                shards = set(range(self.shards))
            assert shards == set(range(self.shards)), f"the probe of port {port.number} reached shards {sorted(shards)} only"
            result[port.number] = {p.certificate.serial_number for p in presented}
        return result

    @staticmethod
    def _mismatch(serials: dict[int, set[int]], expected: IssuedCertificate) -> dict[int, list[str]]:
        return {port: sorted(hex(s) for s in found) for port, found in serials.items() if found != {expected.serial_number}}

    async def assert_presents(self, listener: Listener, expected: IssuedCertificate, when: str) -> None:
        mismatch = self._mismatch(await asyncio.to_thread(self.presented_serials, listener), expected)
        assert not mismatch, f"{when}: the {listener.name} listener presented serial numbers {mismatch} (by port), " \
                             f"expected only {hex(expected.serial_number)} ({expected.common_name})"

    async def wait_until_presents(self, listener: Listener, expected: IssuedCertificate, when: str) -> float:
        """Probes until every port and shard of the listener presents `expected`; returns the seconds it took.

        One "Reloaded" line covers one credentials object, and cql_server holds two on
        shard 0 (test/cluster/security/tls_files.py), so the probe, not the log, decides.
        """
        started = time.monotonic()
        while True:
            mismatch = self._mismatch(await asyncio.to_thread(self.presented_serials, listener), expected)
            if not mismatch:
                return time.monotonic() - started
            if time.monotonic() - started > RELOAD_TIMEOUT:
                pytest.fail(f"{when}: {RELOAD_TIMEOUT} s after the reload the {listener.name} listener still presented "
                            f"serial numbers {mismatch} (by port), expected only {hex(expected.serial_number)}")
            await asyncio.sleep(0.1)

    async def assert_tls_only(self, listener: Listener) -> None:
        """Each TLS port speaks its protocol over TLS (the control) and not in plain text."""
        for port in listener.ports:
            over_tls = await asyncio.to_thread(listener.protocol_probe, self.server.ip_addr, port.number, tls=True)
            assert over_tls is Outcome.ANSWERED, \
                f"the {listener.name} TLS port {port.number} did not answer its protocol over TLS: {over_tls.value}"
            plain = await asyncio.to_thread(listener.protocol_probe, self.server.ip_addr, port.number, tls=False)
            assert plain in (Outcome.CLOSED, Outcome.SILENT, Outcome.OTHER), \
                f"the {listener.name} TLS port {port.number} took a plain-text request: {plain.value}"

    async def assert_serves_cql(self) -> None:
        rows = await self.manager.get_cql().run_async("SELECT release_version FROM system.local")
        assert rows, "the node did not answer a CQL query"


@pytest.mark.parametrize("style", WRITE_STYLES)
async def test_new_certificate_is_presented_after_reload(manager: ScyllaClusterManager, tmp_path, style):
    """After a valid pair replaces the files, every listener and every shard presents the new certificate."""
    node = Node(manager, tmp_path, style)
    old = await node.start()

    for listener in LISTENERS:
        # Control: the probe tells certificates apart, and the node presents the one it started with.
        await node.assert_presents(listener, old[listener.name], "before the swap")

    for listener in LISTENERS:
        mark = await node.log.mark()
        new = node.issue(listener)
        node.install(listener, new)
        await node.log.wait_for(reload_line(node.cert_path(listener), "Reloaded"), from_mark=mark, timeout=RELOAD_TIMEOUT)
        took = await node.wait_until_presents(listener, new, f"after the swap ({style})")
        logger.info("%s: every port and shard presented the new certificate; confirmed %.2f s after the reload line, "
                    "the probe's own time included", listener.name, took)

    await node.assert_serves_cql()


def truncate_certificate(node: Node, listener: Listener, spare: IssuedCertificate) -> None:
    content = spare.cert_path.read_bytes()
    node.store.write({f"{listener.name}.crt": content[:len(content) // 2]})


def empty_certificate(node: Node, listener: Listener, spare: IssuedCertificate) -> None:
    node.store.write({f"{listener.name}.crt": b""})


def truncate_key(node: Node, listener: Listener, spare: IssuedCertificate) -> None:
    content = node.key_path(listener).read_bytes()
    node.store.write({f"{listener.name}.key": content[:len(content) // 2]})


def mismatched_key(node: Node, listener: Listener, spare: IssuedCertificate) -> None:
    """A valid certificate of another key: the operator wrote the certificate but not its key."""
    node.store.write({f"{listener.name}.crt": spare.cert_path.read_bytes()})


def delete_certificate(node: Node, listener: Listener, spare: IssuedCertificate) -> None:
    node.cert_path(listener).unlink()


BREAKAGES = {
    "truncated_certificate": truncate_certificate,
    "empty_certificate": empty_certificate,
    "truncated_key": truncate_key,
    "mismatched_key": mismatched_key,
    "deleted_certificate": delete_certificate,
}


@pytest.mark.parametrize("breakage", BREAKAGES)
async def test_broken_certificate_files_keep_the_old_certificate(manager: ScyllaClusterManager, tmp_path, breakage):
    """A broken file leaves every listener on its old certificate, over TLS only, and the node serving;
    repaired files are then reloaded.

    A deleted file is not read and not logged (tls-impl.cc:532-541), so for it the test
    shows only that nothing changed within SETTLE_TIME; the repair then shows the node
    still watches the path.
    """
    node = Node(manager, tmp_path, "in_place")
    old = await node.start()
    what = breakage.replace("_", " ")

    for listener in LISTENERS:
        await node.assert_presents(listener, old[listener.name], "before the files were broken")

    for listener in LISTENERS:
        mark = await node.log.mark()
        BREAKAGES[breakage](node, listener, node.issue(listener))
        if breakage == "deleted_certificate":
            await asyncio.sleep(SETTLE_TIME)
            assert not await node.log.grep(reload_line(node.cert_path(listener)), from_mark=mark), \
                f"the {listener.name} listener reported a reload of a deleted certificate"
        else:
            broken = node.key_path(listener) if breakage == "truncated_key" else node.cert_path(listener)
            outcome = await wait_for_reload(node.log, broken, mark, timeout=RELOAD_TIMEOUT)
            assert outcome == "Exception loading", f"the {listener.name} listener reported '{outcome}' for a {what}"
        await node.assert_presents(listener, old[listener.name], f"after a {what}")
        await node.assert_tls_only(listener)

    await node.assert_serves_cql()

    for listener in LISTENERS:
        mark = await node.log.mark()
        repaired = node.issue(listener)
        node.install(listener, repaired)
        await node.log.wait_for(reload_line(node.cert_path(listener), "Reloaded"), from_mark=mark, timeout=RELOAD_TIMEOUT)
        await node.wait_until_presents(listener, repaired, f"after the files were repaired ({what})")
