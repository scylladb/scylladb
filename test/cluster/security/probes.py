#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
What a node's listener does with a connection, asked over raw sockets: is the port
open, does it answer a few plain bytes of a protocol, does a TLS handshake complete,
is a TLS peer with a given certificate (or none) accepted, which certificate does a
TLS listener present, which TLS version does it agree to.

The probes serve negative tests ("this listener must not serve plain text", "this
peer must be rejected"), so a probe that fails must never look like the protection
at work:
  - a connect, a TLS handshake or a send that times out raises: it is neither
    verdict. So does any error a probe does not classify;
  - under TLS 1.3 the server checks the client's certificate after the client's
    do_handshake() has returned, and its rejection alert arrives on the next read.
    tls_peer_is_accepted() therefore reads after the handshake: a rejected peer gets
    an alert, a reset or a close at once; an accepted one is handed to the RPC
    layer, which waits for the client to speak first, so the read blocks until
    ACCEPT_TIMEOUT.

Outcome, for the questions with more than two answers, tells apart REFUSED (nothing
listens), CLOSED (accepted, then closed or reset without an answer), SILENT (open,
nothing within the answer timeout), ANSWERED (the server spoke the probe's protocol)
and OTHER (it answered something else).
"""
import asyncio
import enum
import errno
import logging
import random
import socket
import ssl
import struct
import time
from collections.abc import Callable
from dataclasses import dataclass

from cryptography import x509

from test.cqlpy.cql_frames import OPTIONS, SUPPORTED, build_frame
from test.pylib.internal_types import IPAddress
from test.pylib.util import wait_for

logger = logging.getLogger(__name__)

CONNECT_TIMEOUT = 30
# How long exchange() waits for the reply to a probe request.
ANSWER_TIMEOUT = 20
# How long port_is_open() waits for a connect.
PORT_CHECK_TIMEOUT = 10
# How long tls_peer_is_accepted() waits for a rejection after the handshake.
ACCEPT_TIMEOUT = 10

# The seastar RPC negotiation frame with no features: the magic "SSTARRPC" and a
# little-endian uint32 length of the feature records that follow
# (seastar/include/seastar/rpc/rpc.hh:69, :172-175; seastar/src/rpc/rpc.cc:316-333).
# The server reads it before anything else and answers with its own negotiation frame
# (seastar/src/rpc/rpc.cc:1263-1268, :1319).
RPC_MAGIC = b"SSTARRPC"
RPC_NEGOTIATION_REQUEST = RPC_MAGIC + struct.pack("<I", 0)
RPC_NEGOTIATION_HEADER_SIZE = 12

# A CQL v4 OPTIONS request on stream 0, and the size of a response header. A CQL
# listener answers OPTIONS with SUPPORTED before any authentication.
OPTIONS_REQUEST = bytes(build_frame(opcode=OPTIONS, stream=0, body=b""))
RESPONSE_HEADER_SIZE = 9
V4_RESPONSE = 0x84


def is_supported_response(header: bytes) -> bool:
    """True if a response header of RESPONSE_HEADER_SIZE bytes is a CQL v4 SUPPORTED frame."""
    return header[0] == V4_RESPONSE and header[4] == SUPPORTED


class Outcome(enum.Enum):
    REFUSED = "refused"
    CLOSED = "closed"
    SILENT = "silent"
    ANSWERED = "answered"
    OTHER = "other protocol"


def tls_context(certfile: str | None = None, keyfile: str | None = None) -> ssl.SSLContext:
    """A TLS client context that does not verify the server's certificate and presents certfile, if given, or none."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    if certfile:
        ctx.load_cert_chain(certfile=certfile, keyfile=keyfile)
    return ctx


def connect(host: IPAddress, port: int, source: str | None = None, *, timeout: float = CONNECT_TIMEOUT) -> socket.socket | None:
    """A TCP connection from source (any address if None), or None if the port is refused. A connect timeout raises."""
    try:
        return socket.create_connection((host, port), timeout=timeout,
                                        source_address=(source, 0) if source else None)
    except ConnectionRefusedError:
        return None


def port_is_open(host: IPAddress, port: int, *, timeout: float = PORT_CHECK_TIMEOUT) -> bool:
    """True if a TCP connect succeeds, False if it is refused. A timeout raises."""
    sock = connect(host, port, timeout=timeout)
    if sock is None:
        return False
    sock.close()
    return True


async def wait_for_port(host: IPAddress, port: int, *, timeout: float = 300) -> None:
    """Wait until the port accepts a TCP connection."""
    async def is_open() -> bool | None:
        return await asyncio.to_thread(port_is_open, host, port) or None
    await wait_for(is_open, time.time() + timeout, label=f"port {port} is open")


def exchange(sock: socket.socket, request: bytes, reply_size: int, *, timeout: float = ANSWER_TIMEOUT) -> tuple[Outcome, bytes]:
    """Sends the request and reads reply_size bytes. CLOSED, SILENT, or ANSWERED with the bytes read."""
    sock.settimeout(timeout)
    try:
        sock.sendall(request)  # a timeout here propagates: a server that does not take a few bytes is neither verdict
    except (BrokenPipeError, ConnectionResetError, ssl.SSLError):
        return Outcome.CLOSED, b""
    data = b""
    try:
        while len(data) < reply_size:
            chunk = sock.recv(reply_size - len(data))
            if not chunk:
                return Outcome.CLOSED, data
            data += chunk
    except TimeoutError:
        return Outcome.SILENT, data
    except (ConnectionResetError, ssl.SSLError):
        # A reset, or a TLS alert after the handshake.
        return Outcome.CLOSED, data
    return Outcome.ANSWERED, data


def probe(host: IPAddress, port: int, request: bytes, reply_size: int, is_answer: Callable[[bytes], bool],
          *, source: str | None = None, tls: bool = False, answer_timeout: float = ANSWER_TIMEOUT) -> Outcome:
    """Connects (over TLS if tls, presenting no certificate), sends request and classifies the reply.

    ANSWERED if reply_size bytes came back and is_answer() accepts them, OTHER if it does
    not. A failed TLS handshake raises: use it only where the port is known to speak TLS.
    """
    sock = connect(host, port, source)
    if sock is None:
        outcome, data = Outcome.REFUSED, b""
    else:
        with sock:
            local = sock.getsockname()
            if tls:
                with tls_context().wrap_socket(sock) as tls_sock:
                    outcome, data = exchange(tls_sock, request, reply_size, timeout=answer_timeout)
            else:
                outcome, data = exchange(sock, request, reply_size, timeout=answer_timeout)
        if source is not None:
            assert local[0] == source, f"the probe was bound to {source} but connected from {local[0]}"
        if outcome is Outcome.ANSWERED and not is_answer(data):
            outcome = Outcome.OTHER
    logger.info("%s:%d %s from %s: %s %s", host, port, "TLS" if tls else "plain text",
                source or "the default address", outcome.value, data.hex())
    return outcome


def rpc_negotiation(host: IPAddress, port: int, *, source: str | None = None, tls: bool = False) -> Outcome:
    """Opens a messaging-service connection and sends the RPC negotiation frame. ANSWERED if the server negotiates."""
    return probe(host, port, RPC_NEGOTIATION_REQUEST, RPC_NEGOTIATION_HEADER_SIZE,
                 lambda data: data.startswith(RPC_MAGIC), source=source, tls=tls)


def cql_options(host: IPAddress, port: int, *, tls: bool = False, answer_timeout: float = ANSWER_TIMEOUT) -> Outcome:
    """Sends a CQL OPTIONS request. ANSWERED if the server replies with SUPPORTED."""
    return probe(host, port, OPTIONS_REQUEST, RESPONSE_HEADER_SIZE, is_supported_response, tls=tls, answer_timeout=answer_timeout)


def tls_handshake(host: IPAddress, port: int) -> Outcome:
    """ANSWERED if a TLS handshake completes, CLOSED if the server breaks it off. A timeout raises."""
    sock = connect(host, port)
    if sock is None:
        return Outcome.REFUSED
    with sock:
        try:
            with tls_context().wrap_socket(sock):
                outcome = Outcome.ANSWERED
        except (ssl.SSLError, ConnectionResetError):
            outcome = Outcome.CLOSED
    logger.info("%s:%d TLS handshake: %s", host, port, outcome.value)
    return outcome


def tls_peer_is_accepted(host: IPAddress, port: int, *, certfile: str | None = None, keyfile: str | None = None) -> bool:
    """Connects over TLS presenting certfile (or no certificate), and tells whether the server keeps the peer.

    The port must be a TLS listener whose protocol waits for the client to speak first
    (the messaging service). False if the handshake fails or the server sends an
    alert, resets or closes within ACCEPT_TIMEOUT after it; True if the read after
    the handshake times out. Bytes from the server count as accepted: the server
    kept the connection. A refused connect, a timeout in the connect or the
    handshake, a certificate or key the probe cannot load, and any other error raise.
    """
    # Outside the try below: a certificate that does not load is the probe's failure, not the server's verdict.
    ctx = tls_context(certfile, keyfile)
    sock = socket.create_connection((host, port), timeout=CONNECT_TIMEOUT)
    with sock:
        try:
            tls = ctx.wrap_socket(sock)
        except TimeoutError:
            raise  # a server that hangs in the handshake is neither verdict
        except (ssl.SSLError, ConnectionError) as e:
            # Rejected within the handshake (TLS 1.2, or an alert the client sees there).
            logger.info("%s:%d TLS peer with %s: rejected in the handshake: %s", host, port, certfile or "no certificate", e)
            return False
        with tls:
            tls.settimeout(ACCEPT_TIMEOUT)
            try:
                data = tls.recv(1)
            except TimeoutError:
                accepted, how = True, f"the connection is held open for {ACCEPT_TIMEOUT}s"
            except (ssl.SSLError, ConnectionError) as e:
                accepted, how = False, f"after the handshake: {e!r}"
            else:
                accepted = data != b""
                how = f"the server sent {data!r}" if accepted else "the server closed the connection"
    logger.info("%s:%d TLS peer with %s: %s, %s", host, port, certfile or "no certificate",
                "accepted" if accepted else "rejected", how)
    return accepted


def _connect_from_port(host: IPAddress, port: int, residue: int, modulus: int) -> socket.socket:
    """A TCP connection whose local port is residue mod modulus. A connect timeout raises.

    Linux gives connect() even ephemeral ports (odd ones are left to bind()), so without
    choosing the port every connection would land on the same shard of a listener that
    picks the shard by the client's port.
    """
    base = random.randrange(20000, 60000)
    for local_port in range(base - base % modulus + residue, base + 4000, modulus):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.bind(("", local_port))
        except OSError as e:
            sock.close()
            if e.errno == errno.EADDRINUSE:
                continue
            raise
        sock.settimeout(CONNECT_TIMEOUT)
        try:
            sock.connect((host, port))
        except BaseException:
            sock.close()
            raise
        return sock
    raise RuntimeError(f"no free local port = {residue} mod {modulus} near {base}")


@dataclass(frozen=True)
class Presented:
    """What one connection of presented_certificates() saw."""
    local_port: int
    certificate: x509.Certificate
    answer: object = None  # what `ask` returned on this connection, if given


def presented_certificates(host: IPAddress, port: int, *, connections: int, shards: int,
                           ask: Callable[[ssl.SSLSocket], object] | None = None) -> list[Presented]:
    """The certificate a TLS listener presents on each of `connections` connections held open together.

    Every shard of a node holds a credentials object of its own, and a reload rebuilds
    each of them, so a question about "the" certificate needs connections served by
    every shard. Which shard serves a connection: shard 0 owns the only listening socket
    (seastar never uses SO_REUSEPORT: seastar/include/seastar/core/reactor.hh:540) and
    hands each accepted connection on (seastar/src/net/posix-stack.cc:719-723)
      - by the client's port, `local port % smp`, on listeners with
        load_balancing_algorithm::port (the messaging service, the shard-aware CQL
        ports). Connection i comes from a local port equal to i mod `shards`, so
        `connections` >= `shards` reaches every shard;
      - otherwise to the shard with the fewest open connections of that listener
        (seastar/include/seastar/net/posix-stack.hh:68-76), so connections held open
        together are spread evenly when no other client is connected.
    `ask`, if given, is called on each connection after the handshake (for example to
    ask a CQL server which shard serves it), and its result is returned with it.
    A refused connect, a timeout and a failed handshake raise: the listener is expected
    to complete a TLS handshake.
    """
    socks: list[ssl.SSLSocket] = []
    try:
        for i in range(connections):
            sock = _connect_from_port(host, port, i % shards, shards)
            try:
                socks.append(tls_context().wrap_socket(sock))
            except BaseException:
                sock.close()
                raise
        presented = [Presented(s.getsockname()[1], x509.load_der_x509_certificate(s.getpeercert(binary_form=True)),
                               ask(s) if ask else None) for s in socks]
    finally:
        for s in socks:
            s.close()
    logger.info("%s:%d presents certificates with serial numbers %s%s", host, port,
                sorted({hex(p.certificate.serial_number) for p in presented}),
                f", answers {sorted({str(p.answer) for p in presented})}" if ask else "")
    return presented


# The alerts a server sends when it does not speak the TLS version the client offers:
# "protocol version", and "handshake failure" from a GnuTLS server limited to TLS 1.3
# (test/cqlpy/test_ssl.py::test_tls_versions accepts the same two).
_VERSION_REFUSED = {"TLSV1_ALERT_PROTOCOL_VERSION", "SSLV3_ALERT_HANDSHAKE_FAILURE"}


def negotiated_tls_version(host: IPAddress, port: int, version: ssl.TLSVersion) -> str | None:
    """Offers only `version` in a TLS handshake. The version agreed ("TLSv1.3"), or None if the server refused it.

    Only the server's refusal alerts count as None. A client that cannot offer the
    version, a refused connect, a timeout and any other error raise: none of them is
    the server's verdict.
    """
    ctx = tls_context()
    ctx.minimum_version = ctx.maximum_version = version
    sock = socket.create_connection((host, port), timeout=CONNECT_TIMEOUT)
    with sock:
        try:
            with ctx.wrap_socket(sock) as tls:
                agreed = tls.version()
        except ssl.SSLError as e:
            if e.reason not in _VERSION_REFUSED:
                raise
            logger.info("%s:%d refused %s: %s", host, port, version.name, e)
            return None
    logger.info("%s:%d accepted %s: %s", host, port, version.name, agreed)
    return agreed
