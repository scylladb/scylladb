#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Cut, degrade or delay the network of a test cluster through a TCP proxy.

The nodes of a test cluster are plain processes on the loopback device, one
127.X.Z.W address each, and they talk to each other over TCP (internode RPC on
port 7000). Acting on that traffic with packet filter or traffic control rules
needs CAP_NET_ADMIN, which the harness does not have. A userspace proxy needs
nothing: a proxied node keeps listening on its own address, but advertises the
address of its proxy (``broadcast_address``) to its peers, so every connection
a peer opens to it goes through the proxy. Scylla supports a ``broadcast_address``
that differs from the ``listen_address`` for nodes behind NAT, and binds its own
outgoing connections to the listen address, so the proxy sees every connection
under the real address of the peer that opened it.

That last point is what makes the rules *pair-wise*: a connection from S to D
carries two byte flows, S->D and D->S, and the proxy of D knows both ends. A
rule names a flow by its two real addresses (``*`` for any), and applies to that
flow on whichever proxy sees it: the flow A->B runs through B's proxy on the
connections A opened, and through A's proxy on the connections B opened. So a
cut of A->B stalls A's bytes to B everywhere, exactly like a packet filter rule
``ip saddr A ip daddr B drop``, and a partition of A and B is two such rules.

One ``ProxyServer`` process per cluster, started by the cluster when a test
enables proxying (``ScyllaCluster.enable_network_proxy``, before the cluster has
any server), with one listener per node and proxied port. ``NetworkProxy`` is
what a test gets (the ``network_proxy`` fixture): ``cut``/``partition``/
``isolate``/``heal``, the way a packet filter would cut the links, plus what a
packet filter cannot do: ``delay`` and ``bandwidth``. A test that does not
request the fixture gets no proxy and an unchanged cluster.

What a proxy cannot do, and how this module maps it:

* It sees bytes, not packets. A cut withholds the bytes of the flow (the
  connections hang, as with lost packets). A connect to a cut-off node still
  succeeds at the TCP level, since the proxy accepts it; the RPC handshake
  behind it then hangs.
* Only the internode ports (7000, 7001) are proxied. Clients (CQL), the REST
  API and the metrics reach the node at its real address, so the rules never
  affect the harness's driver or its REST calls.
* The peers know a node by its proxy's address: that is what gossip, the
  failure detector REST API, ``system.peers.peer`` and ``nodetool status``
  report (``address_of`` translates). The harness translates the addresses it
  passes to Scylla itself (``seeds``, ``ignore_dead`` of removenode and
  replace); a test that names a node to Scylla on its own must use
  ``address_of``.
* ``prefer_local=true`` in the property file would make the peers connect to
  a node's real address (gossiped as INTERNAL_IP), past its proxy, and
  ``listen_on_broadcast_address`` would make the node bind its proxy's address:
  the harness refuses both for a proxied server.
* Replacing a proxied node is supported by host id on a new address only;
  replacing it by address, on the same address, and changing its address are
  refused: the peers know the node only by its proxy's address.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import pathlib
import random
import socket
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from typing import Any, Callable, Iterable, Literal, Optional

from test.pylib.internal_types import IPAddress

logger = logging.getLogger(__name__)

INTERNODE_PORTS = (7000, 7001)
CONTROL_PORT = 8474
CONTROL_LINE_LIMIT = 16 * 1024 * 1024
ANY = "*"

Direction = Literal["upstream", "downstream", "both"]

CHUNK = 64 * 1024
# Bytes a flow may hold back before its reader stops reading: the "window" of a
# stalled or slow flow. Much more than a TCP window, so that a long delay does not
# throttle a fast flow; under a cut, the sender sees its writes succeed until it is
# full, and all of it is delivered at once on heal. Counted in bytes, not reads: a
# read of a few small messages takes as little room as they do.
QUEUE_BYTES = 16 * 1024 * 1024


@dataclass
class Rule:
    """What happens to the byte flow from ``src`` to ``dst`` (real addresses, or ``*``).

    ``action`` is ``pass`` (shape only) or ``drop`` (withhold the bytes);
    ``delay_ms`` +/- ``jitter_ms`` is added to every chunk; ``kib_per_s`` caps
    each connection's flow in KiB/s, 0 for no cap (a node pair has several
    connections, each gets the cap).
    """
    src: str
    dst: str
    action: str = "pass"
    delay_ms: int = 0
    jitter_ms: int = 0
    kib_per_s: int = 0

    def matches(self, src: str, dst: str) -> bool:
        return self.src in (ANY, src) and self.dst in (ANY, dst)


@dataclass
class FlowPolicy:
    """The rules that match one flow, combined: the harshest action, the longest delay, the narrowest cap."""
    action: str = "pass"
    delay_ms: int = 0
    jitter_ms: int = 0
    kib_per_s: int = 0

    @classmethod
    def of(cls, rules: Iterable[Rule], src: str, dst: str) -> FlowPolicy:
        eff = cls()
        for rule in rules:
            if not rule.matches(src, dst):
                continue
            if rule.action == "drop":
                eff.action = "drop"
            eff.delay_ms = max(eff.delay_ms, rule.delay_ms)
            eff.jitter_ms = max(eff.jitter_ms, rule.jitter_ms)
            if rule.kib_per_s and (not eff.kib_per_s or rule.kib_per_s < eff.kib_per_s):
                eff.kib_per_s = rule.kib_per_s
        return eff


# ---------------------------------------------------------------------------
# The server: runs in its own process, ``python -m test.pylib.network_proxy``.
# ---------------------------------------------------------------------------

@dataclass(eq=False)
class Connection:
    src: str
    dst: str
    # Kept only to close the connection: the writer to the node that connected and the one to the node it reaches.
    src_writer: asyncio.StreamWriter
    dst_writer: asyncio.StreamWriter
    closed: bool = False

    def close(self, graceful: bool = False) -> None:
        """Close both ends: ``graceful`` delivers what is still buffered first, otherwise both are reset."""
        self.closed = True
        for writer in (self.src_writer, self.dst_writer):
            try:
                if graceful:
                    writer.transport.close()
                else:
                    writer.transport.abort()
            except Exception:  # noqa: BLE001 - closing a dead transport is fine
                pass


class Proxy:
    """The proxies of one cluster: listeners, connections and the rule set."""

    def __init__(self) -> None:
        self.listeners: dict[str, list[asyncio.Server]] = {}   # by the node's real address
        self.rules: list[Rule] = []
        # Bumped by every rule change: a chunk queued under older rules is re-timed (see pump()).
        self.generation = 0
        self.connections: set[Connection] = set()
        # Accepted clients still connecting to their node, i.e. not in `connections` yet: (node, writer).
        self.connecting: set[tuple[str, asyncio.StreamWriter]] = set()
        self.rng = random.Random()
        self.log = logging.getLogger("proxy")
        # Control requests run one at a time: two add_node() of a node must not interleave.
        self.control_lock = asyncio.Lock()

    # -- control --

    async def add_node(self, node: str, proxy: str, ports: Iterable[int]) -> None:
        await self.remove_node(node)
        # Registered before the listeners start: serve() accepts only the clients of the current ones.
        servers: list[asyncio.Server] = []
        self.listeners[node] = servers
        try:
            for port in ports:
                server = await asyncio.start_server(
                    lambda r, w, node=node, port=port: self.serve(node, port, servers, r, w),
                    host=proxy, port=port, reuse_address=True)
                servers.append(server)
        except BaseException:
            if self.listeners.get(node) is servers:
                del self.listeners[node]
            for server in servers:
                server.close()
            raise
        self.log.info("proxy %s -> %s on ports %s", proxy, node, list(ports))

    async def remove_node(self, node: str) -> None:
        servers = self.listeners.pop(node, [])
        for server in servers:
            server.close()
        # Before waiting for the listeners: wait_closed() waits for their connections too,
        # including those still connecting to the node (serve() drops them once connected).
        for conn in [c for c in self.connections if node in (c.src, c.dst)]:
            conn.close()
        for _, writer in [c for c in self.connecting if c[0] == node]:
            writer.transport.abort()
        for server in servers:
            await server.wait_closed()

    def set_rules(self, rules: list[Rule]) -> None:
        """Replace the rule set; every open connection follows the new one within 50 ms."""
        self.rules = rules
        self.generation += 1
        self.log.info("rules: %s", [asdict(r) for r in rules])

    # -- data path --

    def policy_for(self, src: str, dst: str) -> FlowPolicy:
        return FlowPolicy.of(self.rules, src, dst)

    async def serve(self, node: str, port: int, listeners: list[asyncio.Server],
                    reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.listeners.get(node) is not listeners:
            # Accepted before remove_node() closed the listener, but started after it looked for
            # the clients to abort.
            writer.transport.abort()
            return
        peer = writer.get_extra_info("peername")
        src = peer[0] if peer else "?"
        pending = (node, writer)
        self.connecting.add(pending)
        try:
            up_reader, up_writer = await asyncio.open_connection(node, port)
        except OSError as exc:
            self.log.debug("%s -> %s:%d: upstream unreachable (%s)", src, node, port, exc)
            writer.transport.abort()
            return
        finally:
            self.connecting.discard(pending)
        if writer.transport.is_closing():
            # remove_node() aborted the client while we were connecting.
            up_writer.transport.abort()
            return
        conn = Connection(src, node, writer, up_writer)
        self.connections.add(conn)
        self.log.debug("opened %s -> %s:%d", src, node, port)
        try:
            await asyncio.gather(self.pump(conn, reader, up_writer, src, node),
                                 self.pump(conn, up_reader, writer, node, src))
        finally:
            self.connections.discard(conn)
            # Both flows ended with an EOF: let the buffered bytes out. Otherwise one of them
            # failed, and it is closed already.
            conn.close(graceful=not conn.closed)
            self.log.debug("closed %s -> %s:%d", src, node, port)

    async def pump(self, conn: Connection, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                   src: str, dst: str) -> None:
        """Carry the flow ``src`` -> ``dst`` of one connection through its rules.

        A reader task queues the chunks with the time each one is due, a writer
        task delivers them in order: a delay does not throttle the flow, a cut
        or a cap holds every later chunk back as TCP would. A chunk follows the
        rules in force: when they change while it waits, its due time is drawn
        again from the time it was read, so a heal releases it, and a heal
        followed by a shorter delay does not keep it to the old one.

        An EOF is passed on as an EOF, so the other direction carries on (a
        half-closed connection still gets its answer); an error resets the whole
        connection, as the peer's reset would.
        """
        # (read at, due, the rule generation `due` was drawn under, data)
        queue: asyncio.Queue[tuple[float, float, int, bytes] | None] = asyncio.Queue()
        queued = 0  # bytes in `queue`, at most QUEUE_BYTES
        room = asyncio.Condition()

        def due_from(read_at: float) -> float:
            eff = self.policy_for(src, dst)
            if not eff.delay_ms:
                return read_at
            return read_at + (eff.delay_ms + self.rng.uniform(-eff.jitter_ms, eff.jitter_ms)) / 1000

        async def read() -> None:
            nonlocal queued
            try:
                while True:
                    async with room:
                        await room.wait_for(lambda: queued < QUEUE_BYTES)
                    data = await reader.read(CHUNK)
                    if not data:
                        break
                    read_at = time.monotonic()
                    queued += len(data)
                    queue.put_nowait((read_at, due_from(read_at), self.generation, data))
            except (OSError, asyncio.IncompleteReadError):
                conn.close()
            # The writer consumes until it sees None, unless it has given up, in which
            # case this task is cancelled.
            queue.put_nowait(None)

        async def write() -> None:
            nonlocal queued
            while (item := await queue.get()) is not None:
                read_at, due, generation, data = item
                sent = 0
                while sent < len(data):
                    # Before every slice, until the chunk is due and its flow is not cut: in short
                    # steps, re-timed after a rule change, so that a heal releases the delayed
                    # chunks and a new delay holds back the rest of a chunk under a cap.
                    while not conn.closed:
                        if generation != self.generation:
                            due, generation = due_from(read_at), self.generation
                        eff = self.policy_for(src, dst)
                        left = due - time.monotonic()
                        if eff.action != "drop" and left <= 0:
                            break
                        await asyncio.sleep(0.05 if eff.action == "drop" else min(left, 0.05))
                    if conn.closed:
                        return
                    if eff.kib_per_s:
                        # A cap paces the bytes before they leave, in slices of a twentieth of
                        # a second, so that a single chunk, however large, is throttled too.
                        # A rule change during the pause sends the slice back through the
                        # rules: a cut withholds the rest of the chunk, a delay holds it
                        # back, a heal lifts the cap.
                        # No minimum slice: it would stretch the pause under a low cap, and
                        # with it the time a heal takes to show.
                        piece = data[sent:sent + eff.kib_per_s * 1024 // 20]
                        await asyncio.sleep(len(piece) / (eff.kib_per_s * 1024))
                        if generation != self.generation or conn.closed:
                            continue
                    else:
                        piece = data[sent:]
                    writer.write(piece)
                    await writer.drain()
                    sent += len(piece)
                queued -= len(data)
                async with room:
                    room.notify()
            if not conn.closed and writer.can_write_eof():
                writer.write_eof()

        reading = asyncio.create_task(read())
        try:
            await write()
        except (OSError, RuntimeError):
            conn.close()
        finally:
            reading.cancel()
            # Waits for the reader without swallowing a cancellation of this task.
            await asyncio.gather(reading, return_exceptions=True)


async def control(proxy: Proxy, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """One control request: a JSON object on a line, a JSON answer on a line."""
    try:
        line = await reader.readline()
        if not line:
            return
        request = json.loads(line)
        op = request.get("op")
        async with proxy.control_lock:
            if op == "ping":
                reply: dict[str, Any] = {}
            elif op == "add_node":
                await proxy.add_node(request["node"], request["proxy"], request["ports"])
                reply = {}
            elif op == "remove_node":
                await proxy.remove_node(request["node"])
                reply = {}
            elif op == "rules":
                proxy.set_rules([Rule(**r) for r in request["rules"]])
                reply = {}
            else:
                reply = {"error": f"unknown op {op!r}"}
    except Exception as exc:  # noqa: BLE001 - reported to the caller
        proxy.log.exception("control request failed")
        reply = {"error": f"{type(exc).__name__}: {exc}"}
    writer.write((json.dumps(reply) + "\n").encode())
    try:
        await writer.drain()
    finally:
        writer.close()


async def serve(host: str, port: int) -> None:
    proxy = Proxy()
    # A rule set is one line: room for the partition of any test cluster.
    server = await asyncio.start_server(lambda r, w: control(proxy, r, w), host=host, port=port, limit=CONTROL_LINE_LIMIT)
    proxy.log.info("control on %s:%d", host, port)
    # The parent keeps our stdin open; when it goes away, so do we.
    await asyncio.to_thread(sys.stdin.buffer.read)
    proxy.log.info("stdin closed, exiting")
    server.close()
    for conn in list(proxy.connections):
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="network proxy of a test.py cluster")
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=CONTROL_PORT)
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    logging.basicConfig(level=args.log_level, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(serve(args.host, args.port))


# ---------------------------------------------------------------------------
# The client side: in the harness.
# ---------------------------------------------------------------------------

class ProxyServer:
    """The proxy process of one cluster and its control connection.

    Each node's proxy listens on a separate leased address, on the internode
    ports, with the node's real address as the upstream; the proxy's address is
    what the node advertises in ``broadcast_address``. Requests run in threads,
    so they work from whichever event loop calls them.
    """

    def __init__(self, host: IPAddress, process: subprocess.Popen, log_path: pathlib.Path, log_file):
        self.host = host
        self.port = CONTROL_PORT
        self.log_path = log_path
        self._process = process
        self._log_file = log_file
        # Real address -> advertised (proxy) address of every node added so far, for the logs.
        self.addresses: dict[IPAddress, IPAddress] = {}

    @classmethod
    async def start(cls, host: IPAddress, vardir: pathlib.Path, name: Optional[str] = None) -> ProxyServer:
        """Start the proxy process with its control port on ``host``, logging under ``vardir``
        (``netproxy-<name>.log``, the host by default)."""
        log_path = vardir / f"netproxy-{name or host}.log"
        log_file = log_path.open("wb")
        repo_root = pathlib.Path(__file__).resolve().parents[2]
        process = subprocess.Popen([sys.executable, "-m", "test.pylib.network_proxy", "--host", host,
                                    "--port", str(CONTROL_PORT)],
                                   cwd=repo_root, stdin=subprocess.PIPE, stdout=log_file, stderr=subprocess.STDOUT)
        server = cls(host, process, log_path, log_file)
        deadline = time.time() + 30
        try:
            while True:
                if process.poll() is not None:
                    raise RuntimeError(f"the network proxy exited with {process.returncode}, see {log_path}")
                try:
                    await server._request({"op": "ping"})
                    logger.info("Started the network proxy on %s:%d (pid %d), log in %s",
                                host, CONTROL_PORT, process.pid, log_path)
                    return server
                except OSError as exc:
                    if time.time() > deadline:
                        raise RuntimeError(f"the network proxy on {host}:{CONTROL_PORT} did not come up: {exc}") from exc
                await asyncio.sleep(0.05)
        except BaseException:
            # Nobody else knows the process yet: it must not outlive a failed or cancelled start.
            server.stop()
            raise

    def stop(self) -> None:
        """Close the process's stdin, which makes it exit; kill it if it does not."""
        if self._process.poll() is None:
            if self._process.stdin and not self._process.stdin.closed:
                self._process.stdin.close()
            try:
                self._process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait()
        self._log_file.close()

    async def _request(self, request: dict[str, Any]) -> Any:
        """One control call; raises RuntimeError on an error reply and OSError when the proxy is
        unreachable or goes away without a reply."""

        def call() -> Any:
            with socket.create_connection((self.host, self.port), timeout=10) as sock:
                sock.sendall((json.dumps(request) + "\n").encode())
                data = b""
                while not data.endswith(b"\n"):
                    chunk = sock.recv(65536)
                    if not chunk:
                        raise ConnectionError(f"the network proxy closed the control connection without a reply "
                                              f"to {request['op']!r}, see {self.log_path}")
                    data += chunk
            return json.loads(data)

        reply = await asyncio.to_thread(call)
        if "error" in reply:
            raise RuntimeError(f"network proxy: {reply['error']}")
        return reply

    async def add_node(self, node: IPAddress, proxy_addr: IPAddress, ports: Iterable[int] = INTERNODE_PORTS) -> None:
        """Create the proxy for ``node``: ``proxy_addr`` in front of ``node`` on the internode ports."""
        await self._request({"op": "add_node", "node": node, "proxy": proxy_addr, "ports": list(ports)})
        self.addresses[node] = proxy_addr
        logger.info("Proxy %s -> %s on ports %s; the nodes advertise (real -> advertised): %s",
                    proxy_addr, node, list(ports), dict(self.addresses))

    async def remove_node(self, node: IPAddress) -> None:
        """Remove the proxy of ``node`` (a server that failed to join) and close its connections."""
        try:
            await self._request({"op": "remove_node", "node": node})
        finally:
            # Even without a reply: the node's next start then registers it again (add_node replaces).
            self.addresses.pop(node, None)

    async def set_rules(self, rules: list[Rule]) -> None:
        await self._request({"op": "rules", "rules": [asdict(r) for r in rules]})


class NetworkProxy:
    """Cuts and degradations of the links between nodes, as rules on their proxies.

    The nodes are named by their real addresses (``ServerInfo.ip_addr``); a rule naming
    any other address (e.g. a proxy's) is refused, since it would match nothing.
    ``address_of`` gives the address the peers know a node by, which is what the
    gossiper reports for it.

    A cut withholds the bytes, so requests hang until they time out, like packets lost
    on the way. Each call adds to the rules in place; ``heal`` removes them all. The rule
    set is replaced as a whole on the proxy, so a change takes effect at once on every
    connection it covers.
    """

    def __init__(self, server: ProxyServer):
        self.server = server
        self._rules: list[Rule] = []
        # Each change reads the rule set and replaces it on the proxy: concurrent changes
        # (e.g. two cuts under asyncio.gather) must not both start from the same old set.
        self._lock = asyncio.Lock()

    @staticmethod
    def _addresses(addrs: IPAddress | Iterable[IPAddress]) -> list[str]:
        return [str(addrs)] if isinstance(addrs, str) else [str(a) for a in addrs]

    async def _change(self, update: Callable[[list[Rule]], list[Rule]]) -> None:
        """Replace the rule set by ``update`` of it, after every change called before this one.

        The request runs in a thread and outlives a cancelled caller. The change is shielded,
        so that it holds the lock until the proxy has answered: otherwise the heal on
        teardown could overtake a cancelled cut, which would then stay in place.
        """
        async def change() -> None:
            async with self._lock:
                rules = update(self._rules)
                await self.server.set_rules(rules)
                self._rules = rules
                logger.info("Network proxy rules: %s", [asdict(r) for r in rules])

        await asyncio.shield(change())

    async def _push(self, rules: Iterable[Rule]) -> None:
        rules = list(rules)
        known = set(self.server.addresses)
        for rule in rules:
            for addr in (rule.src, rule.dst):
                if addr != ANY and addr not in known:
                    raise ValueError(f"{addr} is not the real address of a proxied node; "
                                     f"the proxied nodes are {sorted(known)}")
        await self._change(lambda current: current + rules)

    def address_of(self, node: IPAddress) -> IPAddress:
        """The address ``node`` advertises to its peers, i.e. the address of its proxy."""
        if node not in self.server.addresses:
            raise ValueError(f"{node} is not a proxied node; the proxied ones are {sorted(self.server.addresses)}")
        return self.server.addresses[node]

    async def cut(self, src: IPAddress | Iterable[IPAddress], dst: IPAddress | Iterable[IPAddress]) -> None:
        """Cut the internode flow from every ``src`` to every ``dst``, the other way untouched.

        The bytes from ``src`` to ``dst`` are withheld on every connection between them,
        whoever opened it, as packets from ``src`` to ``dst`` would be lost: neither side's
        requests to the other complete.
        """
        srcs, dsts = self._addresses(src), self._addresses(dst)
        logger.info("Cutting %s -> %s", srcs, dsts)
        await self._push(Rule(s, d, action="drop") for s in srcs for d in dsts if s != d)

    async def partition(self, side_a: IPAddress | Iterable[IPAddress], side_b: IPAddress | Iterable[IPAddress]) -> None:
        """Cut every internode flow between the two sides, both ways; nodes within a side stay connected."""
        a, b = self._addresses(side_a), self._addresses(side_b)
        logger.info("Partitioning %s | %s", a, b)
        await self._push([Rule(s, d, action="drop") for s in a for d in b if s != d]
                         + [Rule(d, s, action="drop") for s in a for d in b if s != d])

    async def isolate(self, node: IPAddress, peers: Iterable[IPAddress]) -> None:
        """Cut ``node`` from each of ``peers``, both ways. The peers stay connected to each other."""
        await self.partition(node, peers)

    @staticmethod
    def _flows(node: str, direction: Direction) -> list[tuple[str, str]]:
        """The flows a degradation of ``node`` applies to: ``upstream`` is what its peers send to it,
        ``downstream`` what it sends to them, ``both`` the two."""
        if direction not in ("upstream", "downstream", "both"):
            raise ValueError(f"direction must be upstream, downstream or both, got {direction!r}")
        flows = []
        if direction in ("upstream", "both"):
            flows.append((ANY, node))
        if direction in ("downstream", "both"):
            flows.append((node, ANY))
        return flows

    async def delay(self, node: IPAddress, ms: int, jitter_ms: int = 0, *, direction: Direction = "both") -> None:
        """Delay the internode bytes between ``node`` and every peer by ``ms`` +/- ``jitter_ms``, per direction:
        with ``both``, a request to the node and its answer each pay it once, and so do a request from the
        node and its answer."""
        if ms < 0 or jitter_ms < 0 or jitter_ms > ms:
            raise ValueError(f"need 0 <= jitter_ms <= ms, got ms={ms}, jitter_ms={jitter_ms}")
        flows = self._flows(str(node), direction)
        logger.info("Delaying %s by %dms +/- %dms (%s)", node, ms, jitter_ms, direction)
        await self._push(Rule(s, d, delay_ms=ms, jitter_ms=jitter_ms) for s, d in flows)

    async def bandwidth(self, node: IPAddress, kib_per_s: int, *, direction: Direction = "both") -> None:
        """Cap the internode bytes between ``node`` and every peer at ``kib_per_s`` KiB per second, per
        direction and per connection: two nodes keep several connections, each gets the cap."""
        if kib_per_s <= 0:
            raise ValueError(f"kib_per_s must be positive, got {kib_per_s}")
        flows = self._flows(str(node), direction)
        logger.info("Capping %s at %d KiB/s (%s)", node, kib_per_s, direction)
        await self._push(Rule(s, d, kib_per_s=kib_per_s) for s, d in flows)

    async def heal(self) -> None:
        """Remove every rule: the withheld bytes are delivered."""
        logger.info("Healing: removing every network proxy rule")
        await self._change(lambda _: [])


if __name__ == "__main__":
    main()
