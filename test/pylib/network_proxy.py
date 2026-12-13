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
  report (``address_of`` translates). So a node that a test names to Scylla by
  address must be named by its proxy's: ``ignore_dead`` of removenode and
  replace by real address fails ("Host inet address ... not found"), host ids
  work; ``seeds`` given by real address reach the seed past its proxy.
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
from typing import Any, Iterable, Literal, Optional

from test.pylib.internal_types import IPAddress

logger = logging.getLogger(__name__)

INTERNODE_PORTS = (7000, 7001)
CONTROL_PORT = 8474
ANY = "*"

Direction = Literal["upstream", "downstream", "both"]

CHUNK = 64 * 1024
# Chunks a flow may hold back before its reader stops reading: the "window" of a
# stalled or slow flow, 16 MB. Much more than a TCP window, so that a long delay
# does not throttle a fast flow; under a cut, the sender sees its writes succeed
# until it is full, and all of it is delivered at once on heal.
QUEUE_CHUNKS = 256


@dataclass
class Rule:
    """What happens to the byte flow from ``src`` to ``dst`` (real addresses, or ``*``).

    ``action`` is ``pass`` (shape only) or ``drop`` (withhold the bytes);
    ``delay_ms`` +/- ``jitter_ms`` is added to every chunk; ``kbps`` caps each
    connection's flow, 0 for no cap (a node pair has several connections, each
    gets the cap).
    """
    src: str
    dst: str
    action: str = "pass"
    delay_ms: int = 0
    jitter_ms: int = 0
    kbps: int = 0

    def matches(self, src: str, dst: str) -> bool:
        return self.src in (ANY, src) and self.dst in (ANY, dst)


@dataclass
class FlowPolicy:
    """The rules that match one flow, combined: the harshest action, the longest delay, the narrowest cap."""
    action: str = "pass"
    delay_ms: int = 0
    jitter_ms: int = 0
    kbps: int = 0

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
            if rule.kbps and (not eff.kbps or rule.kbps < eff.kbps):
                eff.kbps = rule.kbps
        return eff


# ---------------------------------------------------------------------------
# The server: runs in its own process, ``python -m test.pylib.network_proxy``.
# ---------------------------------------------------------------------------

@dataclass(eq=False)
class Connection:
    src: str
    dst: str
    port: int
    # Kept only to close the connection: the writer to the node that connected and the one to the node it reaches.
    src_writer: asyncio.StreamWriter
    dst_writer: asyncio.StreamWriter
    closed: bool = False
    # The node whose host "crashed" as far as this connection goes; see Proxy.orphan().
    orphan_of: Optional[str] = None
    # Whether that node's end of the connection is gone.
    orphan_lost: bool = False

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
        self.nodes: dict[str, str] = {}             # real address -> proxy address
        self.listeners: dict[str, list[asyncio.Server]] = {}
        self.rules: list[Rule] = []
        self.connections: set[Connection] = set()
        self.bytes: dict[tuple[str, str, int], int] = {}   # (src, dst, port) -> bytes carried
        self.rng = random.Random()
        self.log = logging.getLogger("proxy")

    # -- control --

    async def add_node(self, node: str, proxy: str, ports: Iterable[int]) -> None:
        await self.remove_node(node)
        servers = []
        try:
            for port in ports:
                server = await asyncio.start_server(lambda r, w, node=node, port=port: self.serve(node, port, r, w),
                                                    host=proxy, port=port, reuse_address=True)
                servers.append(server)
        except BaseException:
            for server in servers:
                server.close()
            raise
        self.nodes[node] = proxy
        self.listeners[node] = servers
        self.log.info("proxy %s -> %s on ports %s", proxy, node, list(ports))

    async def remove_node(self, node: str) -> None:
        servers = self.listeners.pop(node, [])
        for server in servers:
            server.close()
        self.nodes.pop(node, None)
        # Before waiting for the listeners: wait_closed() waits for their connections too.
        for conn in [c for c in self.connections if node in (c.src, c.dst)]:
            conn.close()
        for server in servers:
            await server.wait_closed()

    def set_rules(self, rules: list[Rule]) -> None:
        """Replace the rule set; every open connection follows the new one from its next chunk on."""
        self.rules = rules
        self.log.info("rules: %s", [asdict(r) for r in rules])

    def orphan(self, node: str, peer: str) -> int:
        """Make the open connections between ``node`` and ``peer`` look to ``peer`` as if the
        host of ``node`` crashed; return how many there are.

        Nothing from ``node`` reaches ``peer`` on them any more, not even the close of the
        connection when ``node`` is killed. What ``peer`` sends is lost; once ``node`` is gone
        and listens again, it is answered with a reset instead, as a rebooted host answers a
        connection it does not know, unless the flow to ``node`` is cut. Connections opened
        later are not affected.
        """
        conns = [c for c in self.connections if {c.src, c.dst} == {node, peer}]
        for conn in conns:
            conn.orphan_of = node
        self.log.info("orphaned %d connections of %s with %s", len(conns), node, peer)
        return len(conns)

    async def listens(self, node: str, port: int) -> bool:
        try:
            _, writer = await asyncio.open_connection(node, port)
        except OSError:
            return False
        writer.transport.abort()
        return True

    def state(self) -> dict[str, Any]:
        return {"nodes": dict(self.nodes), "rules": [asdict(r) for r in self.rules],
                "connections": sorted((c.src, c.dst, c.port) for c in self.connections),
                "bytes": [[src, dst, port, n] for (src, dst, port), n in sorted(self.bytes.items())]}

    # -- data path --

    def policy_for(self, src: str, dst: str) -> FlowPolicy:
        return FlowPolicy.of(self.rules, src, dst)

    async def serve(self, node: str, port: int, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        src = peer[0] if peer else "?"
        try:
            up_reader, up_writer = await asyncio.open_connection(node, port)
        except OSError as exc:
            self.log.debug("%s -> %s:%d: upstream unreachable (%s)", src, node, port, exc)
            writer.transport.abort()
            return
        conn = Connection(src, node, port, writer, up_writer)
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
        or a cap holds every later chunk back as TCP would.

        An EOF is passed on as an EOF, so the other direction carries on (a
        half-closed connection still gets its answer); an error resets the whole
        connection, as the peer's reset would.
        """
        queue: asyncio.Queue[tuple[float, bytes] | None] = asyncio.Queue(QUEUE_CHUNKS)
        flow = (src, dst, conn.port)

        async def hold() -> None:
            while not conn.closed:
                await asyncio.sleep(0.05)

        async def read() -> None:
            try:
                while True:
                    try:
                        data = await reader.read(CHUNK)
                    except (OSError, asyncio.IncompleteReadError):
                        if conn.orphan_of != src:
                            raise
                        data = b""
                    if conn.orphan_of == src:
                        # The lost node's bytes and its close stay hidden from its peer.
                        if not data:
                            conn.orphan_lost = True
                            await hold()
                            break
                        continue
                    if conn.orphan_of and data:
                        # A reset is the answer of the node's next process; until the one
                        # that had the connection is gone, the bytes are just lost.
                        if conn.orphan_lost and self.policy_for(src, dst).action != "drop" and await self.listens(dst, conn.port):
                            self.log.debug("reset orphaned %s -> %s:%d", conn.src, conn.dst, conn.port)
                            conn.close()
                            break
                        continue
                    if not data:
                        break
                    eff = self.policy_for(src, dst)
                    due = time.monotonic()
                    if eff.delay_ms:
                        due += (eff.delay_ms + self.rng.uniform(-eff.jitter_ms, eff.jitter_ms)) / 1000
                    await queue.put((due, data))
            except (OSError, asyncio.IncompleteReadError):
                conn.close()
            # The writer consumes until it sees None, unless it has given up, in which
            # case this task is cancelled: the put cannot block forever.
            await queue.put(None)

        async def write() -> None:
            while (item := await queue.get()) is not None:
                due, data = item
                await asyncio.sleep(max(0.0, due - time.monotonic()))
                sent = 0
                while sent < len(data):
                    while (eff := self.policy_for(src, dst)).action == "drop" and not conn.closed:
                        await asyncio.sleep(0.05)
                    if conn.closed:
                        return
                    if eff.kbps:
                        # A cap paces the bytes before they leave, in slices of a twentieth of
                        # a second, so that a single chunk, however large, is throttled too.
                        # The rules are read again for every slice: a cut that comes during
                        # the pause withholds the rest of the chunk, a heal lifts the cap.
                        piece = data[sent:sent + max(1024, eff.kbps * 1024 // 20)]
                        await asyncio.sleep(len(piece) / (eff.kbps * 1024))
                        if self.policy_for(src, dst).action == "drop" or conn.closed:
                            continue
                    else:
                        piece = data[sent:]
                    writer.write(piece)
                    await writer.drain()
                    sent += len(piece)
                    self.bytes[flow] = self.bytes.get(flow, 0) + len(piece)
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
        elif op == "orphan":
            reply = {"connections": proxy.orphan(request["node"], request["peer"])}
        elif op == "state":
            reply = proxy.state()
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
    server = await asyncio.start_server(lambda r, w: control(proxy, r, w), host=host, port=port)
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
        """One control call; raises RuntimeError on an error reply and OSError when unreachable."""

        def call() -> Any:
            with socket.create_connection((self.host, self.port), timeout=10) as sock:
                sock.sendall((json.dumps(request) + "\n").encode())
                data = b""
                while not data.endswith(b"\n"):
                    chunk = sock.recv(65536)
                    if not chunk:
                        break
                    data += chunk
            return json.loads(data) if data else {}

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
        await self._request({"op": "remove_node", "node": node})
        self.addresses.pop(node, None)

    async def set_rules(self, rules: list[Rule]) -> None:
        await self._request({"op": "rules", "rules": [asdict(r) for r in rules]})

    async def orphan(self, node: IPAddress, peer: IPAddress) -> int:
        return (await self._request({"op": "orphan", "node": node, "peer": peer}))["connections"]

    async def state(self) -> dict[str, Any]:
        return await self._request({"op": "state"})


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

    async def _set(self, rules: list[Rule]) -> None:
        """Replace the rule set; the caller holds the lock."""
        await self.server.set_rules(rules)
        self._rules = rules
        logger.info("Network proxy rules: %s", [asdict(r) for r in rules])

    async def _push(self, rules: Iterable[Rule]) -> None:
        rules = list(rules)
        known = set(self.server.addresses)
        for rule in rules:
            for addr in (rule.src, rule.dst):
                if addr != ANY and addr not in known:
                    raise ValueError(f"{addr} is not the real address of a proxied node; "
                                     f"the proxied nodes are {sorted(known)}")
        async with self._lock:
            await self._set(self._rules + rules)

    def addresses(self) -> dict[IPAddress, IPAddress]:
        """Every proxied node's real address -> the address it advertises to its peers."""
        return dict(self.server.addresses)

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

    async def bandwidth(self, node: IPAddress, kbps: int, *, direction: Direction = "both") -> None:
        """Cap the internode bytes between ``node`` and every peer at ``kbps`` kilobytes per second, per
        direction and per connection: two nodes keep several connections, each gets the cap."""
        if kbps <= 0:
            raise ValueError(f"kbps must be positive, got {kbps}")
        flows = self._flows(str(node), direction)
        logger.info("Capping %s at %d kB/s (%s)", node, kbps, direction)
        await self._push(Rule(s, d, kbps=kbps) for s, d in flows)

    async def orphan(self, node: IPAddress, peer: IPAddress) -> int:
        """Make the open connections between ``node`` and ``peer`` half-open on the side of
        ``peer``, as after a crash of the host of ``node``; return how many there are.

        To be called before ``node`` is killed: ``peer`` does not see its connections to
        ``node`` close. What it sends on them is lost. Once ``node`` is gone and listens
        again, it gets a reset instead, as from a rebooted host, unless the flow from
        ``peer`` to ``node`` is cut. Connections opened later work.
        Not a rule: ``heal`` does not undo it, the connections stay orphaned until closed.
        """
        self.address_of(node), self.address_of(peer)
        logger.info("Orphaning the connections of %s with %s", node, peer)
        return await self.server.orphan(node, peer)

    async def heal(self) -> None:
        """Remove every rule: the withheld bytes are delivered."""
        logger.info("Healing: removing every network proxy rule")
        async with self._lock:
            await self._set([])


if __name__ == "__main__":
    main()
