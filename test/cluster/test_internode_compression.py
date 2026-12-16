#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import logging
import asyncio
import time

import psutil
import pytest

from test.pylib.host_registry import HostRegistry
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.internal_types import IPAddress
from test.pylib.util import wait_for
from test.cluster.util import new_test_keyspace, new_test_table
from cassandra.cluster import ConsistencyLevel

logger = logging.getLogger(__name__)

PLAIN_PORT = 7000
SSL_PORT = 7001
# (mode, dcs, extra_config) for dc and rack internode_compression/internode_encryption. The rack
# case puts both dc1 nodes in one rack, so RF=2 in dc1 is not rf-rack-valid.
DC_RACK_PARAMS = [
    pytest.param("dc", (('dc1','rack1'), ('dc1', 'rack2'), ('dc2', 'rack3')), {}, id="dc"),
    pytest.param("rack", (('dc1','rack1'), ('dc1', 'rack1'), ('dc2', 'rack2')), {'rf_rack_valid_keyspaces': False}, id="rack"),
]


class Stats:
    def __init__(self):
        self.bytes_written = 0
        self.max_packet_size = 0

    def add(self, n: int):
        self.bytes_written = self.bytes_written + n;
        self.max_packet_size = max(self.max_packet_size, n)

# Simple python async io proxy type
class Proxy:
    def __init__(self, listen_addr: str, dest_addr: str, port:int = PLAIN_PORT):
        self.list_addr = listen_addr
        self.dest_addr = dest_addr
        self.port = port
        self.server = None
        self.stats = Stats()
        self.conn_id = 0

    def reset(self):
        self.stats = Stats()

    async def start(self):
        # IO worker per direction
        async def pipe(reader, writer, src, dst, cid):
            logger.debug("pipe %s %s -> %s:%s", cid, src, dst, self.port)
            try:
                written = 0
                while not reader.at_eof():
                    buf = await reader.read(64*1024)
                    n = len(buf)
                    if n == 0:
                        break
                    self.stats.add(n)
                    written = written + n
                    writer.write(buf)
                    await writer.drain()
                    #logger.debug("pipe wrote %s %s -> %s:%s, %s", cid, src, dst, self.port, n)

                if writer.can_write_eof():
                    writer.write_eof()
            except Exception as e:
                logger.debug("pipe error %s %s -> %s:%s, %s (%s)", cid, src, dst, self.port, e, e.__class__)
            finally:
                logger.debug("end pipe %s %s -> %s:%s", cid, src, dst, self.port)
                writer.close()
                await writer.wait_closed()

        # Invoked by asyncio.start_server accept
        async def handle_client(local_reader, local_writer):
            cid = self.conn_id
            self.conn_id += 1
            logger.debug("Connection %s %s -> %s %s", cid, self.list_addr, self.dest_addr, self.port)
            while True:
                try:
                    # Connect can/will fail repeatedly during startup. Since we
                    # need to emulate being a scylla connected to, and we've already
                    # been accepted, we can't really return "nope". So just keep trying...
                    remote_reader, remote_writer = await asyncio.open_connection(self.dest_addr, self.port)
                    pipe1 = pipe(local_reader, remote_writer, self.list_addr, self.dest_addr, cid)
                    pipe2 = pipe(remote_reader, local_writer, self.dest_addr, self.list_addr, cid)
                    await asyncio.gather(pipe1, pipe2)
                except ConnectionRefusedError as e:
                    # retry!
                    logger.debug("Connection refused %s %s -> %s:%s (%s)", cid, self.list_addr, self.dest_addr, self.port, e)
                    continue
                except Exception as e:
                    logger.debug("Connection error %s %s -> %s:%s, %s (%s)", cid, self.list_addr, self.dest_addr, self.port, e, e.__class__)
                finally:
                    local_writer.close()
                    await local_writer.wait_closed()
                break
        # creates an accepting server
        self.server = await asyncio.start_server(handle_client,self.list_addr, self.port, keep_alive=True)

    async def run(self):
        async with self.server:
            await self.server.serve_forever()

    async def stop(self):
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

# Refs #27429
# Transposed/adapted from dtest with same name
async def do_test_internode_traffic_between_datacenters(manager: ScyllaClusterManager, compression: str, verifier,
                                                        dcs: tuple[tuple[str, str], ...] = (('dc1','rack1'), ('dc1', 'rack2'), ('dc2', 'rack3')),
                                                        rpc_on_broadcast: bool = False, encryption: str = "none",
                                                        extra_config: dict | None = None) -> None:
    """
    Start one node per entry of dcs, each behind proxies on its broadcast address, write one row
    at CL=ALL and pass the proxies' traffic stats to verifier. The verifier checks compression or
    encryption of the traffic.
    """

    logger.info("Creating a new cluster of 2 nodes in 1st DC and 1 node in 2nd DC")

    proxy_addrs = [ (await HostRegistry().lease_host(),dc,rack) for dc,rack in dcs]
    seeds = [IPAddress(addr) for addr,_,_ in proxy_addrs]
    seeds = [proxy_addrs[0][0]]
    config = {"internode_compression": compression, "ssl_storage_port": SSL_PORT if encryption != "none" else 0 } | (extra_config or {})

    # create unstarted servers
    # use our proxy addresses as broadcast so we can insert proxies
    # rpc_on_broadcast moves the CQL address off the listen address, so the listen
    # address is neither the broadcast nor the CQL address of the node (SCYLLADB-6003).
    servers = [(await manager.server_add(config=config | { 'broadcast_address':addr }
                                                | ({ 'rpc_address':addr } if rpc_on_broadcast else {}), start=False,
                                         server_encryption=encryption,
                                         property_file={"dc": dc, "rack": rack}), addr)
                                         for addr, dc, rack in proxy_addrs]

    # now create our proxies and start them
    proxies = [Proxy(addr, s.ip_addr) for s,addr in servers]
    # With encryption, the TLS connections go to the ssl port and need proxies too.
    ssl_proxies = [Proxy(addr, s.ip_addr, SSL_PORT) for s,addr in servers] if encryption != "none" else []
    all_proxies = proxies + ssl_proxies
    proxy_futs = []
    try:
        for p in all_proxies:
            await p.start()

        proxy_futs = [p.run() for p in all_proxies]

        # Now we can start servers
        await asyncio.gather(*[manager.server_start(s.server_id, seeds=seeds, connect_driver=True) for s,_ in servers])
        # And connect the driver.
        await manager.driver_connect(servers[0][0])

        cql = manager.get_cql()

        async with new_test_keyspace(manager, "with replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1 }") as ks:
            async with new_test_table(manager, ks, "key int PRIMARY KEY, val TEXT") as table:

                msg_size = 8192
                insert_stmt = cql.prepare(f"insert into {table} (key, val) values (?, ?)")
                insert_stmt.consistency_level = ConsistencyLevel.ALL

                # reset all stats. only want IO metrics for the actual insert
                for p in all_proxies:
                    p.reset()

                # insert a compressible row of size ~8 kiB
                def insert_once():
                    cql.execute(insert_stmt, [1, "1" * msg_size])

                # need to do non-blocking
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(None, insert_once)

                node1_proxy = proxies[0]
                node2_proxy = proxies[1]
                node3_proxy = proxies[2]

                verifier(msg_size, node1_proxy, node2_proxy, node3_proxy, *ssl_proxies)

        await asyncio.gather(*[manager.server_stop(s.server_id, convict=False) for s,_ in servers])
    finally:
        await asyncio.gather(*[p.stop() for p in all_proxies])
        for coro in proxy_futs:
            try:
                await coro
            except:
                pass
        for addr, _, _ in proxy_addrs:
            await HostRegistry().release_host(addr)

async def test_internode_compression_compress_packets_between_nodes(request, manager: ScyllaClusterManager) -> None:
    def check_expected(msg_size, node1_proxy, node2_proxy, node3_proxy):
        # get the stats
        max_intra_pkg = max(node1_proxy.stats.max_packet_size, node2_proxy.stats.max_packet_size)
        max_dc_pkg = max(node3_proxy.stats.max_packet_size, node3_proxy.stats.max_packet_size)

        expected = msg_size / 2
        assert max_dc_pkg < expected
        assert max_intra_pkg < expected

    await do_test_internode_traffic_between_datacenters(manager, "all", check_expected)

async def test_internode_compression_between_datacenters(request, manager: ScyllaClusterManager) -> None:
    def check_expected(msg_size, node1_proxy, node2_proxy, node3_proxy):
        # get the stats
        max_intra_pkg = max(node1_proxy.stats.max_packet_size, node2_proxy.stats.max_packet_size)
        max_dc_pkg = max(node3_proxy.stats.max_packet_size, node3_proxy.stats.max_packet_size)

        expected = msg_size / 2
        assert max_dc_pkg < expected
        assert max_intra_pkg > msg_size

    await do_test_internode_traffic_between_datacenters(manager, "dc", check_expected)


# SCYLLADB-6003: with listen_address != broadcast_address and != CQL address, dc/rack compression
# failed every intra-DC data connection with "Requested location for node 00000000-... not in topology".
@pytest.mark.parametrize("compression,dcs,extra_config", DC_RACK_PARAMS)
async def test_internode_compression_listen_address_not_broadcast(request, manager: ScyllaClusterManager, compression, dcs, extra_config) -> None:
    def check_expected(msg_size, node1_proxy, node2_proxy, node3_proxy):
        max_intra_pkg = max(node1_proxy.stats.max_packet_size, node2_proxy.stats.max_packet_size)
        max_dc_pkg = node3_proxy.stats.max_packet_size

        assert max_dc_pkg < msg_size / 2
        assert max_intra_pkg > msg_size

    await do_test_internode_traffic_between_datacenters(manager, compression, check_expected,
                                                        dcs=dcs, rpc_on_broadcast=True, extra_config=extra_config)

# SCYLLADB-6003: with listen_address != broadcast_address, the peer's plaintext filter cannot place
# the listen address, so dc/rack encryption must use TLS for every peer. rpc_on_broadcast=False keeps
# the CQL address equal to the listen address, which the node itself resolves but the peer does not.
@pytest.mark.parametrize("rpc_on_broadcast", [True, False], ids=["cql_on_broadcast", "cql_on_listen"])
@pytest.mark.parametrize("encryption,dcs,extra_config", DC_RACK_PARAMS)
async def test_internode_encryption_listen_address_not_broadcast(request, manager: ScyllaClusterManager, encryption, dcs, extra_config,
                                                                 rpc_on_broadcast) -> None:
    def check_expected(msg_size, node1_proxy, node2_proxy, node3_proxy, *ssl_proxies):
        # Every outgoing connection must use TLS, so the plaintext port sees no traffic at all.
        # Whichever node coordinates, at least one dc1 node receives the row through its TLS proxy.
        plain_bytes = sum(p.stats.bytes_written for p in (node1_proxy, node2_proxy, node3_proxy))
        dc1_ssl_bytes = ssl_proxies[0].stats.bytes_written + ssl_proxies[1].stats.bytes_written

        assert plain_bytes == 0
        assert dc1_ssl_bytes > msg_size

    await do_test_internode_traffic_between_datacenters(manager, "none", check_expected,
                                                        dcs=dcs, rpc_on_broadcast=rpc_on_broadcast, encryption=encryption,
                                                        extra_config=extra_config)

def remote_ports(conns, src: set[str], dst: set[str]) -> list[int]:
    """Remote ports of the established TCP connections in conns from an address in src to another address in dst."""
    return [c.raddr.port for c in conns
            if c.status == psutil.CONN_ESTABLISHED and c.laddr.ip in src and c.raddr.ip in dst and c.laddr.ip != c.raddr.ip]

# SCYLLADB-6003: with listen_address == broadcast_address, dc/rack encryption keeps traffic inside a dc
# (or rack) in plaintext and encrypts the rest. dc1 has two racks, so the rack case also covers the
# is_same_rack() check. RF=3 in dc1 makes every CL=ALL write reach all dc1 nodes and the dc2 node.
@pytest.mark.parametrize("encryption", ["dc", "rack"])
async def test_internode_encryption_listen_address_is_broadcast(request, manager: ScyllaClusterManager, encryption) -> None:
    dcs = (('dc1', 'rack1'), ('dc1', 'rack1'), ('dc1', 'rack2'), ('dc2', 'rack3'))
    # RF=3 in dc1 over two racks is not rf-rack-valid.
    config = {"ssl_storage_port": SSL_PORT, "rf_rack_valid_keyspaces": False}
    servers = [await manager.server_add(config=config, server_encryption=encryption, property_file={"dc": dc, "rack": rack})
               for dc, rack in dcs]
    cql, hosts = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, "with replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3, 'dc2': 1 }") as ks:
        async with new_test_table(manager, ks, "key int PRIMARY KEY, val TEXT") as table:
            insert_stmt = cql.prepare(f"insert into {table} (key, val) values (?, ?)")
            insert_stmt.consistency_level = ConsistencyLevel.ALL
            # Every node is a replica and coordinates some writes, so every pair of nodes gets a data connection.
            for key in range(10):
                await cql.run_async(insert_stmt, [key, "1" * 1024], host=hosts[key % len(hosts)])

            # Nodes in one group may talk plaintext: dc groups by dc, rack by (dc, rack).
            groups: dict[object, set[str]] = {}
            for s, (dc, rack) in zip(servers, dcs):
                groups.setdefault(dc if encryption == "dc" else (dc, rack), set()).add(s.ip_addr)
            conns = psutil.net_connections(kind="tcp")
            members = list(groups.values())
            assert PLAIN_PORT in [p for g in members for p in remote_ports(conns, g, g)]
            # Check each pair of groups, so a dc2 connection cannot stand in for a missing rack1-rack2 one.
            # Gossip and direct FD pings always use TLS, so SSL_PORT is present for every pair. The data
            # connections from the writes above are tested by the absence of PLAIN_PORT.
            for i, g in enumerate(members):
                for h in members[i + 1:]:
                    ports = remote_ports(conns, g, h) + remote_ports(conns, h, g)
                    assert SSL_PORT in ports
                    assert PLAIN_PORT not in ports


# Reproduces SCYLLADB-7183
async def test_internode_compression_rack_with_unresolved_listen_address(manager: ScyllaClusterManager) -> None:
    """
    Verify that a node with internode_compression: rack can send a topology-dependent
    RPC when its listen_address is neither its broadcast_address nor its CQL address.
    The node cannot map such a listen_address to a host_id, so the RPC client must
    not look up its location in the topology.
    """
    broadcast_addr = await HostRegistry().lease_host()
    config = {"internode_compression": "rack", "ssl_storage_port": 0,
              "broadcast_address": broadcast_addr, "broadcast_rpc_address": broadcast_addr}
    server = await manager.server_add(config=config, start=False)
    # Forward the broadcast address to the listen address, so the node can reach itself.
    proxy = Proxy(broadcast_addr, server.ip_addr)
    proxy_fut = None
    try:
        await proxy.start()
        proxy_fut = asyncio.ensure_future(proxy.run())
        # The driver would see the node at broadcast_rpc_address, so wait on the REST API instead.
        await manager.server_start(server.server_id, seeds=[broadcast_addr], connect_driver=False)

        async def node_is_normal():
            mode = await manager.api.client.get_json("/storage_service/operation_mode", host=server.ip_addr)
            return True if mode == "NORMAL" else None
        await wait_for(node_is_normal, time.time() + 60)

        # describe_schema_versions sends SCHEMA_CHECK, a topology-dependent verb, to each live node.
        versions = await manager.api.client.get_json("/storage_proxy/schema_versions", host=server.ip_addr)
        logger.info("Schema versions: %s", versions)
        assert len(versions) == 1
        assert versions[0]["key"] != "UNREACHABLE"

        await manager.server_stop(server.server_id, convict=False)
    finally:
        await proxy.stop()
        if proxy_fut is not None:
            proxy_fut.cancel()
            try:
                await proxy_fut
            except asyncio.CancelledError:
                pass
        await HostRegistry().release_host(broadcast_addr)
