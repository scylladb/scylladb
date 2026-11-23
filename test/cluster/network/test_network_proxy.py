#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The internode network of live nodes, cut and degraded through a TCP proxy.

Each node advertises the address of a proxy in front of its internode ports,
so its peers reach it through the proxy, where the bytes between any two nodes
can be withheld, delayed or throttled, with no privileges and no change to
Scylla. Clients and the REST API reach the node at its real address, so the node
keeps answering the test whatever the rules. See test/pylib/network_proxy.py for
what a proxy can and cannot do compared to a packet filter.

Which messages a node's proxy sees follows from how Scylla's verbs answer. A
request/response verb (gossip echo, read_data) answers on the connection the
request came in on, so a request to the proxied node and its answer both go
through the proxy. A write is two one-way verbs: the coordinator's mutation
goes to the replica on the coordinator's connection, and the replica's
mutation_done comes back on the replica's own connection to the coordinator,
through the coordinator's proxy. The rules name byte flows between two nodes and
apply on whichever proxy carries them, so a cut between two nodes holds both
connections' traffic, and a delay of a node's flows both ways is paid twice by
a write to it (mutation, mutation_done) as by a read from it (read_data, its
answer).
"""

import asyncio
import logging
import os
import statistics
import time

import pytest
from cassandra import ConsistencyLevel, Unavailable
from cassandra.cluster import NoHostAvailable
from cassandra.query import SimpleStatement

from test.cluster.util import new_test_keyspace
from test.pylib.internal_types import ServerInfo
from test.pylib.network_proxy import NetworkProxy
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import gather_safely, wait_for, wait_for_cql_and_get_hosts

logger = logging.getLogger(__name__)

RF3 = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"


async def timed(cql, host, statements: list[str], cl: ConsistencyLevel = ConsistencyLevel.ALL) -> float:
    """The median duration of the statements, run one after the other through ``host``."""
    durations = []
    for statement in statements:
        start = time.time()
        await cql.run_async(SimpleStatement(statement, consistency_level=cl), host=host)
        durations.append(time.time() - start)
    return statistics.median(durations)


async def get_metric(manager: ScyllaClusterManager, server: ServerInfo, name: str) -> float:
    """The metric summed over shards, 0 while the server has not exposed it yet."""
    return (await manager.metrics.query(server.ip_addr)).get(name) or 0


def inserts(table: str, count: int, value: str = "v") -> list[str]:
    return [f"INSERT INTO {table} (pk, v) VALUES ({i}, '{value}')" for i in range(count)]


def selects(table: str, count: int) -> list[str]:
    return [f"SELECT v FROM {table} WHERE pk = {i}" for i in range(count)]


async def test_proxied_cluster_forms(manager: ScyllaClusterManager, network_proxy: NetworkProxy) -> None:
    """A cluster of proxied nodes forms: the peers know each other by their proxy addresses in
    gossip and system.peers, while the driver and the REST API reach them at their real ones,
    and a write at ALL goes through every proxy.
    """
    servers = await manager.servers_add(3, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)
    proxied = {s.ip_addr: network_proxy.address_of(s.ip_addr) for s in servers}
    logger.info(f"Proxy addresses: {proxied}")
    assert len(set(proxied.values())) == 3 and not set(proxied.values()) & set(proxied)

    for server in servers:
        live = set(await manager.api.get_alive_endpoints(server.ip_addr))
        assert live == set(proxied.values()), f"{server} sees {live}"
        assert await manager.api.get_down_endpoints(server.ip_addr) == []

    peers = await cql.run_async("SELECT peer, rpc_address FROM system.peers", host=hosts[0])
    assert {str(r.peer) for r in peers} == {proxied[s.ip_addr] for s in servers[1:]}
    assert {str(r.rpc_address) for r in peers} == {s.rpc_address for s in servers[1:]}
    assert {h.address for h in hosts} == {s.rpc_address for s in servers}

    async with new_test_keyspace(manager, RF3) as ks:
        table = f"{ks}.t"
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v text)")
        for host in hosts:
            await cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES (1, 'x')", consistency_level=ConsistencyLevel.ALL),
                                host=host)
        rows = await cql.run_async(SimpleStatement(f"SELECT v FROM {table} WHERE pk = 1", consistency_level=ConsistencyLevel.ALL),
                                   host=hosts[0])
        assert [r.v for r in rows] == ['x']


async def test_isolated_node_is_down_for_its_peers(manager: ScyllaClusterManager, network_proxy: NetworkProxy,
                                                   failure_detector_timeout: int) -> None:
    """A node cut off from both peers is DOWN for them and they for it, while the test still talks
    to all three. Writes at QUORUM through a peer go on, writes at ALL are unavailable, a read at
    ALL through the cut-off node is unavailable too, and everything recovers once the proxy is
    healed.

    The cut is symmetric, as a packet filter's would be, because the rules follow the pair of
    nodes, not the proxy: the cut-off node's own connections to its peers go through their
    proxies, where its bytes are withheld too.
    """
    config = {'failure_detector_timeout_in_ms': failure_detector_timeout}
    servers = await manager.servers_add(3, config=config, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)
    node_a, node_b, node_c = servers
    host_a, _, host_c = hosts
    proxy_c = network_proxy.address_of(node_c.ip_addr)

    async with new_test_keyspace(manager, RF3) as ks:
        table = f"{ks}.t"
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v int)")

        def insert(v: int, cl: ConsistencyLevel):
            return cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES (1, {v})", consistency_level=cl),
                                 host=host_a)

        def select(host):
            return cql.run_async(SimpleStatement(f"SELECT v FROM {table} WHERE pk = 1", consistency_level=ConsistencyLevel.ALL),
                                 host=host)

        await insert(1, ConsistencyLevel.ALL)

        logger.info(f"Stalling every connection to {node_c} (proxy {proxy_c})")
        await network_proxy.isolate(node_c.ip_addr, [node_a.ip_addr, node_b.ip_addr])

        await manager.others_not_see_server(node_c.ip_addr)
        # The cut-off node still answers the test over REST, and has lost both peers.
        await gather_safely(*(manager.server_not_sees_other_server(node_c.ip_addr, s.ip_addr) for s in (node_a, node_b)))

        await insert(2, ConsistencyLevel.QUORUM)
        with pytest.raises((Unavailable, NoHostAvailable)):
            await insert(3, ConsistencyLevel.ALL)
        # Through the cut-off node a read at ALL has no replicas to go to.
        with pytest.raises((Unavailable, NoHostAvailable)):
            await select(host_c)

        logger.info("Healing")
        await network_proxy.heal()

        await manager.servers_see_each_other(servers)

        await insert(4, ConsistencyLevel.ALL)
        assert [r.v for r in await select(host_a)] == [4]


async def test_delayed_node_slows_requests_but_stays_up(manager: ScyllaClusterManager, network_proxy: NetworkProxy,
                                                        failure_detector_timeout: int) -> None:
    """Latency added to a node's flows shows up in requests at ALL through a peer, once each way
    for a write as for a read, without the failure detector marking the node DOWN, and goes
    away with the heal. A bandwidth limit then throttles a large write the same way.
    """
    config = {'failure_detector_timeout_in_ms': failure_detector_timeout}
    servers = await manager.servers_add(3, config=config, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)
    node_a, _, node_c = servers
    host_a = hosts[0]

    async with new_test_keyspace(manager, RF3) as ks:
        table = f"{ks}.t"
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v text)")
        write_base = await timed(cql, host_a, inserts(table, 5))
        read_base = await timed(cql, host_a, selects(table, 5))
        logger.info(f"Baseline at ALL: write {write_base * 1000:.1f}ms, read {read_base * 1000:.1f}ms")

        # 300ms each way between C and its peers. A write through A pays it twice, for the
        # mutation to C and C's mutation_done; a read too, for read_data and its answer.
        await network_proxy.delay(node_c.ip_addr, 300, jitter_ms=50)
        write_slow = await timed(cql, host_a, inserts(table, 5))
        read_slow = await timed(cql, host_a, selects(table, 5))
        logger.info(f"With C delayed: write {write_slow * 1000:.1f}ms, read {read_slow * 1000:.1f}ms")
        assert write_slow >= write_base + 0.4, f"expected two delays of 300ms +/- 50ms, got {write_slow - write_base:.3f}s over the baseline"
        assert read_slow >= read_base + 0.4, f"expected two delays of 300ms +/- 50ms, got {read_slow - read_base:.3f}s over the baseline"

        # The failure detector tolerates the delay: nothing goes DOWN over a few of its timeouts.
        deadline = time.time() + 1.5 * failure_detector_timeout / 1000
        while time.time() < deadline:
            assert await manager.api.get_down_endpoints(node_a.ip_addr) == []
            assert await manager.api.get_down_endpoints(node_c.ip_addr) == []
            await asyncio.sleep(0.5)

        await network_proxy.heal()
        write_healed = await timed(cql, host_a, inserts(table, 5))
        read_healed = await timed(cql, host_a, selects(table, 5))
        logger.info(f"After heal: write {write_healed * 1000:.1f}ms, read {read_healed * 1000:.1f}ms")
        # The delay added at least 2 * 250ms; compare with the slowed-down run, not with a
        # wall-clock margin over the baseline, which a loaded runner can exceed.
        assert write_healed < write_slow - 0.3 and read_healed < read_slow - 0.3, "latency did not go away"

        # 16 KiB/s towards C: a 64 KiB mutation through A needs about four seconds to reach C.
        # Random bytes, so that internode compression, if a suite enables it, cannot shrink them.
        blobs = f"{ks}.blobs"
        await cql.run_async(f"CREATE TABLE {blobs} (pk int PRIMARY KEY, v blob)")
        def blob_insert() -> list[str]:
            return [f"INSERT INTO {blobs} (pk, v) VALUES (0, 0x{os.urandom(65536).hex()})"]
        await network_proxy.bandwidth(node_c.ip_addr, 16, direction="upstream")
        throttled = await timed(cql, host_a, blob_insert())
        logger.info(f"64 KiB write at ALL with C throttled to 16 KiB/s: {throttled:.2f}s")
        assert throttled >= 2, f"expected about four seconds, got {throttled:.2f}s"

        await network_proxy.heal()
        unthrottled = await timed(cql, host_a, blob_insert())
        logger.info(f"64 KiB write at ALL after heal: {unthrottled:.2f}s")
        assert unthrottled < throttled / 2, f"throttling did not go away: {unthrottled:.2f}s vs {throttled:.2f}s"


async def test_isolated_coordinator_stores_hints_and_delivers_them_after_heal(
        manager: ScyllaClusterManager, network_proxy: NetworkProxy, failure_detector_timeout: int) -> None:
    """A node cut off from both peers keeps taking CL=ONE writes for a regular table, as a
    coordinator and the only reachable replica. It stores a hint per unreachable replica
    (storage_proxy::hint_to_dead_endpoints), and once the cut is removed hinted handoff
    delivers them: the two other replicas then hold the rows without a read repair having
    to copy them over.

    The proof is in the metrics: `written` on the coordinator grows by two hints per write,
    the majority reads none of the rows while the cut is up, `sent_total` catches up with
    `written` after the heal, and a read at ALL afterwards returns every row without the
    coordinator's read-repair diff counter moving.
    """
    config = {'failure_detector_timeout_in_ms': failure_detector_timeout}
    servers = await manager.servers_add(3, config=config, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)
    a, b, c = servers
    host_a, _, host_c = hosts
    writes = 20

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        table = f"{ks}.t"
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v int)")
        written_before = await get_metric(manager, c, "scylla_hints_manager_written")
        sent_before = await get_metric(manager, c, "scylla_hints_manager_sent_total")

        logger.info(f"Cutting {c.ip_addr} off from {a.ip_addr} and {b.ip_addr}")
        await network_proxy.isolate(c.ip_addr, [a.ip_addr, b.ip_addr])
        await manager.others_not_see_server(c.ip_addr)
        await gather_safely(*(manager.server_not_sees_other_server(c.ip_addr, s.ip_addr) for s in (a, b)))

        for pk in range(writes):
            await cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, v) VALUES ({pk}, {pk})", consistency_level=ConsistencyLevel.ONE),
                                host=host_c)

        async def hints_written():
            written = await get_metric(manager, c, "scylla_hints_manager_written") - written_before
            return written if written >= 2 * writes else None
        written = await wait_for(hints_written, time.time() + 60, label=f"{2 * writes} hints written on {c.ip_addr}")
        logger.info(f"{c.ip_addr} wrote {written} hints")

        # The majority has none of it: a QUORUM read through A is answered by A and B.
        pks = ", ".join(str(pk) for pk in range(writes))
        rows = await cql.run_async(SimpleStatement(f"SELECT pk FROM {table} WHERE pk IN ({pks})", consistency_level=ConsistencyLevel.QUORUM),
                                   host=host_a)
        assert rows == [], f"the majority already has {[r.pk for r in rows]}"

        logger.info("Removing the cut")
        await network_proxy.heal()
        await manager.servers_see_each_other(servers)

        async def hints_sent():
            sent = await get_metric(manager, c, "scylla_hints_manager_sent_total") - sent_before
            return sent if sent >= written else None
        sent = await wait_for(hints_sent, time.time() + 120, label=f"{written} hints sent by {c.ip_addr}")
        logger.info(f"{c.ip_addr} sent {sent} hints")

        diff_before = await get_metric(manager, a, "scylla_storage_proxy_coordinator_read_repairs_diff_found_total")
        rows = await cql.run_async(SimpleStatement(f"SELECT pk, v FROM {table} WHERE pk IN ({pks})", consistency_level=ConsistencyLevel.ALL),
                                   host=host_a)
        assert sorted((r.pk, r.v) for r in rows) == [(pk, pk) for pk in range(writes)]
        diff_after = await get_metric(manager, a, "scylla_storage_proxy_coordinator_read_repairs_diff_found_total")
        assert diff_after == diff_before, f"the replicas disagreed at ALL: hints did not deliver the rows ({diff_before} -> {diff_after})"


async def test_one_way_cut_converges_to_down_both_ways_and_graceful_stop_completes(
        manager: ScyllaClusterManager, network_proxy: NetworkProxy, failure_detector_timeout: int,
        scale_timeout) -> None:
    """A link that works in one direction only: A's bytes to B are withheld, B's reach A.
    Neither node's echo gets a reply, so each marks the other DOWN
    (gossiper::failure_detector_loop_for_node), and that view holds steady: no flapping while
    the cut is up, and the third node sees nobody down. A then shuts down gracefully with the
    half-open peer still there: the shutdown must not wait on a connection to B that can never
    complete (SCYLLADB-4693), and the peers must see A leave. After the heal A comes back and
    everyone is UP.
    """
    config = {'failure_detector_timeout_in_ms': failure_detector_timeout}
    servers = await manager.servers_add(3, config=config, auto_rack_dc='dc1')
    cql, _ = await manager.get_ready_cql(servers)
    a, b, c = servers
    host_ids = await gather_safely(*(manager.get_host_id(s.server_id) for s in servers))
    a_id, b_id, _ = host_ids
    await manager.servers_see_each_other(servers)
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    # The gossiper logs "is now UP" after the REST API already shows the peer alive: wait for
    # those lines, so that the transitions counted below are only the cut's.
    await gather_safely(*(log.wait_for(*(rf"InetAddress {peer}/\S+ is now UP" for peer in host_ids if peer != own),
                                       timeout=60)
                          for log, own in zip(logs, host_ids)))
    marks = [await log.mark() for log in logs]

    logger.info(f"Cutting packets from {a.ip_addr} to {b.ip_addr}; the other way stays open")
    await network_proxy.cut(a.ip_addr, b.ip_addr)
    await manager.server_not_sees_other_server(a.ip_addr, b.ip_addr)
    await manager.server_not_sees_other_server(b.ip_addr, a.ip_addr)
    converged_at = time.monotonic()

    # Steady: every sample over the next while shows the same view. Gossip knows the nodes by their proxies' addresses.
    expected = [[network_proxy.address_of(b.ip_addr)], [network_proxy.address_of(a.ip_addr)], []]
    while time.monotonic() - converged_at < 8:
        views = await gather_safely(*(manager.api.get_down_endpoints(s.ip_addr) for s in servers))
        assert views == expected, f"unexpected down nodes: {views}, expected {expected}"
        await asyncio.sleep(0.5)

    transitions = []
    for s, log, mark in zip(servers, logs, marks):
        lines = await log.grep(r"InetAddress .* is now (UP|DOWN)", from_mark=mark)
        transitions.append([line.strip() for line, _ in lines])
        logger.info(f"{s.ip_addr} gossip transitions: {transitions[-1]}")
    # One DOWN on each side of the cut, nothing on the third node, and no UP anywhere.
    assert all("is now UP" not in line for t in transitions for line in t), transitions
    assert len(transitions[0]) == 1 and b_id in transitions[0][0], transitions[0]
    assert len(transitions[1]) == 1 and a_id in transitions[1][0], transitions[1]
    assert transitions[2] == [], transitions[2]

    logger.info(f"Gracefully stopping {a.ip_addr} with the cut in place")
    # A hang check: 60s in dev, scaled with the build mode like failure_detector_timeout.
    stop_bound = scale_timeout(30)
    t0 = time.monotonic()
    await manager.server_stop_gracefully(a.server_id, timeout=2 * stop_bound)
    stop_s = time.monotonic() - t0
    logger.info(f"{a.ip_addr} stopped in {stop_s:.1f}s")
    assert stop_s < stop_bound, f"graceful stop took {stop_s:.1f}s"
    await manager.others_not_see_server(a.ip_addr)

    logger.info("Removing the cut and starting the node again")
    await network_proxy.heal()
    await manager.server_start(a.server_id)
    await manager.servers_see_each_other(servers)
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
