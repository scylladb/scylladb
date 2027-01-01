#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
SCYLLADB-3211: QUORUM writes must stay available while the node replacing a
dead node is itself dead.

Replicas {A, B, C}, C is dead and D replaces it. During streaming D is a
pending replica. Before the fix a write needed QUORUM + #pending = 3 acks,
and only A and B could give them. {A, B} is a quorum of both the old set
{A, B, C} and the new set {A, B, D}, so the write is safe to accept.

The test kills the replacing node with SIGKILL while it streams the user
table, with no error injection. A low stream_io_throughput_mb_per_sec keeps
the streaming window open long enough for the test to kill D mid-stream.

With coordinator_dc="dc2" the writes come from a node of a second DC. A write
from dc2 reaches dc1 through one dc1 replica, the forwarder, which passes the
write on to the other dc1 replicas.
"""
import asyncio
import itertools
import logging
import random
import time

import pytest
from cassandra import ConsistencyLevel, Unavailable
from cassandra.cluster import NoHostAvailable

from test.cluster.util import create_new_test_keyspace
from test.pylib.internal_types import ServerUpState
from test.pylib.scylla_cluster import ReplaceConfig
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts


logger = logging.getLogger(__name__)

ROW_COUNT = 16 * 1024
ROW_SIZE_BYTES = 4096
STREAM_THROUGHPUT_MB_PER_SEC = 1
WRITE_TIMEOUT_SEC = 30
# A failed vnode replace rolls back through left_token_ring. The left_token_ring barrier fails on the dead replacing node,
# and the topology coordinator then sleeps ring_delay before the replacing node leaves. The harness sets ring_delay_ms to 0;
# a value above the 20 s failure detector timeout keeps the replacing node pending for both write phases.
VNODE_RING_DELAY_MS = 60000
# Each consistency level uses a different write response handler in storage_proxy.
CONSISTENCY_LEVELS = [ConsistencyLevel.QUORUM, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.EACH_QUORUM]
# D is a pending replica only in these stages and transition states.
TABLET_STAGES_WITH_PENDING_REPLICA = {
    "write_both_read_old",
    "write_both_read_old_fallback_cleanup",
    "streaming",
    "rebuild_repair",
    "write_both_read_new",
}
VNODE_TRANSITION_STATES_WITH_PENDING_REPLICA = {"write both read old", "write both read new", "left token ring"}


async def load_rows(cql, table: str) -> None:
    """Inserts ROW_COUNT rows of ROW_SIZE_BYTES each, so streaming them takes long enough to kill D mid-stream."""
    insert = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
    # Random bytes defeat compression, so streaming moves ROW_COUNT * ROW_SIZE_BYTES. Seeded for repeatability.
    payload = random.Random(0).randbytes(ROW_SIZE_BYTES)
    batch_size = 512
    for start in range(0, ROW_COUNT, batch_size):
        await asyncio.gather(*(cql.run_async(insert, (key, payload))
                               for key in range(start, min(start + batch_size, ROW_COUNT))))


async def transition_state(cql, host) -> str | None:
    """Returns system.topology.transition_state as seen by host, or None when no topology transition runs."""
    rows = await cql.run_async("SELECT transition_state FROM system.topology WHERE key = 'topology'", host=host)
    return rows[0].transition_state if rows else None


async def tablet_stages(cql, host, keyspace: str) -> set[str]:
    """Returns the set of non-null tablet stages of keyspace as seen by host."""
    rows = await cql.run_async(f"SELECT stage FROM system.tablets WHERE keyspace_name = '{keyspace}' ALLOW FILTERING", host=host)
    return {row.stage for row in rows if row.stage}


@pytest.mark.parametrize("replication", ["vnodes", "tablets"])
@pytest.mark.parametrize("coordinator_dc", ["dc1", "dc2"])
async def test_quorum_writes_while_replacing_node_is_dead(manager: ScyllaClusterManager, replication: str,
                                                          coordinator_dc: str) -> None:
    """Kills D mid-stream, then writes through the write coordinator at QUORUM, LOCAL_QUORUM and EACH_QUORUM before and
    after the write coordinator marks D dead. The write coordinator is A, or a dc2 node. All writes must succeed. A
    CL=ALL write must fail with Unavailable in both phases, because the replaced replica never acks."""
    config = {'stream_io_throughput_mb_per_sec': STREAM_THROUGHPUT_MB_PER_SEC}
    if replication == "vnodes":
        config['ring_delay_ms'] = VNODE_RING_DELAY_MS
    # Topology coordinator debug logs help to diagnose a failure.
    cmdline = ['--logger-log-level', 'raft_topology=debug']
    servers = await manager.servers_add(3, config=config, cmdline=cmdline, auto_rack_dc="dc1")
    server_a, _, server_c = servers
    write_coordinator = server_a
    if coordinator_dc == "dc2":
        servers += await manager.servers_add(3, config=config, cmdline=cmdline, auto_rack_dc="dc2")
        write_coordinator = servers[3]
    cql = manager.get_cql()
    write_coordinator_host = (await wait_for_cql_and_get_hosts(cql, [write_coordinator], time.time() + 60))[0]

    tablets = "{'enabled': false}" if replication == "vnodes" else "{'enabled': true, 'initial': 1}"
    keyspace = await create_new_test_keyspace(
        cql, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {tablets}")
    table = f"{keyspace}.t"
    await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, v blob)")
    await load_rows(cql, table)
    for server in servers:
        await manager.api.keyspace_flush(server.ip_addr, keyspace)

    inserts = {}
    for consistency_level in CONSISTENCY_LEVELS:
        inserts[consistency_level] = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
        inserts[consistency_level].consistency_level = consistency_level
    insert_all = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
    insert_all.consistency_level = ConsistencyLevel.ALL
    fresh_keys = itertools.count(ROW_COUNT)

    async def write_at_each_level(phase: str) -> list[tuple[str, str, str]]:
        """Writes one row per consistency level through the write coordinator. Returns the failed writes."""
        results = await asyncio.gather(*(cql.run_async(insert, (next(fresh_keys), b"x"), host=write_coordinator_host, timeout=WRITE_TIMEOUT_SEC)
                                         for insert in inserts.values()), return_exceptions=True)
        return [(phase, ConsistencyLevel.value_to_name[consistency_level], f"{type(result).__name__}: {str(result)[:300]}")
                for consistency_level, result in zip(inserts, results) if isinstance(result, Exception)]

    async def assert_cl_all_unavailable() -> None:
        """CL=ALL needs an ack from the replaced replica, so a CL=ALL write must fail with Unavailable."""
        with pytest.raises(NoHostAvailable) as excinfo:
            await cql.run_async(insert_all, (next(fresh_keys), b"x"), host=write_coordinator_host, timeout=WRITE_TIMEOUT_SEC)
        # The driver wraps the coordinator's error in NoHostAvailable when the write targets one host.
        assert all(isinstance(error, Unavailable) for error in excinfo.value.errors.values()), excinfo.value.errors

    async def assert_replace_in_progress() -> None:
        """Asserts that D is still a pending replica. The writes test the fix only while D is pending."""
        if replication == "vnodes":
            assert await transition_state(cql, write_coordinator_host) in VNODE_TRANSITION_STATES_WITH_PENDING_REPLICA
        else:
            stages = await tablet_stages(cql, write_coordinator_host, keyspace)
            assert stages and stages <= TABLET_STAGES_WITH_PENDING_REPLICA, stages

    logger.info("Killing C (%s), the node to replace", server_c.ip_addr)
    await manager.server_stop(server_c.server_id, convict=True)

    # D joins C's rack, so D takes over every vnode range and tablet replica of C.
    replace_cfg = ReplaceConfig(replaced_id=server_c.server_id, reuse_ip_addr=False, use_host_id=True)
    server_d = await manager.server_add(replace_cfg=replace_cfg, config=config, cmdline=cmdline, start=False,
                                        property_file=server_c.property_file())
    await manager.server_start(server_d.server_id, expected_server_up_state=ServerUpState.PROCESS_STARTED,
                               connect_driver=False)
    if replication == "vnodes":
        log_d = await manager.server_open_log(server_d.server_id)
        await log_d.wait_for(f"replace_with_repair: started with keyspace={keyspace}", timeout=300)
        assert await transition_state(cql, write_coordinator_host) == "write both read old"
    else:
        async def tablet_rebuild_started() -> bool | None:
            return True if await tablet_stages(cql, write_coordinator_host, keyspace) & {"rebuild_repair", "streaming"} else None
        await wait_for(tablet_rebuild_started, time.time() + 300)

    logger.info("Killing D (%s), the replacing node, during streaming", server_d.ip_addr)
    await manager.server_stop(server_d.server_id, convict=False)

    # The write coordinator sends writes to D until it convicts D. Before the fix these writes timed out waiting for D's ack.
    # From dc2 a QUORUM write also timed out, because D, the last dc1 target, forwarded the write to A and B.
    assert server_d.ip_addr in await manager.api.get_alive_endpoints(write_coordinator.ip_addr)
    failures = await write_at_each_level("D alive for the write coordinator")
    await assert_cl_all_unavailable()
    await assert_replace_in_progress()
    await manager.server_not_sees_other_server(write_coordinator.ip_addr, server_d.ip_addr)
    # Before the fix the write coordinator rejected these writes with Unavailable while D stayed pending.
    failures += await write_at_each_level("D dead for the write coordinator")
    await assert_cl_all_unavailable()
    await assert_replace_in_progress()
    assert not failures
