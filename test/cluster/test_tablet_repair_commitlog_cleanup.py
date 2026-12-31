#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import logging
import struct
import time

from cassandra.cluster import ConsistencyLevel  # type: ignore
from cassandra.metadata import Murmur3Token  # type: ignore
from cassandra.query import SimpleStatement  # type: ignore

from test.cluster.util import new_test_keyspace, reconnect_driver, wait_for_no_pending_topology_transition
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts

logger = logging.getLogger(__name__)


async def get_cleanup_records(cql, host, table_id) -> list[tuple[tuple[int, int], int, int]]:
    """Returns the system.commitlog_cleanups rows of a table on one node,
    as (position, start_token_exclusive, end_token_inclusive) tuples."""
    rows = await cql.run_async("SELECT position, table_uuid, start_token_exclusive, end_token_inclusive FROM system.commitlog_cleanups", host=host)
    return [(tuple(r.position), r.start_token_exclusive, r.end_token_inclusive) for r in rows if str(r.table_uuid) == str(table_id)]


async def test_tablet_repair_cleanup_record_keeps_unflushed_writes(manager: ScyllaClusterManager):
    """Reproducer for SCYLLADB-6071.

    After a tablet repair, a commitlog cleanup record is saved for the
    repaired token range with the table's highest flushed replay position.
    That position is table-wide per shard, so when another tablet of the
    same table flushes on the same shard and the records are saved again
    (e.g. on the next reload of system.tablets), the record of the earlier
    repaired tablet moves past writes to it which are still only in the
    memtable and the commitlog. After an unclean restart, commitlog replay
    skips those writes and acked data is lost.

    Steps:
    1. 2 nodes, --smp 1 (so both tablets share a shard), commitlog_sync=batch.
    2. Table with 2 tablets A and B, RF=2, writes to both.
    3. Repair tablet A only.
    4. Write victim rows to A, then rows to B, at CL=ALL.
    5. Repair tablet B only. A's cleanup record moves to B's flush position.
    6. Write control rows to A.
    7. kill -9 all nodes and restart them.
    8. Read each replica on its own: the victim rows must still be there.
    """
    config = {'commitlog_sync': 'batch'}
    # Two replicas are the minimum: a single-replica tablet repair is skipped
    # and writes no repair time, so no cleanup record would be saved.
    property_files = [{"dc": "dc1", "rack": f"r{i}"} for i in range(2)]
    servers = await manager.servers_add(2, config=config, cmdline=['--smp', '1'], property_file=property_files)
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    await manager.api.disable_tablet_balancing(servers[0].ip_addr)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        table_id = await manager.get_table_id(ks, "test")

        tablets = sorted(await get_all_tablet_replicas(manager, servers[0], ks, "test"), key=lambda t: t.last_token)
        assert len(tablets) == 2
        token_a, token_b = tablets[0].last_token, tablets[1].last_token
        logger.info(f"tablet A last_token={token_a} tablet B last_token={token_b}")

        # Bucket candidate keys by tablet using the driver's partitioner.
        keys_a, keys_b = [], []
        for pk in range(1000):
            t = Murmur3Token.from_key(struct.pack('>i', pk)).value
            (keys_a if t <= token_a else keys_b).append(pk)
        assert len(keys_a) >= 60 and len(keys_b) >= 40

        async def insert(keys, cl=ConsistencyLevel.ALL):
            stmts = [SimpleStatement(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})", consistency_level=cl) for k in keys]
            await asyncio.gather(*[cql.run_async(s) for s in stmts])

        initial_a, victims_a, control_a = keys_a[0:20], keys_a[20:40], keys_a[40:60]
        initial_b, later_b = keys_b[0:20], keys_b[20:40]

        # Step 2: writes to both tablets.
        await insert(initial_a + initial_b)

        # Step 3: repair tablet A only. This flushes A's memtable and saves
        # A's cleanup record at the current flushed position.
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token_a)

        # The record is saved when a node reloads the tablet metadata, which may be
        # after the repair request returned.
        async def record_saved(h, token):
            recs = await get_cleanup_records(cql, h, table_id)
            return recs if any(r[2] == token for r in recs) else None

        records_after_a = {}
        for h in hosts:
            records_after_a[h] = await wait_for(lambda: record_saved(h, token_a), time.time() + 60)
            logger.info(f"cleanup records on {h} after repair of A: {records_after_a[h]}")

        # Step 4: victim writes to A (only in memtable + commitlog from now on),
        # then writes to B.
        await insert(victims_a)
        await insert(later_b)

        # Step 5: repair tablet B only. B's flush advances the table-wide
        # highest flushed replay position, and A's record gets re-saved at
        # that position when system.tablets is reloaded.
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", token_b)

        # The pending updates of A and B are flushed together, A first, so once
        # B's record is there, A's has already been re-saved (pre-fix) or kept.
        for h in hosts:
            recs = await wait_for(lambda: record_saved(h, token_b), time.time() + 60)
            a_positions_before = [r[0] for r in records_after_a[h] if r[2] == token_a]
            a_positions_after = [r[0] for r in recs if r[2] == token_a]
            b_positions = [r[0] for r in recs if r[2] == token_b]
            logger.info(f"cleanup records on {h} after repair of B: {recs}; tablet A positions {a_positions_before} -> {a_positions_after}")
            # A did not flush since its repair, so its record must not have moved,
            # while B's record is at B's later flush.
            assert a_positions_after == a_positions_before, f"tablet A cleanup record moved on {h}"
            assert max(b_positions) > max(a_positions_after)

        # Step 6: control writes to A, after the last flush on the shard.
        await insert(control_a)

        async def read_keys(h):
            # Reads only the replica on h, so a replica which lost the rows is
            # not covered by the other one, as it would be by read repair at CL=ALL.
            rows = await cql.run_async(f"SELECT pk, mutation_fragment_kind FROM MUTATION_FRAGMENTS({ks}.test)", host=h)
            return {r.pk for r in rows if r.mutation_fragment_kind == "clustering row"}

        for h in hosts:
            before = await read_keys(h)
            assert set(victims_a) <= before and set(control_a) <= before

        # Step 7: kill -9 all nodes and restart them.
        for s in servers:
            await manager.server_stop(s.server_id, convict=False)
        for s in servers:
            await manager.server_start(s.server_id)
        cql = await reconnect_driver(manager)
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 120)

        # Step 8: everything acked before the kill must still be on every replica.
        for h in hosts:
            after = await read_keys(h)
            missing_control = set(control_a) - after
            assert not missing_control, f"control rows lost on {h}: {sorted(missing_control)}"
            missing_b = set(initial_b + later_b) - after
            assert not missing_b, f"tablet B rows lost on {h}: {sorted(missing_b)}"
            missing_victims = set(victims_a) - after
            assert not missing_victims, f"writes to tablet A after its repair were lost on commitlog replay on {h}: {sorted(missing_victims)}"


async def test_tablet_metadata_reload_keeps_cleanup_records(manager: ScyllaClusterManager):
    """Reproducer for SCYLLADB-7499.

    A reload of the tablet metadata must save a commitlog cleanup record only
    for a tablet whose repair time changed, not for every local tablet which
    has a repair time.

    Steps:
    1. 2 nodes, --smp 1, table with 8 tablets, RF=2. Write to all tablets
       and repair them all, so each tablet has a repair time and a record.
    2. Write to all tablets and flush the table, so a record saved from now
       on would have a new position.
    3. Reload the topology state on each node, which reloads all tablets:
       no write to system.commitlog_cleanups, records unchanged.
    4. Repair one tablet: one write on each node, and only the record of
       that tablet is new.
    5. Restart a node, which drops its records and loads the repair times
       while no tablet has a flushed position. Write to all tablets, flush
       and reload: each tablet gets a record, in one write. Reload again:
       no write.
    """
    num_tablets = 8
    # The repair time of a tablet is the time of the hints and batchlog flush
    # done for its repair. Don't reuse the flush of an earlier repair, so the
    # second repair of a tablet gets a new repair time.
    config = {'repair_hints_batchlog_flush_cache_time_in_ms': 0}
    property_files = [{"dc": "dc1", "rack": f"r{i}"} for i in range(2)]
    servers = await manager.servers_add(2, config=config, cmdline=['--smp', '1'], property_file=property_files)
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    await manager.api.disable_tablet_balancing(servers[0].ip_addr)

    async def get_num_writes(server) -> int:
        return await manager.api.client.get_json("/column_family/metrics/write/system:commitlog_cleanups", host=server.ip_addr)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}"
                                          f" AND tablets = {{'initial': {num_tablets}}}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int)")
        # Written only in step 5, see there.
        await cql.run_async(f"CREATE TABLE {ks}.pin (pk int PRIMARY KEY)")
        table_id = await manager.get_table_id(ks, "test")

        tablets = sorted(await get_all_tablet_replicas(manager, servers[0], ks, "test"), key=lambda t: t.last_token)
        assert len(tablets) == num_tablets
        last_tokens = [t.last_token for t in tablets]

        async def insert(keys):
            stmts = [SimpleStatement(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k})", consistency_level=ConsistencyLevel.ALL) for k in keys]
            await asyncio.gather(*[cql.run_async(s) for s in stmts])

        async def get_records(h):
            return sorted(await get_cleanup_records(cql, h, table_id))

        # Step 1: 400 keys put rows into each of the 8 tablets. The repair of a
        # tablet flushes it, so each record gets a valid position.
        await insert(range(400))
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", "all")

        # The record is saved when a node reloads the tablet metadata, which may be
        # after the repair request returned.
        async def all_records_saved(h):
            recs = await get_records(h)
            return recs if {r[2] for r in recs} >= set(last_tokens) else None

        records = {}
        for h in hosts:
            records[h] = await wait_for(lambda: all_records_saved(h), time.time() + 60)
            assert len(records[h]) == num_tablets

        # Step 2: advance the flushed position of every tablet.
        await insert(range(400, 800))
        for s in servers:
            await manager.api.keyspace_flush(s.ip_addr, ks, "test")

        # Step 3: a reload of all tablets saves nothing.
        for s, h in zip(servers, hosts):
            writes_before = await get_num_writes(s)
            await manager.api.reload_raft_topology_state(s.ip_addr)
            assert await get_num_writes(s) == writes_before, f"cleanup records saved on reload on {h}"
            assert await get_records(h) == records[h]

        # Step 4: the repair of one tablet saves one record, in one write.
        # The repair time has a granularity of one second, and a repair in the
        # same second as the first one would not change it, so nothing is saved.
        await asyncio.sleep(1.1)
        writes_before = [await get_num_writes(s) for s in servers]
        repaired_token = last_tokens[3]
        await manager.api.tablet_repair(servers[0].ip_addr, ks, "test", repaired_token)

        async def new_record_saved(h):
            recs = await get_records(h)
            return recs if recs != records[h] else None

        for s, h, before in zip(servers, hosts, writes_before):
            recs = await wait_for(lambda: new_record_saved(h), time.time() + 60)
            new_recs = [r for r in recs if r not in records[h]]
            assert [r[2] for r in new_recs] == [repaired_token], f"unexpected new cleanup records on {h}: {new_recs}"
            assert await get_num_writes(s) == before + 1

        # Step 5: a repair time loaded before the tablet had a flushed position
        # gets its record on the first reload after the tablet flushed.
        # tablet_repair returns before the tablet's transition ends. Wait for it
        # to end: otherwise the restart interrupts it, the restarted coordinator
        # finishes it later, and that reloads the tablet's row and saves its
        # record in a separate write, before the reload below (SCYLLADB-7534).
        await wait_for_no_pending_topology_transition(manager, time.time() + 60)
        await manager.server_restart(servers[0].server_id)
        cql = await reconnect_driver(manager)
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 120)
        assert await get_records(hosts[0]) == []

        await insert(range(800, 1200))
        # The flush starts a new commitlog segment and flushes only the test
        # table. Once the segment with the writes above and all older segments
        # are deleted, the records of the reload below are obsolete: the write
        # that saves them also deletes them. Before the restart, unflushed
        # writes of system tables keep the old segments, but after it there may
        # be none, so a write of another table keeps this segment
        # (SCYLLADB-7534).
        await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.pin (pk) VALUES (0)", consistency_level=ConsistencyLevel.ALL))
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")
        writes_before = await get_num_writes(servers[0])
        await manager.api.reload_raft_topology_state(servers[0].ip_addr)
        assert {r[2] for r in await get_records(hosts[0])} == set(last_tokens)
        assert await get_num_writes(servers[0]) == writes_before + 1

        await manager.api.reload_raft_topology_state(servers[0].ip_addr)
        assert await get_num_writes(servers[0]) == writes_before + 1
