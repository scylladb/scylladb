#
# Copyright (C) 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import json
import logging
import pytest
import random
import struct
import time
from typing import TypeAlias, Any

from cassandra.cluster import ConsistencyLevel, Session  # type: ignore
from cassandra.metadata import Murmur3Token  # type: ignore
from cassandra.query import SimpleStatement  # type: ignore
from cassandra.pool import Host  # type: ignore

from test.pylib.util import wait_for, wait_for_cql_and_get_hosts, execute_with_tracing
from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.util import new_test_keyspace


logger = logging.getLogger(__name__)


class DataClass:
    @classmethod
    def get_column_spec(self) -> str:
        raise NotImplementedError()

    @classmethod
    def get_unique_key(self) -> str:
        raise NotImplementedError()

    @classmethod
    def get_select_query(self, ks) -> str:
        raise NotImplementedError()

    @classmethod
    async def write_data(self, cql, ks: str, total_rows: int, node_live_rows: set[int], all_live_rows: set[int]) -> None:
        raise NotImplementedError()

    @classmethod
    def check_mutation_row(self, row, expected_live_rows: set[int]) -> tuple | None:
        raise NotImplementedError()

    @classmethod
    def check_page_count(self, page_count) -> None:
        raise NotImplementedError()

    @classmethod
    def check_result_row(self, i: int, row) -> None:
        raise NotImplementedError()

class row_tombstone_data(DataClass):
    pk = 0
    v = 1

    @classmethod
    def get_column_spec(self) -> str:
        return "pk int, ck int, v int, PRIMARY KEY (pk, ck)"

    @classmethod
    def get_unique_key(self) -> str:
        return 'ck'

    @classmethod
    def get_select_query(self, ks) -> str:
        return f"SELECT * FROM {ks}.tbl WHERE pk = {self.pk}"

    @classmethod
    async def write_data(cls, cql, ks, total_rows: int, live_rows: set[int], all_live_rows: set[int]) -> None:
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.tbl (pk, ck, v) VALUES (?, ?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.LOCAL_ONE

        delete_stmt = cql.prepare(f"DELETE FROM {ks}.tbl WHERE pk = ? AND ck = ?")
        delete_stmt.consistency_level = ConsistencyLevel.LOCAL_ONE

        for ck in range(total_rows):
            if ck in live_rows:
                await cql.run_async(insert_stmt, (cls.pk, ck, cls.v))
            elif ck not in all_live_rows:
                await cql.run_async(delete_stmt, (cls.pk, ck))

    @classmethod
    def check_mutation_row(cls, row, expected_live_rows: set[int]) -> tuple | None:
        assert row.pk == cls.pk
        if row.partition_region != 2:
            return None
        metadata = json.loads(row.metadata)
        tombstone = metadata.get("tombstone")
        marker = metadata.get("marker")
        if tombstone is None or (marker is not None and tombstone["timestamp"] < marker["timestamp"]):
            is_live = True
            cols = json.loads(row.value)
            assert cols["v"] == str(cls.v)
        else:
            is_live = False
        return row.ck, is_live

    @classmethod
    def check_page_count(cls, page_count) -> None:
        assert page_count > 1

    @classmethod
    def check_result_row(cls, i: int, row) -> None:
        assert row.pk == cls.pk
        assert row.ck == i
        assert row.v == cls.v


class partition_tombstone_data(DataClass):
    v = 1

    @classmethod
    def get_column_spec(self) -> str:
        return "pk int PRIMARY KEY, v int"

    @classmethod
    def get_unique_key(self) -> str:
        return 'pk'

    partition_tombstone_timestamp = None
    partition_live = False

    @classmethod
    def get_select_query(self, ks):
        return f"SELECT * FROM {ks}.tbl"

    @classmethod
    async def write_data(cls, cql, ks, total_rows: int, live_rows: set[int], all_live_rows: set[int]) -> None:
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.tbl (pk, v) VALUES (?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.LOCAL_ONE

        delete_stmt = cql.prepare(f"DELETE FROM {ks}.tbl WHERE pk = ?")
        delete_stmt.consistency_level = ConsistencyLevel.LOCAL_ONE

        for pk in range(total_rows):
            if pk in live_rows:
                await cql.run_async(insert_stmt, (pk, cls.v))
            elif pk not in all_live_rows:
                await cql.run_async(delete_stmt, (pk,))

    @classmethod
    def check_mutation_row(cls, row, expected_live_rows: set[int]) -> tuple | None:
        if row.partition_region == 0:
            cls.partition_tombstone_timestamp = json.loads(row.metadata)["tombstone"].get("timestamp")
            return None
        elif row.partition_region == 3:
            is_live = cls.partition_live
            cls.partition_tombstone_timestamp = None
            cls.partition_live = False
            return row.pk, is_live
        elif row.partition_region != 2:
            return None

        metadata = json.loads(row.metadata)
        try:
            v = metadata["columns"]["v"]
            cls.partition_live = v["is_live"]
            assert cls.partition_tombstone_timestamp is None or v["timestamp"] > cls.partition_tombstone_timestamp
            cols = json.loads(row.value)
            assert cols["v"] == str(cls.v)
        except KeyError:
            cls.partition_live = False
        return None

    @classmethod
    def check_page_count(cls, page_count) -> None:
        # We cannot reliably generate partitions such that they trigger short pages
        # So we allow for a single page too.
        pass

    @classmethod
    def check_result_row(cls, i: int, row) -> None:
        assert row.pk == i
        assert row.v == cls.v


incremental_repair_test_data = [pytest.param(row_tombstone_data, id="row-tombstone"),
                                pytest.param(partition_tombstone_data, id="partition-tombstone")]


@pytest.mark.parametrize("data_class", incremental_repair_test_data)
async def test_incremental_read_repair(data_class: DataClass, manager: ScyllaClusterManager):
    """Stress the incremental read repair logic

    Write a long stream of row tombstones, with a live row before and after.
    """
    seed = int(time.time())
    logger.info(f"random-seed: {seed}")
    random.seed(seed)
    cmdline = ["--hinted-handoff-enabled", "0",
               "--cache-hit-rate-read-balancing", "0",
               "--query-tombstone-page-limit", "10",
               "--query-page-size-in-bytes", "1024"]
    nodes = await manager.servers_add(2, cmdline=cmdline, auto_rack_dc="dc1")
    node1, node2 = nodes

    cql = manager.get_cql()

    host1, host2 = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 30)

    # The test generates and uploads sstables, assuming their specific
    # contents. These assumptions are not held with tablets, which
    # distribute data among sstables differently than vnodes.
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = { 'enabled': true }") as ks:
        table_schema = f"CREATE TABLE {ks}.tbl ({data_class.get_column_spec()}) WITH speculative_retry = 'NONE'"
        cql.execute(table_schema)

        total_rows = 100
        max_live_rows = 8

        row_set: TypeAlias = set[int]

        async def write_data(node: ServerInfo, node_live_rows: set[int], all_live_rows: set[int]) -> row_set:
            other_nodes = [n for n in nodes if n != node]

            for other_node in other_nodes:
                await manager.server_stop_gracefully(other_node.server_id)

            await manager.driver_connect(node)
            cql, _ = await manager.get_ready_cql([node])

            await data_class.write_data(cql, ks, total_rows, node_live_rows, all_live_rows)

            for other_node in other_nodes:
                await manager.server_start(other_node.server_id)

        node1_rows = {random.randint(0, total_rows - 1) for _ in range(random.randint(0, max_live_rows))} | {0}
        node2_rows = {random.randint(0, total_rows - 1) for _ in range(random.randint(0, max_live_rows))} | {total_rows - 1}
        all_rows = node1_rows | node2_rows
        assert len(all_rows) >= 2

        await write_data(node1, node1_rows, all_rows)
        await write_data(node2, node2_rows, all_rows)

        logger.info(f"node1_rows: {len(node1_rows)} rows, row ids: {node1_rows}")
        logger.info(f"node2_rows: {len(node2_rows)} rows, row ids: {node2_rows}")
        logger.info(f"all_rows: {len(all_rows)} rows, row ids: {all_rows}")

        def check_rows(cql: Session, host: Host, expected_live_rows: row_set) -> None:
            actual_live_rows = set()
            actual_dead_rows = set()
            for row in cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({ks}.tbl)", host=host):
                res = data_class.check_mutation_row(row, expected_live_rows)
                if res is None:
                    continue
                row_id, is_live = res
                if is_live:
                    actual_live_rows.add(row_id)
                else:
                    actual_dead_rows.add(row_id)

            # Account rows that have a tombstone but are live only once.
            actual_dead_rows -= actual_live_rows

            assert actual_live_rows == expected_live_rows
            assert len(actual_live_rows) + len(actual_dead_rows) == total_rows - (len(all_rows) - len(actual_live_rows))

        # Need reconnecting after start/stop of nodes
        await manager.driver_connect()
        cql, hosts = await manager.get_ready_cql(nodes)

        logger.info("Check rows before read-repair")
        check_rows(cql, host1, node1_rows)
        check_rows(cql, host2, node2_rows)

        async def read_repair_metrics() -> tuple[int, int]:
            digest_mismatches = 0
            diff_found = 0
            for node in nodes:
                metrics = await manager.metrics.query(node.ip_addr)
                digest_mismatches += metrics.get("scylla_storage_proxy_coordinator_foreground_read_repairs") or 0
                diff_found += metrics.get("scylla_storage_proxy_coordinator_read_repairs_diff_found_total") or 0
            return int(digest_mismatches), int(diff_found)

        digest_mismatches_before, diff_found_before = await read_repair_metrics()

        logger.info("Run read-repair")
        res = cql.execute(SimpleStatement(data_class.get_select_query(ks), consistency_level=ConsistencyLevel.ALL), trace=True)
        res_rows = []
        pages = []
        while True:
            res_rows.extend(list(res.current_rows))
            pages.append(list(res.current_rows))
            if res.has_more_pages:
                res.fetch_next_page()
            else:
                break

        tracing = res.get_all_query_traces(max_wait_sec_per=900)
        page_events = []
        for trace in tracing:
            events = []
            for event in trace.events:
                events.append(f"{event.source} {event.source_elapsed} {event.description}")
            page_events.append('\n'.join(events))
        logger.info(f"Tracing:\n{'\n\n'.join(page_events)}")

        logger.debug(f"repair: {len(pages)} pages: {pages}")
        data_class.check_page_count(len(pages))
        assert len(res_rows) == len(all_rows)
        actual_row_ids = set()
        for res_row in res_rows:
            row_id = getattr(res_row, data_class.get_unique_key())
            actual_row_ids.add(row_id)
            assert row_id in all_rows
            data_class.check_result_row(row_id, res_row)
        assert actual_row_ids == all_rows

        # The replicas diverged, so the CL=ALL read must have hit a digest
        # mismatch, and the reconciliation must have found actual differences.
        digest_mismatches_after, diff_found_after = await read_repair_metrics()
        assert digest_mismatches_after > digest_mismatches_before
        assert diff_found_after > diff_found_before
        # Reconciliations are triggered by digest mismatches, so no more
        # diff-found events than digest mismatches.
        assert diff_found_after - diff_found_before <= digest_mismatches_after - digest_mismatches_before

        for node in (node1, node2):
            await manager.api.keyspace_flush(node.ip_addr, ks)
            await manager.api.keyspace_compaction(node.ip_addr, ks)

        logger.info("Check rows after read-repair")
        check_rows(cql, host1, all_rows)
        check_rows(cql, host2, all_rows)


async def write_with_others_down(manager: ScyllaClusterManager, nodes: list[ServerInfo], node: ServerInfo, stmts: list[str]) -> None:
    """Executes stmts at CL=ONE with the other nodes stopped, so that only node applies them"""
    others = [n for n in nodes if n != node]
    for other in others:
        await manager.server_stop_gracefully(other.server_id)
    await manager.driver_connect(node)
    cql, _ = await manager.get_ready_cql([node])
    for stmt in stmts:
        await cql.run_async(SimpleStatement(stmt, consistency_level=ConsistencyLevel.ONE))
    for other in others:
        await manager.server_start(other.server_id)
    await manager.servers_see_each_other(nodes)


async def test_read_repair_does_not_send_shadowed_data(manager: ScyllaClusterManager):
    """A replica holding a row tombstone must not receive the older row the
    tombstone shadows, only the replica missing the tombstone gets repaired.

    Otherwise the shadowed row lands in the tombstone holder's memtable, apart
    from the tombstone, and can outlive it once the tombstone is purged
    (SCYLLADB-6092).
    """
    cmdline = ["--hinted-handoff-enabled", "0"]
    nodes = await manager.servers_add(2, cmdline=cmdline, auto_rack_dc="dc1")
    node1, node2 = nodes
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH speculative_retry = 'NONE'")

        await write_with_others_down(manager, nodes, node2, [f"INSERT INTO {ks}.tbl (pk, ck, v) VALUES (0, 0, 0) USING TIMESTAMP 1"])
        await write_with_others_down(manager, nodes, node1, [f"DELETE FROM {ks}.tbl USING TIMESTAMP 2 WHERE pk = 0 AND ck = 0"])

        await manager.driver_connect()
        cql = manager.get_cql()
        host1, host2 = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 60)

        rows = cql.execute(SimpleStatement(f"SELECT * FROM {ks}.tbl WHERE pk = 0", consistency_level=ConsistencyLevel.ALL))
        assert list(rows) == []

        def clustering_rows(host: Host) -> list[tuple[dict, dict]]:
            return [(json.loads(r.metadata), json.loads(r.value))
                    for r in cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({ks}.tbl) WHERE pk = 0", host=host)
                    if r.partition_region == 2]

        node1_rows = clustering_rows(host1)
        logger.info(f"node1 clustering rows: {node1_rows}")
        assert node1_rows, "node1 lost its row tombstone"
        for metadata, value in node1_rows:
            assert metadata.get("marker") is None and "v" not in value, f"node1 received the shadowed row: {metadata} {value}"

        node2_rows = clustering_rows(host2)
        logger.info(f"node2 clustering rows: {node2_rows}")
        assert any((metadata.get("tombstone") or {}).get("timestamp") == 2 for metadata, _ in node2_rows), "node2 did not receive the row tombstone"


@pytest.mark.parametrize("limit, live_ck, shadowed_ck", [("LIMIT 1", 0, 1), ("PER PARTITION LIMIT 1", 0, 1), ("ORDER BY ck DESC LIMIT 1", 1, 0)],
                         ids=["limit", "per_partition_limit", "reversed"])
async def test_read_repair_does_not_send_shadowed_data_past_replica_page(manager: ScyllaClusterManager, limit: str, live_ck: int, shadowed_ck: int):
    """Like test_read_repair_does_not_send_shadowed_data, but the tombstone
    holder's reply ends before its tombstone because of the row limit or the
    per-partition limit, so no reply carries the tombstone.
    """
    cmdline = ["--hinted-handoff-enabled", "0"]
    nodes = await manager.servers_add(2, cmdline=cmdline, auto_rack_dc="dc1")
    node1, node2 = nodes
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH speculative_retry = 'NONE'")

        # node2 holds an old row at shadowed_ck. node1 holds a newer live row at
        # live_ck, which the read reaches first, and a tombstone shadowing the
        # row at shadowed_ck.
        await write_with_others_down(manager, nodes, node2, [f"INSERT INTO {ks}.tbl (pk, ck, v) VALUES (0, {shadowed_ck}, {shadowed_ck}) USING TIMESTAMP 1"])
        await write_with_others_down(manager, nodes, node1, [f"INSERT INTO {ks}.tbl (pk, ck, v) VALUES (0, {live_ck}, {live_ck}) USING TIMESTAMP 10",
                                                             f"DELETE FROM {ks}.tbl USING TIMESTAMP 2 WHERE pk = 0 AND ck = {shadowed_ck}"])

        await manager.driver_connect()
        cql = manager.get_cql()
        host1, host2 = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 60)

        rows = cql.execute(SimpleStatement(f"SELECT * FROM {ks}.tbl WHERE pk = 0 {limit}", consistency_level=ConsistencyLevel.ALL))
        assert list(rows) == [(0, live_ck, live_ck)]

        node1_rows = [(r.ck, json.loads(r.metadata), json.loads(r.value))
                      for r in cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({ks}.tbl) WHERE pk = 0", host=host1)
                      if r.partition_region == 2]
        logger.info(f"node1 clustering rows: {node1_rows}")
        for ck, metadata, value in node1_rows:
            if ck == shadowed_ck:
                assert metadata.get("marker") is None and "v" not in value, f"node1 received the shadowed row: {metadata} {value}"

        # The row the read returned is still repaired.
        node2_rows = [(r.ck, json.loads(r.metadata))
                      for r in cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({ks}.tbl) WHERE pk = 0", host=host2)
                      if r.partition_region == 2]
        logger.info(f"node2 clustering rows: {node2_rows}")
        assert any(ck == live_ck and (metadata.get("marker") or {}).get("timestamp") == 10 for ck, metadata in node2_rows), "node2 did not receive the returned row"


@pytest.mark.parametrize("limit, fetch_size", [("LIMIT 1", None), ("", 1)], ids=["limit", "paged"])
async def test_read_repair_does_not_send_shadowed_data_past_replica_reply(manager: ScyllaClusterManager, limit: str, fetch_size: int | None):
    """A range read, whose reply from the tombstone holder ends in an earlier
    partition than the one with its tombstone, so no reply carries the tombstone.
    """
    cmdline = ["--hinted-handoff-enabled", "0"]
    nodes = await manager.servers_add(2, cmdline=cmdline, auto_rack_dc="dc1")
    node1, node2 = nodes
    cql = manager.get_cql()

    # pk_a comes before pk_b in token order.
    pk_a, pk_b = sorted([0, 1], key=lambda pk: Murmur3Token.from_key(struct.pack('>i', pk)).value)

    # A single tablet, so that both partitions are read in one range read. Read
    # separately, the read of pk_a alone would satisfy the limit, and pk_b, with
    # node1's tombstone, wouldn't be read at all.
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH speculative_retry = 'NONE'")

        # node2 holds an old row in pk_b. node1 holds a live row in pk_a and a
        # tombstone shadowing the row in pk_b.
        await write_with_others_down(manager, nodes, node2, [f"INSERT INTO {ks}.tbl (pk, ck, v) VALUES ({pk_b}, 1, 1) USING TIMESTAMP 1"])
        await write_with_others_down(manager, nodes, node1, [f"INSERT INTO {ks}.tbl (pk, ck, v) VALUES ({pk_a}, 0, 0) USING TIMESTAMP 10",
                                                             f"DELETE FROM {ks}.tbl USING TIMESTAMP 2 WHERE pk = {pk_b} AND ck = 1"])

        await manager.driver_connect()
        cql = manager.get_cql()
        host1, host2 = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 60)

        rows = cql.execute(SimpleStatement(f"SELECT * FROM {ks}.tbl {limit}", consistency_level=ConsistencyLevel.ALL, fetch_size=fetch_size))
        assert list(rows) == [(pk_a, 0, 0)]

        def clustering_rows(host: Host, pk: int) -> list[tuple[dict, dict]]:
            return [(json.loads(r.metadata), json.loads(r.value))
                    for r in cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({ks}.tbl) WHERE pk = {pk}", host=host)
                    if r.partition_region == 2]

        node1_rows = clustering_rows(host1, pk_b)
        logger.info(f"node1 clustering rows in pk_b: {node1_rows}")
        for metadata, value in node1_rows:
            assert metadata.get("marker") is None and "v" not in value, f"node1 received the shadowed row: {metadata} {value}"

        # The row the read returned is still repaired.
        node2_rows = clustering_rows(host2, pk_a)
        logger.info(f"node2 clustering rows in pk_a: {node2_rows}")
        assert any((metadata.get("marker") or {}).get("timestamp") == 10 for metadata, _ in node2_rows), "node2 did not receive the returned row"


@pytest.mark.parametrize("limit, fetch_size", [("PER PARTITION LIMIT 1 LIMIT 2", None), ("PER PARTITION LIMIT 1", 5000)], ids=["unpaged", "paged"])
async def test_read_repair_does_not_send_shadowed_data_past_replica_partition(manager: ScyllaClusterManager, limit: str, fetch_size: int | None):
    """A range read with PER PARTITION LIMIT, where the tombstone holder has a
    live row before its tombstone in the lower partition.

    Unpaged, its reply stops that partition at the per-partition limit before
    the tombstone and goes on to the next one, so no reply carries the
    tombstone, and the row limit is reached in the next one. Paged, the
    filtering pager raises the per-partition limit of the read to the page
    size, so the replicas read past it and send the tombstone.
    """
    cmdline = ["--hinted-handoff-enabled", "0"]
    nodes = await manager.servers_add(2, cmdline=cmdline, auto_rack_dc="dc1")
    node1, node2 = nodes
    cql = manager.get_cql()

    # pk_a comes before pk_b in token order.
    pk_a, pk_b = sorted([0, 1], key=lambda pk: Murmur3Token.from_key(struct.pack('>i', pk)).value)

    # A single tablet, so that both partitions are read in one range read.
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH speculative_retry = 'NONE'")
        await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.tbl (pk, ck, v) VALUES ({pk_b}, 0, 0) USING TIMESTAMP 1", consistency_level=ConsistencyLevel.ALL))

        # node2 holds an old row at ck=1 in pk_a. node1 holds a newer live row
        # at ck=0 in pk_a and a tombstone shadowing the row at ck=1.
        await write_with_others_down(manager, nodes, node2, [f"INSERT INTO {ks}.tbl (pk, ck, v) VALUES ({pk_a}, 1, 1) USING TIMESTAMP 1"])
        await write_with_others_down(manager, nodes, node1, [f"INSERT INTO {ks}.tbl (pk, ck, v) VALUES ({pk_a}, 0, 0) USING TIMESTAMP 10",
                                                             f"DELETE FROM {ks}.tbl USING TIMESTAMP 2 WHERE pk = {pk_a} AND ck = 1"])

        await manager.driver_connect()
        cql = manager.get_cql()
        host1, host2 = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 60)

        rows = cql.execute(SimpleStatement(f"SELECT * FROM {ks}.tbl {limit}", consistency_level=ConsistencyLevel.ALL, fetch_size=fetch_size))
        assert list(rows) == [(pk_a, 0, 0), (pk_b, 0, 0)]

        node1_rows = [(r.ck, json.loads(r.metadata), json.loads(r.value))
                      for r in cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({ks}.tbl) WHERE pk = {pk_a}", host=host1)
                      if r.partition_region == 2]
        logger.info(f"node1 clustering rows in pk_a: {node1_rows}")
        for ck, metadata, value in node1_rows:
            if ck == 1:
                assert metadata.get("marker") is None and "v" not in value, f"node1 received the shadowed row: {metadata} {value}"

        # The row the read returned is still repaired.
        node2_rows = [(r.ck, json.loads(r.metadata))
                      for r in cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({ks}.tbl) WHERE pk = {pk_a}", host=host2)
                      if r.partition_region == 2]
        logger.info(f"node2 clustering rows in pk_a: {node2_rows}")
        assert any(ck == 0 and (metadata.get("marker") or {}).get("timestamp") == 10 for ck, metadata in node2_rows), "node2 did not receive the returned row"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_read_repair_with_trace_logging(request, manager):
    logger.info("Creating a new cluster")
    cmdline = ["--hinted-handoff-enabled", "0", "--logger-log-level", "mutation_data=trace:debug_error_injection=trace"]
    config = {"read_request_timeout_in_ms": 60000}

    [node1, node2] = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc1")

    cql = manager.get_cql()
    srvs = await manager.running_servers()
    await wait_for_cql_and_get_hosts(cql, srvs, time.time() + 60)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2};") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk bigint, ck bigint, c int, PRIMARY KEY (pk, ck));")

        await cql.run_async(f"INSERT INTO {ks}.t (pk, ck, c) VALUES (0, 0, 0)")

        insert_stmt = cql.prepare(f"INSERT INTO {ks}.t (pk, ck, c) VALUES (?, ?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ONE

        await manager.api.enable_injection(node1.ip_addr, "database_apply", one_shot=False, parameters={"ks_name": ks, "cf_name": "t", "what": "throw"})
        for ck in range(0, 100):
            await cql.run_async(insert_stmt, (0, ck, ck))
        await manager.api.disable_injection(node1.ip_addr, "database_apply")

        tracing = execute_with_tracing(cql, SimpleStatement(f"SELECT * FROM {ks}.t WHERE pk = 0", consistency_level = ConsistencyLevel.ALL), log = True)

        assert len(tracing) == 1 # 1 page

        found_read_repair = False
        for event in tracing[0]:
            found_read_repair |= "digest mismatch, starting read repair" == event.description

        assert found_read_repair


async def test_no_digest_mismatch_on_expired_data(manager: ScyllaClusterManager):
    """
    Replicas must agree on whether expired data past gc_grace_seconds is purged
    from query results, however old their commitlogs are. A replica whose
    commitlog still held older entries for the table used to keep the dead cells
    and return a different digest than a freshly restarted one, and every CL=ALL
    read went to read repair, which could not make the digests match.
    """
    servers = await manager.servers_add(3, auto_rack_dc="dc1")
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int, ck int, v int, PRIMARY KEY (pk, ck))"
                            " WITH gc_grace_seconds = 0 AND tombstone_gc = {'mode': 'timeout'}")

        # Written first, so that the table's oldest commitlog entry is not newer than the expiring row.
        await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk, ck, v) VALUES (0, 0, 0)", consistency_level=ConsistencyLevel.ALL))
        await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.t (pk, ck, v) VALUES (1, 0, 0) USING TTL 1", consistency_level=ConsistencyLevel.ALL))
        expired_at = time.time() + 1

        # The restarted replica's commitlog has no entries for the table.
        await manager.rolling_restart([servers[0]])
        await asyncio.sleep(max(0, expired_at + 1 - time.time()))

        tracing = execute_with_tracing(cql, SimpleStatement(f"SELECT * FROM {ks}.t WHERE pk = 1", consistency_level=ConsistencyLevel.ALL), log=True)
        assert not any(event.description == "digest mismatch, starting read repair" for page in tracing for event in page)


async def replica_clustering_rows(cql: Session, host: Host, ks: str) -> tuple[set[int], set[int]]:
    """Returns the clustering keys the replica on host has in pk = 0, and those of them which have a row tombstone

    MUTATION_FRAGMENTS() reads the local replica of the node it is sent to.
    """
    res = await cql.run_async(f"SELECT ck, metadata FROM MUTATION_FRAGMENTS({ks}.t) WHERE pk = 0 AND partition_region = 2 ALLOW FILTERING", host=host)
    cks = {row.ck for row in res}
    tombstoned_cks = {row.ck for row in res if row.metadata and '"tombstone":{"timestamp"' in row.metadata}
    return cks, tombstoned_cks


async def write_dropped_by(manager: ScyllaClusterManager, cql: Session, nodes: ServerInfo | list[ServerInfo], ks: str, stmt, params=None) -> None:
    """Executes a CL=ONE write to ks.t while nodes drop the writes to this table

    The write succeeds once another replica has applied it, which can be before it reached
    the nodes. So wait until each of them has failed the write too, before letting them apply
    writes again.
    """
    if isinstance(nodes, ServerInfo):
        nodes = [nodes]

    async def failed_writes(node: ServerInfo) -> int:
        metrics = await manager.metrics.query(node.ip_addr)
        return int(metrics.get("scylla_database_total_writes_failed") or 0)

    failed_writes_before = [await failed_writes(node) for node in nodes]

    async def nodes_failed_the_write() -> bool | None:
        return all([await failed_writes(node) > before for node, before in zip(nodes, failed_writes_before)]) or None

    for node in nodes:
        await manager.api.enable_injection(node.ip_addr, "database_apply", one_shot=False,
                                           parameters={"ks_name": ks, "cf_name": "t", "what": "throw"})
    await cql.run_async(stmt, params)
    await wait_for(nodes_failed_the_write, time.time() + 60)
    for node in nodes:
        await manager.api.disable_injection(node.ip_addr, "database_apply")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("reversed_query", [True, False], ids=["reversed", "forward"])
@pytest.mark.parametrize("paged", [False, True], ids=["unpaged", "paged"])
@pytest.mark.parametrize("per_partition_limit", [False, True], ids=["limit", "per_partition_limit"])
async def test_read_repair_replica_missing_first_row(manager: ScyllaClusterManager, reversed_query: bool, paged: bool, per_partition_limit: bool):
    """Read repair, when one replica misses the first row in query order

    One replica misses the newest row (reversed query) or the oldest row
    (forward query). A CL=ALL read hits a digest mismatch and reconciles.
    The reconciled result must contain the missing row, the reconciliation
    must succeed without retries, and the replica must be repaired. LIMIT
    and PER PARTITION LIMIT are checked separately by the reconciliation,
    so both are covered.

    Reproduces a bug where read repair of reversed queries applied the
    legacy reverse-order logic to mutations that are already in query order:
    unpaged reads retried the same read until they timed out, without ever
    repairing the replica, and paged reads returned stale rows.
    """
    cmdline = ["--hinted-handoff-enabled", "0", "--cache-hit-rate-read-balancing", "0"]
    config = {"read_request_timeout_in_ms": 10000}
    nodes = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc1")
    node1, node2 = nodes

    cql = manager.get_cql()
    host1, host2 = await wait_for_cql_and_get_hosts(cql, nodes, time.time() + 60)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH speculative_retry = 'NONE'")

        # Written at CL=ALL, so that both replicas have them before node1 starts dropping writes.
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.t (pk, ck, v) VALUES (?, ?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL

        common_cks = list(range(1, 10))
        for ck in common_cks:
            await cql.run_async(insert_stmt, (0, ck, ck))

        # The row node1 misses is the first one in query order. It is written at CL=ONE while
        # node1 drops writes, so the write succeeds once node2 has applied it.
        missing_ck = 10 if reversed_query else 0
        insert_stmt.consistency_level = ConsistencyLevel.ONE
        await write_dropped_by(manager, cql, node1, ks, insert_stmt, (0, missing_ck, missing_ck))

        # The replicas have diverged: node2 has the row, node1 does not.
        assert missing_ck not in (await replica_clustering_rows(cql, host1, ks))[0]
        assert missing_ck in (await replica_clustering_rows(cql, host2, ks))[0]

        # A limit of 1 is never paged on the server side, a limit of 2 with a larger page size is.
        limit = 2 if paged else 1
        order = "DESC" if reversed_query else "ASC"
        limit_clause = f"PER PARTITION LIMIT {limit}" if per_partition_limit else f"LIMIT {limit}"
        select = f"SELECT ck FROM {ks}.t WHERE pk = 0 ORDER BY ck {order} {limit_clause}"

        async def sum_metric(name: str) -> int:
            total = 0
            for node in nodes:
                metrics = await manager.metrics.query(node.ip_addr)
                total += metrics.get(name) or 0
            return int(total)

        retries_before = await sum_metric("scylla_storage_proxy_coordinator_read_retries")
        read_repairs_before = await sum_metric("scylla_storage_proxy_coordinator_foreground_read_repairs")

        res = cql.execute(SimpleStatement(select, consistency_level=ConsistencyLevel.ALL, fetch_size=100 if paged else None), host=host1)
        actual_cks = [row.ck for row in res]

        retries_after = await sum_metric("scylla_storage_proxy_coordinator_read_retries")
        read_repairs_after = await sum_metric("scylla_storage_proxy_coordinator_foreground_read_repairs")

        expected_cks = sorted(common_cks + [missing_ck], reverse=reversed_query)[:limit]
        assert actual_cks == expected_cks
        assert read_repairs_after > read_repairs_before
        assert retries_after == retries_before

        # node1 got the row it missed.
        assert missing_ck in (await replica_clustering_rows(cql, host1, ks))[0]


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("reversed_query", [True, False], ids=["reversed", "forward"])
async def test_read_repair_replica_missing_first_tombstones(manager: ScyllaClusterManager, reversed_query: bool):
    """Paged read repair, when one replica misses the deletes of the first rows in query order

    node1 misses the deletion of the first two rows in query order, so its
    page starts with two rows node2 only has tombstones for. Once reconciled,
    the result's last row lies beyond the last row of node1's page, so the
    coordinator cannot know whether node1 has more rows before it: the page
    has to be trimmed to node1's last row, a short read, and the client
    fetches the rest with the next page. node1 does have such a row, the
    first live one in query order, which node2 misses: a page trimmed at the
    wrong end skips it and returns the rows after it instead. Checks that the
    paged result is exactly the live rows, that the reconciliation needs no
    retry, and that both replicas get what they missed.

    Reproduces the paged half of the bug: read repair of reversed queries
    trimmed the wrong end of the reconciled result, returning stale rows.
    """
    cmdline = ["--hinted-handoff-enabled", "0", "--cache-hit-rate-read-balancing", "0"]
    config = {"read_request_timeout_in_ms": 10000}
    nodes = await manager.servers_add(2, cmdline=cmdline, config=config, auto_rack_dc="dc1")
    node1, node2 = nodes

    cql = manager.get_cql()
    host1, host2 = await wait_for_cql_and_get_hosts(cql, nodes, time.time() + 60)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH speculative_retry = 'NONE'")

        # The writes both replicas get are written at CL=ALL, the ones a replica drops at CL=ONE.
        insert_stmt = cql.prepare(f"INSERT INTO {ks}.t (pk, ck, v) VALUES (?, ?, ?)")
        insert_stmt.consistency_level = ConsistencyLevel.ALL
        dropped_insert_stmt = cql.prepare(f"INSERT INTO {ks}.t (pk, ck, v) VALUES (?, ?, ?)")
        dropped_insert_stmt.consistency_level = ConsistencyLevel.ONE
        dropped_delete_stmt = cql.prepare(f"DELETE FROM {ks}.t WHERE pk = ? AND ck = ?")
        dropped_delete_stmt.consistency_level = ConsistencyLevel.ONE

        # The first two rows in query order get deleted, which node1 misses; the third one, the
        # first live row in query order, is missed by node2.
        cks = list(range(1, 10))
        deleted_cks = [9, 8] if reversed_query else [1, 2]
        skipped_ck = 7 if reversed_query else 3
        for ck in cks:
            if ck == skipped_ck:
                await write_dropped_by(manager, cql, node2, ks, dropped_insert_stmt, (0, ck, ck))
            else:
                await cql.run_async(insert_stmt, (0, ck, ck))
        for ck in deleted_cks:
            await write_dropped_by(manager, cql, node1, ks, dropped_delete_stmt, (0, ck))

        # The replicas have diverged: node1 has the skipped row and no tombstones, node2 has
        # the tombstones and not the skipped row.
        node1_cks, node1_tombstoned_cks = await replica_clustering_rows(cql, host1, ks)
        node2_cks, node2_tombstoned_cks = await replica_clustering_rows(cql, host2, ks)
        assert skipped_ck in node1_cks and not node1_tombstoned_cks
        assert skipped_ck not in node2_cks and node2_tombstoned_cks == set(deleted_cks)

        # A limit of 2 with a larger page size is paged on the server side, so short reads are
        # allowed: node1's page ends at its second row, before the reconciled result's last row.
        order = "DESC" if reversed_query else "ASC"
        select = f"SELECT ck FROM {ks}.t WHERE pk = 0 ORDER BY ck {order} LIMIT 2"

        async def sum_metric(name: str) -> int:
            total = 0
            for node in nodes:
                metrics = await manager.metrics.query(node.ip_addr)
                total += metrics.get(name) or 0
            return int(total)

        retries_before = await sum_metric("scylla_storage_proxy_coordinator_read_retries")
        read_repairs_before = await sum_metric("scylla_storage_proxy_coordinator_foreground_read_repairs")

        res = cql.execute(SimpleStatement(select, consistency_level=ConsistencyLevel.ALL, fetch_size=100), host=host1)
        actual_cks = [row.ck for row in res]

        retries_after = await sum_metric("scylla_storage_proxy_coordinator_read_retries")
        read_repairs_after = await sum_metric("scylla_storage_proxy_coordinator_foreground_read_repairs")

        expected_cks = sorted(set(cks) - set(deleted_cks), reverse=reversed_query)[:2]
        assert expected_cks[0] == skipped_ck
        assert actual_cks == expected_cks
        assert read_repairs_after > read_repairs_before
        assert retries_after == retries_before

        # node1 must have the tombstones now, and node2 the row it missed.
        _, node1_tombstoned_cks = await replica_clustering_rows(cql, host1, ks)
        assert set(deleted_cks) <= node1_tombstoned_cks, f"deleted={deleted_cks} tombstoned on node1={node1_tombstoned_cks}"
        node2_cks, _ = await replica_clustering_rows(cql, host2, ks)
        assert skipped_ck in node2_cks


# Writes of the per-partition limit scenarios: (partition, ck, timestamp, live), where partition
# is the index of the partition in token order and live=False is a row deletion.
Writes: TypeAlias = list[tuple[int, int, int, bool]]


def live(p: int, cks: list[int], ts: int) -> Writes:
    return [(p, ck, ts, True) for ck in cks]


def deleted(p: int, cks: list[int], ts: int) -> Writes:
    return [(p, ck, ts, False) for ck in cks]


# Each scenario: (writes of each replica, LIMIT, whether the read is restricted to partition 0,
# expected (partition, ck) rows). The read uses PER PARTITION LIMIT 2.
per_partition_limit_scenarios = {
    # A stops its reply at the per-partition limit, at ck2, before its newer deletion of ck4.
    # The reconciled partition has 4 live rows, more than the row limit, so the check of the
    # partition against the replicas' replies was skipped, and ck4 was returned.
    "single_partition": ([live(0, [1, 2, 3], 1) + deleted(0, [4], 10),
                          deleted(0, [1, 2, 3], 5) + live(0, [4, 5], 2),
                          live(0, [6, 7], 1)],
                         3, True, [(0, 5), (0, 6)]),
    # Same with two replicas: A stops at ck2, before its newer deletion of ck3.
    "two_replicas": ([live(0, [1, 2], 1) + deleted(0, [3], 10),
                      deleted(0, [1], 5) + live(0, [3, 4], 2)],
                     3, True, [(0, 2), (0, 4)]),
    # A stops at the row limit in partition 1, before its newer deletion in partition 2. The
    # reconciled partition 1 has 4 live rows, so the row limit was taken to end in partition 1,
    # and partition 2 was returned without being checked against A's reply.
    "multi_partition_row_limit": ([live(0, [1], 1) + live(1, [3, 4], 1) + deleted(2, [1], 10),
                                   deleted(0, [1], 5) + live(1, [1, 2], 1) + live(2, [1], 2)],
                                  3, False, [(1, 1), (1, 2)]),
    # A stops at the per-partition limit in partition 1, the partition the row limit ends in,
    # before its newer deletion of ck3. Its reply has fewer rows than the row limit, so it was
    # not checked against the result at all.
    "multi_partition_per_partition_limit": ([live(1, [1, 2], 1) + deleted(1, [3], 10),
                                             live(0, [1, 2], 1) + deleted(1, [1, 2], 5) + live(1, [3], 2)],
                                            3, False, [(0, 1), (0, 2)]),
    # Same, but A goes on to partition 2 and stops at the row limit there, so it does not reach
    # its end, and its reply ends past the partition the row limit ends in.
    "multi_partition_per_partition_limit_then_row_limit": ([live(1, [1, 2], 1) + deleted(1, [3], 10) + live(2, [1], 1),
                                                            live(0, [1, 2], 1) + deleted(1, [1, 2], 5) + live(1, [3], 2)],
                                                           3, False, [(0, 1), (0, 2), (2, 1)]),
    # A stops at the per-partition limit in partition 1, but B deleted ck1 there, so the
    # reconciled partition 1 is short of the per-partition limit and A has to be asked for more.
    # The reconciled partition 0 has 4 live rows, so partition 1 was taken to be beyond the row
    # limit, and only its ck2 was returned.
    "short_partition": ([live(0, [3, 4], 1) + live(1, [1, 2, 3], 1),
                         live(0, [1, 2], 1) + deleted(1, [1], 10)],
                        5, False, [(0, 1), (0, 2), (1, 2), (1, 3)]),
}


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("scenario", per_partition_limit_scenarios.keys())
async def test_read_repair_per_partition_limit(manager: ScyllaClusterManager, scenario: str):
    """Read repair of an unpaged read with both PER PARTITION LIMIT and LIMIT

    Each write lands on one replica only. The replicas' replies to the
    limited read differ in where they stop, and the reconciled result has
    to stay within what each replica replied, or the coordinator has to
    retry with higher limits. Checks that the result is the same as the
    limits applied to the fully merged data.

    Reproduces SCYLLADB-6835: the reconciliation counted all live rows of
    a partition against the row limit, while at most the per-partition
    limit of them is returned, so it returned rows past a replica's reply,
    which that replica had deleted.

    The read is unpaged: a paged read with PER PARTITION LIMIT is limited
    by the filtering pager, which sets both limits of the read to the page
    size.
    """
    replica_writes, limit, single_partition, expected = per_partition_limit_scenarios[scenario]
    cmdline = ["--hinted-handoff-enabled", "0", "--cache-hit-rate-read-balancing", "0"]
    nodes = await manager.servers_add(len(replica_writes), cmdline=cmdline, auto_rack_dc="dc1")
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, nodes, time.time() + 60)

    # Partition keys in token order, the order of a partition range scan.
    pks = sorted(range(3), key=lambda pk: Murmur3Token.from_key(struct.pack(">i", pk)).value)

    # One tablet, so that a range scan reads all the partitions in one reconciliation.
    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {len(nodes)}}}"
                                          " AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH speculative_retry = 'NONE'")

        for node, writes in zip(nodes, replica_writes):
            others = [n for n in nodes if n != node]
            for p, ck, ts, is_live in writes:
                if is_live:
                    stmt = f"INSERT INTO {ks}.t (pk, ck, v) VALUES ({pks[p]}, {ck}, {ck}) USING TIMESTAMP {ts}"
                else:
                    stmt = f"DELETE FROM {ks}.t USING TIMESTAMP {ts} WHERE pk = {pks[p]} AND ck = {ck}"
                await write_dropped_by(manager, cql, others, ks, SimpleStatement(stmt, consistency_level=ConsistencyLevel.ONE))

        where = f"WHERE pk = {pks[0]}" if single_partition else ""
        res = cql.execute(SimpleStatement(f"SELECT pk, ck FROM {ks}.t {where} PER PARTITION LIMIT 2 LIMIT {limit}",
                                          consistency_level=ConsistencyLevel.ALL, fetch_size=None))
        assert [(pks.index(row.pk), row.ck) for row in res] == expected


async def read_repair_spare_cluster(manager: ScyllaClusterManager):
    cmdline = ["--hinted-handoff-enabled", "0", "--cache-hit-rate-read-balancing", "0"]
    servers = await manager.servers_add(3, cmdline=cmdline, auto_rack_dc="dc1")
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    return servers, hosts, cql


async def write_rows_failing_on(manager: ScyllaClusterManager, cql, ks: str, failing: list[ServerInfo], rows: int, cl: ConsistencyLevel) -> None:
    injection_args = {"ks_name": ks, "cf_name": "tbl", "what": "throw"}
    for srv in failing:
        await manager.api.enable_injection(srv.ip_addr, "database_apply", one_shot=False, parameters=injection_args)
    insert = cql.prepare(f"INSERT INTO {ks}.tbl (pk, ck, v) VALUES (0, ?, ?)")
    insert.consistency_level = cl
    await asyncio.gather(*[cql.run_async(insert, (ck, ck)) for ck in range(rows)])


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("speculative_retry, where", [("NONE", "pk = 0 AND ck = {}"), ("ALWAYS", "pk = 0 AND ck = {}"), ("NONE", "ck = {} ALLOW FILTERING")],
                         ids=["NONE", "ALWAYS", "range"])
async def test_read_repair_replaces_failed_read_target(manager: ScyllaClusterManager, speculative_retry: str, where: str):
    """A target whose mutation data read fails during read repair is replaced
    by a spare replica and the read succeeds."""
    servers, hosts, cql = await read_repair_spare_cluster(manager)
    stale, stale_host = servers[0], hosts[0]
    rows = 20

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH speculative_retry = '{speculative_retry}'")
        # At CL=TWO, so that both other replicas have the rows before the reads.
        await write_rows_failing_on(manager, cql, ks, [stale], rows, ConsistencyLevel.TWO)
        await manager.api.disable_injection(stale.ip_addr, "database_apply")
        await manager.api.enable_injection(stale.ip_addr, "fail_mutation_query", one_shot=False, parameters={"ks_name": ks, "cf_name": "tbl"})

        # The stale replica coordinates, so it is always one of the targets. With
        # ALWAYS, the digests match if the other two replicas answer first.
        for ck in range(rows):
            res = await cql.run_async(SimpleStatement(f"SELECT * FROM {ks}.tbl WHERE {where.format(ck)}", consistency_level=ConsistencyLevel.QUORUM), host=stale_host)
            assert res == [(0, ck, ck)]
        # Each read repair includes the stale replica, so its failed data read is redirected
        # once per read repair. Without ALWAYS, every read compares it and repairs.
        metrics = await manager.metrics.query(stale.ip_addr)
        repairs = metrics.get("scylla_storage_proxy_coordinator_foreground_read_repairs") or 0
        redirects = metrics.get("scylla_storage_proxy_coordinator_read_repair_spare_read_redirects") or 0
        assert redirects == repairs
        if speculative_retry != "ALWAYS":
            assert repairs == rows


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("where", ["pk = 0 AND ck = {}", "ck = {} ALLOW FILTERING"], ids=["single_partition", "range"])
async def test_read_repair_replaces_failed_write_target(manager: ScyllaClusterManager, where: str):
    """A target whose write fails during read repair is replaced by a spare
    replica, the read succeeds and what it returned is on the spare too."""
    servers, hosts, cql = await read_repair_spare_cluster(manager)
    _, failing, spare = servers
    _, failing_host, spare_host = hosts
    rows = 50

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        # Only one replica, the holder, has the rows at first. Without speculative retry,
        # each read picks the coordinator and one of the other two replicas at random, so
        # about half of them reconcile the holder with the failing replica.
        await cql.run_async(f"CREATE TABLE {ks}.tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH speculative_retry = 'NONE'")
        await write_rows_failing_on(manager, cql, ks, [failing, spare], rows, ConsistencyLevel.ONE)
        await manager.api.disable_injection(spare.ip_addr, "database_apply")

        # The failing replica coordinates, so it is always a target, and its
        # repair write fails.
        returned = []
        for ck in range(rows):
            res = await cql.run_async(SimpleStatement(f"SELECT * FROM {ks}.tbl WHERE {where.format(ck)}", consistency_level=ConsistencyLevel.QUORUM), host=failing_host)
            if res:
                assert res == [(0, ck, ck)]
                returned.append(ck)
        logger.info(f"rows returned while only the holder had them: {returned}")
        assert returned
        metrics = await manager.metrics.query(failing.ip_addr)
        assert metrics.get("scylla_storage_proxy_coordinator_read_repair_spare_write_redirects")

        # A read must not return a row which only one replica has, the next QUORUM
        # read could miss it. The failing replica rejects it, so the spare has it.
        res = await cql.run_async(f"SELECT ck, partition_region FROM MUTATION_FRAGMENTS({ks}.tbl) WHERE pk = 0", host=spare_host)
        assert set(returned) <= {row.ck for row in res if row.partition_region == 2}
