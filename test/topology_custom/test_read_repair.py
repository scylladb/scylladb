#
# Copyright (C) 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
#

import datetime
import glob
import json
import logging
import os
import pytest
import random
import struct
import subprocess
import tempfile
import time
from typing import TypeAlias, Any

from cassandra.cluster import ConsistencyLevel, Session  # type: ignore
from cassandra.query import SimpleStatement  # type: ignore
from cassandra.pool import Host  # type: ignore
from cassandra.murmur3 import murmur3  # type: ignore

from test.pylib.util import wait_for, wait_for_cql_and_get_hosts, execute_with_tracing
from test.pylib.internal_types import ServerInfo
from test.pylib.manager_client import ManagerClient
from test.topology.conftest import skip_mode
from test.topology.util import new_test_keyspace


logger = logging.getLogger(__name__)


def serialize_int(i: int) -> str:
    return struct.pack(">l", i).hex()


def serialize_key(i: int) -> str:
    return struct.pack(">hl", 4, i).hex()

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
    def generate_sstable(self, total_rows: int, live_rows: set[int], dead_timestamp: int, live_timestamp: int,
                         deletion_time: datetime.datetime) -> list[dict[str, Any]]:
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
    def generate_sstable(cls, total_rows: int, live_rows: set[int], dead_timestamp: int, live_timestamp: int,
                         deletion_time: datetime.datetime) -> list[dict[str, Any]]:
        rows = []
        formatted_deletion_time = deletion_time.strftime("%Y-%m-%d %H:%M:%S")
        serialized_value = serialize_int(cls.v)
        for ck in range(total_rows):
            row = {
                "type": "clustering-row",
                "key": {"raw": serialize_key(ck)},
            }
            if ck in live_rows:
                row["marker"] = {"timestamp": live_timestamp}
                row["columns"] = {"v": {
                    "is_live": True,
                    "type": "regular",
                    "timestamp": live_timestamp,
                    "value": serialized_value,
                }}
            else:
                row["tombstone"] = {"timestamp": dead_timestamp, "deletion_time": formatted_deletion_time}
            rows.append(row)

        assert len(rows) == total_rows

        return [
            {
                "key": {"raw": serialize_key(cls.pk)},
                "clustering_elements": rows,
            },
        ]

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

    class PartitionKey:
        def __init__(self, value):
            self.value = value
            self.raw = serialize_key(self.value)
            self.token = murmur3(struct.pack(">l", self.value))

        def __lt__(self, o):
            return self.token < o.token

    @classmethod
    def get_select_query(self, ks):
        return f"SELECT * FROM {ks}.tbl"

    @classmethod
    def generate_sstable(cls, total_rows: int, live_rows: set[int], dead_timestamp: int, live_timestamp: int,
                         deletion_time: datetime.datetime) -> list[dict[str, Any]]:
        partitions = []
        formatted_deletion_time = deletion_time.strftime("%Y-%m-%d %H:%M:%S")
        serialized_value = serialize_int(cls.v)
        pks = sorted([cls.PartitionKey(pk) for pk in range(total_rows)])
        for pk in pks:
            partition: dict[str, Any] = {
                "key": {"raw": pk.raw, "token": pk.token},
            }
            if pk.value in live_rows:
                partition["clustering_elements"] = [
                    {
                        "type": "clustering-row",
                        "key": {"raw": ""},
                        "marker": {"timestamp": live_timestamp},
                        "columns": {"v": {
                            "is_live": True,
                            "type": "regular",
                            "timestamp": live_timestamp,
                            "value": serialized_value,
                        }},
                    },
                ]
            else:
                partition["tombstone"] = {"timestamp": dead_timestamp, "deletion_time": formatted_deletion_time}

            partitions.append(partition)

        assert len(partitions) == total_rows
        return partitions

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


@pytest.fixture(scope="function")
def workdir():
    with tempfile.TemporaryDirectory() as tmp_dir:
        yield tmp_dir


@pytest.mark.parametrize("data_class", incremental_repair_test_data)
@pytest.mark.asyncio
async def test_incremental_read_repair(data_class: DataClass, workdir: str, manager: ManagerClient):
    """Stress the incremental read repair logic

    Write a long stream of row tombstones, with a live row before and after.
    """
    seed = int(time.time())
    logger.info(f"random-seed: {seed}")
    random.seed(seed)
    cmdline = ["--hinted-handoff-enabled", "0",
               "--query-tombstone-page-limit", "10",
               "--query-page-size-in-bytes", "1024"]
    node1 = await manager.server_add(cmdline=cmdline)
    node2 = await manager.server_add(cmdline=cmdline)

    cql = manager.get_cql()

    host1, host2 = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 30)

    # The test generates and uploads sstables, assuming their specific
    # contents. These assumptions are not held with tablets, which
    # distribute data among sstables differently than vnodes.
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = { 'enabled': false }") as ks:
        table_schema = f"CREATE TABLE {ks}.tbl ({data_class.get_column_spec()}) WITH speculative_retry = 'NONE'"
        cql.execute(table_schema)

        schema_file_path = os.path.join(workdir, "schema.cql")
        with open(schema_file_path, "w") as schema_file:
            schema_file.write(table_schema)

        dead_timestamp = int(time.time() * 1000)
        live_timestamp = dead_timestamp + 1

        total_rows = 100
        max_live_rows = 8
        deletion_time = datetime.datetime.now()

        row_set: TypeAlias = set[int]

        async def generate_and_upload_sstable(node: ServerInfo, node_row: int) -> row_set:
            live_rows = {random.randint(0, total_rows - 1) for _ in range(random.randint(0, max_live_rows))}
            live_rows.add(node_row)

            sstable = data_class.generate_sstable(total_rows, live_rows, dead_timestamp, live_timestamp, deletion_time)
            scylla_exe = await manager.server_get_exe(node.server_id)
            node_workdir = await manager.server_get_workdir(node.server_id)
            table_upload_dir = glob.glob(os.path.join(node_workdir, "data", ks, "tbl-*", "upload"))[0]

            input_file_path = os.path.join(workdir, f"node{node.server_id}.sstable.json")
            with open(input_file_path, "w") as f:
                json.dump(sstable, f, indent=4)

            subprocess.check_call([
                scylla_exe, "sstable", "write",
                "--schema-file", schema_file_path,
                "--input-file", input_file_path,
                "--output-dir", table_upload_dir,
                "--generation", "1"])

            await manager.api.load_new_sstables(node.ip_addr, ks, "tbl")

            return live_rows

        node1_rows = await generate_and_upload_sstable(node1, 0)
        node2_rows = await generate_and_upload_sstable(node2, total_rows - 1)
        all_rows = node1_rows | node2_rows
        assert len(all_rows) >= 2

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
            assert len(actual_live_rows) + len(actual_dead_rows) == total_rows

        logger.info("Check rows with CL=ONE before read-repair")
        check_rows(cql, host1, node1_rows)
        check_rows(cql, host2, node2_rows)

        logger.info("Run read-repair")
        res = cql.execute(SimpleStatement(data_class.get_select_query(ks), consistency_level=ConsistencyLevel.ALL))
        res_rows = []
        pages = []
        while True:
            res_rows.extend(list(res.current_rows))
            pages.append(list(res.current_rows))
            if res.has_more_pages:
                res.fetch_next_page()
            else:
                break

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

        for node in (node1, node2):
            await manager.api.keyspace_flush(node.ip_addr, ks)
            await manager.api.keyspace_compaction(node.ip_addr, ks)

        logger.info("Check rows with CL=ONE after read-repair")
        check_rows(cql, host1, all_rows)
        check_rows(cql, host2, all_rows)


@pytest.mark.asyncio
@skip_mode('release', 'error injections are not supported in release mode')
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

        await manager.api.enable_injection(node1.ip_addr, "database_apply", one_shot=False)
        for ck in range(0, 100):
            await cql.run_async(insert_stmt, (0, ck, ck))
        await manager.api.disable_injection(node1.ip_addr, "database_apply")

        tracing = execute_with_tracing(cql, SimpleStatement(f"SELECT * FROM {ks}.t WHERE pk = 0", consistency_level = ConsistencyLevel.ALL), log = True)

        assert len(tracing) == 1 # 1 page

        found_read_repair = False
        for event in tracing[0]:
            found_read_repair |= "digest mismatch, starting read repair" == event.description

        assert found_read_repair


async def replica_clustering_rows(cql: Session, host: Host, ks: str) -> tuple[set[int], set[int]]:
    """Returns the clustering keys the replica on host has in pk = 0, and those of them which have a row tombstone

    MUTATION_FRAGMENTS() reads the local replica of the node it is sent to.
    """
    res = await cql.run_async(f"SELECT ck, metadata FROM MUTATION_FRAGMENTS({ks}.t) WHERE pk = 0 AND partition_region = 2 ALLOW FILTERING", host=host)
    cks = {row.ck for row in res}
    tombstoned_cks = {row.ck for row in res if row.metadata and '"tombstone":{"timestamp"' in row.metadata}
    return cks, tombstoned_cks


async def write_dropped_by(manager: ManagerClient, cql: Session, node: ServerInfo, ks: str, stmt, params) -> None:
    """Executes a CL=ONE write to ks.t while node drops the writes to this table

    The write succeeds once the other replica has applied it, which can be before it reached
    node. So wait until node has failed the write too, before letting it apply writes again.
    """
    async def failed_writes() -> int:
        metrics = await manager.metrics.query(node.ip_addr)
        return int(metrics.get("scylla_database_total_writes_failed") or 0)

    failed_writes_before = await failed_writes()

    async def node_failed_the_write() -> bool | None:
        return await failed_writes() > failed_writes_before or None

    await manager.api.enable_injection(node.ip_addr, "database_apply", one_shot=False,
                                       parameters={"ks_name": ks, "cf_name": "t", "what": "throw"})
    try:
        await cql.run_async(stmt, params)
        await wait_for(node_failed_the_write, time.time() + 60)
    finally:
        await manager.api.disable_injection(node.ip_addr, "database_apply")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("reversed_query", [True, False], ids=["reversed", "forward"])
@pytest.mark.parametrize("paged", [False, True], ids=["unpaged", "paged"])
@pytest.mark.parametrize("per_partition_limit", [False, True], ids=["limit", "per_partition_limit"])
async def test_read_repair_replica_missing_first_row(manager: ManagerClient, reversed_query: bool, paged: bool, per_partition_limit: bool):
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
async def test_read_repair_replica_missing_first_tombstones(manager: ManagerClient, reversed_query: bool):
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
