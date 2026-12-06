#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import logging

import pytest
from cassandra import ConsistencyLevel, ReadFailure  # type: ignore
from cassandra.policies import FallthroughRetryPolicy  # type: ignore
from cassandra.query import SimpleStatement  # type: ignore

from test.cluster.util import new_test_keyspace
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)


class ReadFailedOnReplicaError(AssertionError):
    """A read failed on one replica error although a live replica was left (SCYLLADB-6423)."""


@pytest.mark.parametrize("query", [
    pytest.param("single_partition", marks=pytest.mark.xfail(reason="SCYLLADB-6423", raises=ReadFailedOnReplicaError)),
    pytest.param("range_scan", marks=pytest.mark.xfail(reason="SCYLLADB-6423", raises=ReadFailedOnReplicaError)),
])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_quorum_read_survives_replica_error(manager: ScyllaClusterManager, query: str) -> None:
    """
    A QUORUM read with no spare replica must survive the error of one replica
    when a third live replica can still give the quorum.

    With speculative_retry = 'NONE', the coordinator sends a single partition
    read to two of the three replicas only. A range scan always does so. One
    replica fails every read of the table. The coordinator picks its second
    replica at random among the two others, so most of the reads reach the
    failing replica.
    """
    servers = await manager.servers_add(3, auto_rack_dc="dc1")
    cql, hosts = await manager.get_ready_cql(servers)
    coordinator, failing = hosts[0], servers[2]

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}") as ks:
        table = "t"
        await cql.run_async(f"CREATE TABLE {ks}.{table} (pk int PRIMARY KEY, v int) WITH speculative_retry = 'NONE'")
        insert = cql.prepare(f"INSERT INTO {ks}.{table} (pk, v) VALUES (?, ?)")
        insert.consistency_level = ConsistencyLevel.ALL
        await asyncio.gather(*(cql.run_async(insert, (k, k)) for k in range(50)))

        if query == "single_partition":
            read = cql.prepare(f"SELECT v FROM {ks}.{table} WHERE pk = ?")
            read.consistency_level = ConsistencyLevel.QUORUM
            reads = [(read, (k,)) for k in range(50)]
        else:
            read = SimpleStatement(f"SELECT pk, v FROM {ks}.{table}", consistency_level=ConsistencyLevel.QUORUM)
            reads = [(read, None)] * 10
        # Report every failure. The driver must not retry it elsewhere.
        read.retry_policy = FallthroughRetryPolicy()

        await manager.api.enable_injection(failing.ip_addr, "storage_proxy::handle_read", one_shot=False,
                                           parameters={"cf_name": table, "what": "throw"})
        try:
            results = await asyncio.gather(*(cql.run_async(stmt, params, host=coordinator) for stmt, params in reads),
                                           return_exceptions=True)
        finally:
            await manager.api.disable_injection(failing.ip_addr, "storage_proxy::handle_read")

        failures = [r for r in results if isinstance(r, Exception)]
        logger.info(f"{len(failures)} of {len(reads)} reads failed")
        if any(isinstance(f, ReadFailure) for f in failures):
            raise ReadFailedOnReplicaError(f"{len(failures)} of {len(reads)} reads failed, first: {failures[0]!r}")
        assert not failures, f"{len(failures)} of {len(reads)} reads failed, first: {failures[0]!r}"
        if query == "single_partition":
            assert [list(r)[0].v for r in results] == list(range(50))
        else:
            assert all(sorted((row.pk, row.v) for row in r) == [(k, k) for k in range(50)] for r in results)
