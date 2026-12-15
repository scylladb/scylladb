#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import time

import pytest
from cassandra import WriteFailure, WriteTimeout
from cassandra.query import ConsistencyLevel, SimpleStatement

from test.cluster.util import new_test_keyspace
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for_cql_and_get_hosts


def keyspace_opts(rf: int, tablets: bool) -> str:
    tablets_opts = "{'initial': 1}" if tablets else "{'enabled': false}"
    return (f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} "
            f"AND tablets = {tablets_opts}")


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_serial_read_in_reversed_order_finishes_unfinished_round(manager: ScyllaClusterManager):
    """A SERIAL read with reversed ORDER BY finishes another write's paxos round.

    The write is a conditional batch with a range delete, accepted by both
    replicas and learned by none. Running the round on the reversed schema
    dropped the range delete, and with CDC failed the read with a server error.
    The scenario runs on four tables of one cluster: tablets and vnodes keep the
    paxos state in different places, each with and without CDC.
    """
    servers = await manager.servers_add(2, cmdline=["--logger-log-level", "paxos=debug"], auto_rack_dc="dc1")
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    writer = await manager.get_cql_exclusive(servers[0])
    reader = await manager.get_cql_exclusive(servers[1])
    logs = [await manager.server_open_log(s.server_id) for s in servers]

    async with (new_test_keyspace(manager, keyspace_opts(2, True)) as ks_tablets,
                new_test_keyspace(manager, keyspace_opts(2, False)) as ks_vnodes):
        for table in [f"{ks_tablets}.t", f"{ks_tablets}.t_cdc", f"{ks_vnodes}.t", f"{ks_vnodes}.t_cdc"]:
            table_opts = " WITH cdc = {'enabled': true}" if table.endswith("_cdc") else ""
            await cql.run_async(f"CREATE TABLE {table} (pk int, ck int, v int, s int STATIC, PRIMARY KEY (pk, ck)){table_opts}")
            # CL=ALL: no paxos round on the key is still being learned when the injection is enabled.
            for ck in range(5):
                await cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, ck, v) VALUES (0, {ck}, {ck})",
                                                    consistency_level=ConsistencyLevel.ALL))

            # The write is accepted by both replicas, and its learn fails on both.
            marks = [await log.mark() for log in logs]
            for s in servers:
                await manager.api.enable_injection(s.ip_addr, "paxos_error_before_learn", one_shot=False)
            with pytest.raises((WriteFailure, WriteTimeout)):
                await writer.run_async(f"BEGIN BATCH UPDATE {table} SET s = 1 WHERE pk = 0 IF s = null; "
                                       f"DELETE FROM {table} WHERE pk = 0 AND ck >= 1 AND ck <= 3; APPLY BATCH")
            # The client gets the error after the first failed learn. Wait for the
            # other one too: a learn that arrives after the injection is disabled
            # succeeds, and the read then finds the write committed, not in progress.
            for log, mark in zip(logs, marks):
                await log.wait_for("injected_error_before_learn", from_mark=mark, timeout=60)
            for s in servers:
                await manager.api.disable_injection(s.ip_addr, "paxos_error_before_learn")

            # The reversed read through the other node finishes the round: the whole
            # batch is learned, range delete included.
            rows = await reader.run_async(SimpleStatement(f"SELECT ck, v, s FROM {table} WHERE pk = 0 ORDER BY ck DESC",
                                                          consistency_level=ConsistencyLevel.SERIAL))
            assert [(r.ck, r.v, r.s) for r in rows] == [(4, 4, 1), (0, 0, 1)], table
            rows = await reader.run_async(SimpleStatement(f"SELECT ck, v, s FROM {table} WHERE pk = 0",
                                                          consistency_level=ConsistencyLevel.SERIAL))
            assert [(r.ck, r.v, r.s) for r in rows] == [(0, 0, 1), (4, 4, 1)], table

            replays = sum([len(await log.grep("Finishing incomplete paxos round", from_mark=mark))
                           for log, mark in zip(logs, marks)])
            assert replays > 0, f"{table}: the read did not find the write in progress"
            conversions = sum([len(await log.grep("Stored mutation references outdated schema version", from_mark=mark))
                               for log, mark in zip(logs, marks)])
            assert conversions == 0, f"{table}: a replica converted a proposal to another schema"
