#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import glob
import os
import time

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for_cql_and_get_hosts
from test.cluster.util import new_test_keyspace, reconnect_driver


async def restart(manager: ScyllaClusterManager, server):
    await manager.server_stop_gracefully(server.server_id)
    await manager.server_start(server.server_id)
    cql = await reconnect_driver(manager)
    await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)
    return cql


async def test_drop_quarantined_sstables_during_scrub(manager: ScyllaClusterManager):
    """
    Drop a table's quarantined sstables while a scrub is rewriting them. The drop
    must stop the scrub, and the dropped rows must stay dropped after a restart.

    Reproduces SCYLLADB-7353: the scrub kept running, and failed with
    "Unable to remove input SSTable" because its input was dropped under it.
    """
    cfg = {'maintenance_io_throughput_mb_per_sec': 1}
    cmdline = ['--smp', '1', '--logger-log-level', 'compaction=debug']
    server = await manager.server_add(cmdline=cmdline, config=cfg)
    cql = manager.get_cql()

    ks_opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}"
    async with new_test_keyspace(manager, ks_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v blob)")
        insert = cql.prepare(f"INSERT INTO {ks}.t (pk, v) VALUES (?, ?)")
        for first in range(0, 64, 8):
            await asyncio.gather(*[cql.run_async(insert, [k, os.urandom(256 * 1024)]) for k in range(first, first + 8)])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        await manager.server_stop_gracefully(server.server_id)
        workdir = await manager.server_get_workdir(server.server_id)
        [table_dir] = glob.glob(os.path.join(workdir, "data", ks, "t-*"))
        quarantine_dir = os.path.join(table_dir, "quarantine")
        os.makedirs(quarantine_dir, exist_ok=True)
        for f in glob.glob(os.path.join(table_dir, "*-big-*")):
            os.rename(f, os.path.join(quarantine_dir, os.path.basename(f)))
        await manager.server_start(server.server_id)
        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, [server], time.time() + 60)
        assert (await cql.run_async(f"SELECT count(*) FROM {ks}.t"))[0].count == 64

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        task_id = await manager.api.client.get_json(f"/tasks/compaction/keyspace_scrub/{ks}", host=server.ip_addr,
                                                    params={"scrub_mode": "ABORT", "quarantine_mode": "ONLY", "cf": "t"})
        await log.wait_for(r"Scrubbing in \S+ mode", from_mark=mark)
        await manager.api.client.post("/storage_service/drop_quarantined_sstables", host=server.ip_addr,
                                      params={"keyspace": ks, "tables": "t", "accept_data_resurrection_risk": "true"})
        await manager.api.wait_task(server.ip_addr, task_id)

        assert await log.grep(r"Scrub task .* was stopped due to: drop quarantined sstables", from_mark=mark)
        assert not await log.grep(r"Unable to remove input SSTable", from_mark=mark)
        assert (await cql.run_async(f"SELECT count(*) FROM {ks}.t"))[0].count == 0
        cql = await restart(manager, server)
        assert (await cql.run_async(f"SELECT count(*) FROM {ks}.t"))[0].count == 0
