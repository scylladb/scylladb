#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import time

from test.cluster.util import new_test_keyspace, new_test_table
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for


async def test_memory_pressure_with_in_memory_data_store(manager: ScyllaClusterManager):
    """Memory pressure starts a background flush, but in memory-only mode the
    tables can't be flushed. Reproduces SCYLLADB-7334."""
    config = {'enable_in_memory_data_store': True, 'unspooled_dirty_soft_limit': 0.01}
    server = await manager.server_add(config=config, cmdline=['--smp', '1'])
    cql = manager.get_cql()
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        async with new_test_table(manager, ks, "pk int PRIMARY KEY, v blob") as table:
            insert = cql.prepare(f"INSERT INTO {table} (pk, v) VALUES (?, ?)")
            # Reaches the soft limit, 1% of the memtables' memory, but not the limit where writes wait.
            for pk in range(10):
                await cql.run_async(insert, [pk, b'x' * 1024 * 1024])
            assert len(await cql.run_async(f"SELECT pk FROM {table}")) == 10

            # The tables which are still persisted are flushed, although their memtables are smaller.
            async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                                         "AND tablets = {'initial': 1} AND consistency = 'global'") as persisted_ks:
                async with new_test_table(manager, persisted_ks, "pk int PRIMARY KEY, v blob") as persisted:
                    await cql.run_async(f"INSERT INTO {persisted} (pk, v) VALUES (0, 0x00)")

                    async def flushed():
                        info = await manager.api.get_sstable_info(server.ip_addr, persisted_ks)
                        return any(t.get('sstables') for t in info) or None
                    await wait_for(flushed, time.time() + 60)
