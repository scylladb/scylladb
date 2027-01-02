#
# Copyright (C) 2027-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for the part of continuous backup (point-in-time recovery) that saves
# the schemas of the tables, and when they were backed up, in the object storage.
# They check what happens when the group0 leader, which does this, changes. What is
# saved is checked by test/cqlpy/test_pitr_history.py.

import asyncio

from test.cluster.test_pitr_archive import PITR, TABLETS, add_server, backup_objects, sync
from test.cluster.util import move_group0_leader, new_test_keyspace, new_test_table
from test.pylib.object_storage import Storage
from test.pylib.scylla_cluster_manager import ScyllaClusterManager


def saved_objects(storage: Storage) -> dict[str, str]:
    """The names of the objects that describe tables, and when each was written"""
    return {o.key.split('/', 2)[2]: str(o.last_modified) for o in backup_objects(storage, '(schemas|tables)/')}


async def test_saved_history_after_leader_change(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that a new group0 leader continues from where the previous one
    stopped: it saves what wasn't saved yet, and doesn't write again what was.
    Check that it does this also while another node is down.
    """
    servers = [await add_server(manager, s3_storage)]
    config = {'object_storage_endpoints': [s3_storage.create_endpoint_conf()[0]]}
    servers += await manager.servers_add(2, config=config, property_file=[{'dc': 'dc1', 'rack': f'r{i}'} for i in [2, 3]])
    cql = manager.get_cql()

    async def save():
        # Only the leader does anything.
        await asyncio.gather(*(sync(manager, s) for s in await manager.running_servers()))

    async with new_test_keyspace(manager, TABLETS) as ks, \
            new_test_table(manager, ks, 'p int PRIMARY KEY', PITR) as table, new_test_table(manager, ks, 'p int PRIMARY KEY', PITR):
        await save()
        before = saved_objects(s3_storage)
        assert len(before) == 4
        leader = await move_group0_leader(manager, servers)
        await save()
        assert saved_objects(s3_storage) == before

        down = next(s for s in servers if s != leader)
        await manager.server_stop_gracefully(down.server_id)
        await cql.run_async(f'ALTER TABLE {table} ADD x int')
        await save()
        after = saved_objects(s3_storage)
        name = table.replace('.', '/')
        assert {k: v for k, v in after.items() if name not in k} == {k: v for k, v in before.items() if name not in k}
        # A new definition, and a new version instead of the old one.
        assert len([k for k in after if k.startswith(f'schemas/{name}/')]) == 2
        [old_version] = [k for k in before if k.startswith(f'tables/{name}/')]
        [new_version] = [k for k in after if k.startswith(f'tables/{name}/')]
        assert new_version > old_version
        await manager.server_start(down.server_id)
