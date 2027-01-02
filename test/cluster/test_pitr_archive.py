#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for the part of continuous backup (point-in-time recovery) that uploads
# the commitlog to the object storage. They check which objects are uploaded and
# when. What is in the objects is checked by the boost tests
# pitr_archive_builder_test and pitr_archive_test.

import asyncio
import contextlib
import datetime
import glob
import json
import os
import re
import time
import urllib.parse

import pytest
from cassandra import OperationTimedOut, WriteTimeout

from test.cluster.util import get_coordinator_host, new_test_keyspace, new_test_table
from test.pylib.object_storage import Storage
from test.pylib.rest_client import HTTPError, inject_error
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import wait_for

TABLETS = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 4}"
PITR = 'WITH continuous_backup_enabled = true'
PREFIX = 'cluster1'


class Forwarder:
    """Forwards TCP connections to the object storage server.

    The tests share this server, so a test that needs it to be unreachable stops
    its own forwarder instead.
    """
    def __init__(self, url: str):
        parsed = urllib.parse.urlparse(url)
        self.target = (parsed.hostname, parsed.port)
        self.host = '127.0.0.1'
        self.port = 0
        self.server = None
        self.writers = set()

    @property
    def url(self) -> str:
        return f'http://{self.host}:{self.port}'

    async def _pump(self, reader, writer):
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()

    async def _handle(self, reader, writer):
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(*self.target)
        except ConnectionError:
            writer.close()
            return
        self.writers |= {writer, upstream_writer}
        try:
            await asyncio.gather(self._pump(reader, upstream_writer), self._pump(upstream_reader, writer))
        finally:
            self.writers -= {writer, upstream_writer}

    async def start(self):
        self.server = await asyncio.start_server(self._handle, self.host, self.port)
        # Keep the same port the next time.
        self.port = self.server.sockets[0].getsockname()[1]

    async def stop(self):
        if self.server:
            self.server.close()
            for writer in list(self.writers):
                writer.transport.abort()
            self.server = None


@contextlib.asynccontextmanager
async def forwarder_to(storage: Storage):
    forwarder = Forwarder(storage.address)
    await forwarder.start()
    try:
        yield forwarder
    finally:
        await forwarder.stop()


async def add_server(manager: ScyllaClusterManager, storage: Storage, url: str | None = None, config: dict | None = None):
    """Adds a node, and sets continuous_backup_location to the test's bucket"""
    endpoint = storage.create_endpoint_conf()[0]
    if url:
        endpoint['name'] = url
    server = await manager.server_add(config={'object_storage_endpoints': [endpoint]} | (config or {}),
                                      property_file={'dc': 'dc1', 'rack': 'r1'})
    location = {'endpoint': endpoint['name'], 'bucket': storage.bucket_name, 'prefix': PREFIX}
    await manager.get_cql().run_async(f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location)}'")
    return server


def backup_objects(storage: Storage, prefix: str) -> list:
    """The objects in the directory of the cluster, or of several clusters, whose
    names begin there with this prefix. Sorted by name.
    """
    bucket = storage.get_resource().Bucket(storage.bucket_name)
    pattern = re.compile(f'{PREFIX}/[^/]+-[0-9T-]{{15}}Z-[0-9a-f]{{8}}/{prefix}')
    return sorted((o for o in bucket.objects.filter(Prefix=f'{PREFIX}/') if pattern.match(o.key)), key=lambda o: o.key)


def list_objects(storage: Storage, prefix: str) -> list[str]:
    """The names of these objects, inside the directory of the cluster"""
    return [o.key.split('/', 2)[2] for o in backup_objects(storage, prefix)]


def read_node_object(storage: Storage, host_id: str) -> dict:
    [o] = backup_objects(storage, f'nodes/{host_id}')
    return json.loads(o.get()['Body'].read())


async def sync(manager: ScyllaClusterManager, server) -> None:
    await manager.api.client.post('/storage_service/continuous_backup/sync', host=server.ip_addr)


async def metric(manager: ScyllaClusterManager, server, name: str) -> float:
    """The sum of a metric of the archiver over all the shards"""
    metrics = await manager.metrics.query(server.ip_addr, names=[f'scylla_pitr_{name}'])
    value = metrics.get(f'scylla_pitr_{name}')
    assert value is not None
    return value


async def is_active(manager: ScyllaClusterManager, server) -> bool:
    """Whether any shard has something to back up"""
    return await metric(manager, server, 'active') > 0


async def write(cql, table: str, keys, size: int = 100) -> None:
    stmt = cql.prepare(f'INSERT INTO {table} (p, v) VALUES (?, ?)')
    await asyncio.gather(*(cql.run_async(stmt, [k, os.urandom(size)]) for k in keys))


async def archive_files(manager: ScyllaClusterManager, server) -> list[str]:
    """The commitlog files that are kept only until they are uploaded"""
    workdir = await manager.server_get_workdir(server.server_id)
    return glob.glob(os.path.join(workdir, 'commitlog', 'archive', 'CommitLog-*'))


async def test_archive_objects(manager: ScyllaClusterManager, object_storage: Storage) -> None:
    """Check that the writes to a table with continuous backup are uploaded, those
    of all the shards together, and that writes to other tables aren't.
    """
    server = await add_server(manager, object_storage)
    host_id = await manager.get_host_id(server.server_id)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, TABLETS) as ks, \
            new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table, \
            new_test_table(manager, ks, 'p int PRIMARY KEY, v blob') as other:
        # Check that a write is uploaded although its table was just created.
        await write(cql, table, range(100))
        before = int(time.time() * 1000)
        await sync(manager, server)
        objects = list_objects(object_storage, 'commitlog/')
        assert len(objects) == 1
        number, min_timestamp, size = objects[0].removeprefix(f'commitlog/{host_id}/').split('_')
        assert before - 60_000 < int(number) < time.time() * 1000
        assert int(min_timestamp) < before * 1000
        assert int(size) > 100 * 100

        # Check that the node's object says where the node is, and until when its
        # writes were uploaded.
        node = read_node_object(object_storage, host_id)
        assert node['version'] == 1 and node['dc'] == 'dc1' and node['rack'] == 'r1' and node['shards'] == 2
        assert before <= node['archived_until_ms'] <= time.time() * 1000
        assert await is_active(manager, server)

        # Check that writes to a table without continuous backup upload nothing.
        await write(cql, other, range(100))
        await sync(manager, server)
        assert list_objects(object_storage, 'commitlog/') == objects

        # Check that new writes are uploaded to new objects.
        await write(cql, table, range(100))
        await sync(manager, server)
        new_objects = list_objects(object_storage, 'commitlog/')
        assert set(new_objects) > set(objects)

        # Check that after continuous backup is disabled, only the writes from
        # before that are uploaded.
        async def set_last_writes_delay(ms):
            await manager.api.enable_injection(server.ip_addr, 'pitr_last_writes_delay_ms', one_shot=False, parameters={'value': str(ms)})
        await set_last_writes_delay(3600 * 1000)
        await write(cql, table, range(100))
        await cql.run_async(f'ALTER TABLE {table} WITH continuous_backup_enabled = false')
        await sync(manager, server)
        last_objects = list_objects(object_storage, 'commitlog/')
        assert set(last_objects) > set(new_objects)
        # The node still waits for more writes from before that.
        await write(cql, table, range(100))
        await sync(manager, server)
        assert list_objects(object_storage, 'commitlog/') == last_objects
        assert await is_active(manager, server)
        # Now it doesn't wait any more.
        await manager.api.disable_injection(server.ip_addr, 'pitr_last_writes_delay_ms')
        await set_last_writes_delay(0)
        await sync(manager, server)
        await write(cql, table, range(100))
        await sync(manager, server)
        assert list_objects(object_storage, 'commitlog/') == last_objects
        assert not await is_active(manager, server)


async def test_archive_interval(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that writes are uploaded every continuous_backup_sealing_seconds,
    and that a change of the option takes effect at once.
    """
    server = await add_server(manager, s3_storage)
    cql = manager.get_cql()
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
    async with new_test_keyspace(manager, TABLETS) as ks, \
            new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
        await sync(manager, server)
        await write(cql, table, range(10))
        assert list_objects(s3_storage, 'commitlog/') == []
        await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 5')

        async def uploaded():
            return list_objects(s3_storage, 'commitlog/') or None
        await wait_for(uploaded, time.time() + 60)


async def test_wrong_location(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that sync reports that an upload failed, and that a wrong location
    can be fixed after continuous backup is disabled.
    """
    server = await add_server(manager, s3_storage)
    cql = manager.get_cql()
    location = {'endpoint': s3_storage.address, 'bucket': 'no-such-bucket', 'prefix': PREFIX}
    await cql.run_async(f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location)}'")
    async with new_test_keyspace(manager, TABLETS) as ks, \
            new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
        await write(cql, table, range(10))
        with pytest.raises(HTTPError, match='NoSuchBucket|bucket'):
            await sync(manager, server)
        await cql.run_async(f'ALTER TABLE {table} WITH continuous_backup_enabled = false')
        location['bucket'] = s3_storage.bucket_name
        # Check that there is a warning about what wasn't uploaded to the old
        # location.
        future = cql.execute_async(f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location)}'")
        await asyncio.to_thread(future.result)
        [warning] = future.warnings
        host_id = await manager.get_host_id(server.server_id)
        assert host_id in warning and 'did not upload to the old continuous_backup_location' in warning
        await cql.run_async(f'ALTER TABLE {table} WITH continuous_backup_enabled = true')
        await write(cql, table, range(10))
        await sync(manager, server)
        assert list_objects(s3_storage, 'commitlog/')


async def test_dropped_table(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that the last writes of a table that was dropped are uploaded, also
    if the first attempt fails, or if continuous_backup_location was removed and
    then set again.
    """
    server = await add_server(manager, s3_storage)
    cql = manager.get_cql()
    # Only the calls to sync() upload.
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
    location = {'endpoint': s3_storage.address, 'bucket': s3_storage.bucket_name, 'prefix': PREFIX}
    set_location = f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location)}'"
    wrong_location = f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location | {'bucket': 'no-such-bucket'})}'"
    # A wrong location makes the upload fail at once.
    await cql.run_async(wrong_location)
    async with new_test_keyspace(manager, TABLETS) as ks:
        async def write_and_drop_table():
            async with new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
                await write(cql, table, range(10))
            with pytest.raises(HTTPError, match='NoSuchBucket|bucket'):
                await sync(manager, server)

        # Check that the writes are uploaded when the location is right.
        await write_and_drop_table()
        # It can be changed because no table has continuous backup now.
        await cql.run_async(set_location)
        assert list_objects(s3_storage, 'commitlog/') == []
        await sync(manager, server)
        objects = list_objects(s3_storage, 'commitlog/')
        assert objects
        # Check that after that there is nothing more to archive.
        await sync(manager, server)
        assert not await is_active(manager, server)

        # Check that without a location, nothing waits to be uploaded.
        await cql.run_async(wrong_location)
        await write_and_drop_table()
        await cql.run_async('ALTER CLUSTER WITH continuous_backup_location = null')
        await sync(manager, server)
        assert not await is_active(manager, server)
        await cql.run_async(set_location)
        await sync(manager, server)
        assert len(list_objects(s3_storage, 'commitlog/')) > len(objects)


async def test_upload_while_table_is_dropped(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that the last writes of a table are uploaded also if an upload begins
    while the node is still applying the DROP TABLE, and the table was already
    removed from its memory.
    """
    servers = [await add_server(manager, s3_storage) for _ in range(2)]
    # The leader can't upload while it applies a command, because first it
    # uploads the changes of the schema.
    leader = await get_coordinator_host(manager)
    server = next(s for s in servers if s.server_id != leader.server_id)
    host_id = await manager.get_host_id(server.server_id)
    cql = manager.get_cql()
    # Only the calls to sync() upload.
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
    async with new_test_keyspace(manager, TABLETS) as ks:
        table = f'{ks}.t'
        await cql.run_async(f'CREATE TABLE {table} (p int PRIMARY KEY, v blob) {PITR}')
        # The first time, the node looks for all the tables that were dropped.
        await sync(manager, server)
        await write(cql, table, range(100))
        injection = 'group0_pause_before_topology_transition'
        async with inject_error(manager.api, server.ip_addr, injection):
            drop = cql.run_async(f'DROP TABLE {table}')
            await manager.api.wait_for_injection_enter(server.ip_addr, injection)
            await sync(manager, server)
            objects = list_objects(s3_storage, f'commitlog/{host_id}/')
            await manager.api.message_injection(server.ip_addr, injection)
            await drop
        assert objects


async def test_table_becomes_supported(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that when continuous_backup_enabled = true is set for a keyspace
    whose tables can't have continuous backup, because of durable_writes = false,
    the writes are uploaded after durable_writes becomes true.
    """
    server = await add_server(manager, s3_storage)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, TABLETS + ' AND durable_writes = false') as ks, \
            new_test_table(manager, ks, 'p int PRIMARY KEY, v blob') as table:
        await cql.run_async(f'ALTER KEYSPACE {ks} WITH continuous_backup_enabled = true')
        await write(cql, table, range(10))
        await sync(manager, server)
        assert list_objects(s3_storage, 'commitlog/') == []
        # Check that rounds continue, and that the commitlog is kept for them,
        # because nothing tells the archiver about the next change.
        assert await is_active(manager, server)
        await cql.run_async(f'ALTER KEYSPACE {ks} WITH durable_writes = true')
        await write(cql, table, range(10))
        await sync(manager, server)
        assert list_objects(s3_storage, 'commitlog/')


async def test_archive_after_restart(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that what is uploaded after a restart doesn't overlap what was
    already uploaded before it.
    """
    server = await add_server(manager, s3_storage)
    cql = manager.get_cql()
    # Only the calls to sync() upload.
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
    async with new_test_keyspace(manager, TABLETS) as ks, \
            new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
        await write(cql, table, range(10))
        await sync(manager, server)
        first, = list_objects(s3_storage, 'commitlog/')
        await write(cql, table, range(10))
        await manager.server_stop_gracefully(server.server_id)
        await manager.server_start(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        await sync(manager, server)
        await write(cql, table, [0])
        await sync(manager, server)
        objects = list_objects(s3_storage, 'commitlog/')
        assert len(objects) == 3 and objects[0] == first
        # The earliest write of each object is later than what was uploaded
        # before it.
        earliest = [int(o.split('_')[1]) for o in objects]
        assert earliest[0] < earliest[1] < earliest[2]


async def test_status(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that continuous_backup/status shows the state of all the live nodes,
    whichever node is asked, and the last error when an upload fails.
    """
    async def get_status(server) -> dict:
        return await manager.api.client.get_json('/storage_service/continuous_backup/status', host=server.ip_addr)

    def ms(iso: str) -> int:
        return int(datetime.datetime.fromisoformat(iso).timestamp() * 1000)

    servers = [await add_server(manager, s3_storage) for _ in range(2)]
    hosts = [await manager.get_host_id(s.server_id) for s in servers]
    cql = manager.get_cql()

    # Nothing is backed up yet.
    status = await get_status(servers[0])
    assert 'latest_restorable_time' not in status
    assert {n['host_id'] for n in status['nodes']} == set(hosts)
    for node in status['nodes']:
        assert not node['active'] and node['pending_bytes'] == 0
        assert 'archived_until' not in node and 'lag_seconds' not in node and 'last_error' not in node

    async with new_test_keyspace(manager, TABLETS) as ks:
        # The second node fails to upload, and the first one shows it. A missing
        # bucket makes the upload fail at once. When the object storage is
        # unreachable, the client retries for a long time.
        location = {'endpoint': s3_storage.address, 'bucket': s3_storage.bucket_name, 'prefix': PREFIX}
        wrong_location = location | {'bucket': 'no-such-bucket'}
        await cql.run_async(f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(wrong_location)}'")
        async with new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
            await write(cql, table, range(100))
            before = int(time.time() * 1000)
            with pytest.raises(HTTPError):
                await sync(manager, servers[1])

            async def find_pending() -> dict | None:
                node = {n['host_id']: n for n in (await get_status(servers[0]))['nodes']}[hosts[1]]
                return node if node['pending_bytes'] > 0 else None
            # Only what is already on the disk is counted, and the upload may have
            # failed before the writes were.
            node = await wait_for(find_pending, time.time() + 60)
            assert node['active']
            assert 'bucket' in node['last_error'].lower()
            assert before <= ms(node['last_error_time']) <= time.time() * 1000

        await cql.run_async(f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location)}'")
        async with new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
            await write(cql, table, range(100))
            before = int(time.time() * 1000)
            await asyncio.gather(*(sync(manager, s) for s in servers))
            for server in servers:
                status = await get_status(server)
                assert {n['host_id'] for n in status['nodes']} == set(hosts)
                for node in status['nodes']:
                    assert node['active']
                    assert before <= ms(node['archived_until']) <= time.time() * 1000
                    assert 0 <= node['lag_seconds'] <= time.time() - before / 1000
                    # The last error isn't forgotten, but it is older.
                    if node['host_id'] == hosts[1]:
                        assert ms(node['last_error_time']) < ms(node['archived_until'])
                # A write may arrive a few seconds after its timestamp.
                least = min(ms(n['archived_until']) for n in status['nodes'])
                # The directory of this cluster is added to the prefix, and the
                # backup is really there.
                assert status['location'] | {'prefix': PREFIX} == location
                assert backup_objects(s3_storage, 'commitlog/')[0].key.startswith(status['location']['prefix'] + '/commitlog/')
                assert least - 10_000 <= ms(status['latest_restorable_time']) < least

            # A node that is down isn't listed.
            await manager.server_stop_gracefully(servers[1].server_id)
            await manager.server_not_sees_other_server(servers[0].ip_addr, servers[1].ip_addr)
            assert [n['host_id'] for n in (await get_status(servers[0]))['nodes']] == [hosts[0]]
            await manager.server_start(servers[1].server_id)
            await manager.servers_see_each_other(servers)


# A small commitlog, so that a test can fill it. A node with two shards doesn't
# start with much less.
SMALL_COMMITLOG = {'commitlog_segment_size_in_mb': 1, 'commitlog_total_space_in_mb': 64}


async def test_storage_outage(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that when the object storage is unreachable, writes continue and the
    commitlog's files are kept, also if the node crashes, and that they are
    uploaded and deleted when it is reachable again.
    """
    async with forwarder_to(s3_storage) as forwarder:
        server = await add_server(manager, s3_storage, forwarder.url, SMALL_COMMITLOG)
        cql = manager.get_cql()
        async with new_test_keyspace(manager, TABLETS) as ks, \
                new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
            await write(cql, table, range(10))
            await sync(manager, server)
            before = list_objects(s3_storage, 'commitlog/')
            assert before

            await forwarder.stop()
            # More than the commitlog can hold.
            for i in range(12):
                await write(cql, table, range(i * 100, (i + 1) * 100), 80_000)
            await manager.api.keyspace_flush(server.ip_addr, ks)

            async def files_moved():
                return await archive_files(manager, server) or None
            await wait_for(files_moved, time.time() + 60)
            assert await metric(manager, server, 'archive_directory_bytes') > 0

            await manager.server_stop(server.server_id, convict=False)
            assert await archive_files(manager, server)
            await manager.server_start(server.server_id)
            cql, _ = await manager.get_ready_cql([server])
            assert await archive_files(manager, server)

            await forwarder.start()
            await sync(manager, server)
            assert await archive_files(manager, server) == []
            size = sum(o.size for o in backup_objects(s3_storage, 'commitlog/'))
            # The values are random, so they can't be compressed.
            assert size >= 1200 * 80_000


async def test_failed_move(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that when the commitlog can't move a segment that it doesn't need
    any more to the archive directory, the segment is still uploaded.
    """
    server = await add_server(manager, s3_storage, config={'commitlog_segment_size_in_mb': 1})
    cql = manager.get_cql()
    # The only round is the one that sync() starts.
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
    # A file where the archive directory should be makes the move fail.
    workdir = await manager.server_get_workdir(server.server_id)
    blocker = os.path.join(workdir, 'commitlog', 'archive')
    with open(blocker, 'x'):
        pass
    log = await manager.server_open_log(server.server_id)
    async with new_test_keyspace(manager, TABLETS) as ks, \
            new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
        await write(cql, table, range(100), 80_000)
        # The flush also disposes of the segments, and so reports the error.
        with pytest.raises(HTTPError, match='rename failed'):
            await manager.api.flush_all_keyspaces(server.ip_addr)
        await log.wait_for('Could not move segment .* to the archive directory')
        await asyncio.wait_for(sync(manager, server), 60)
        size = sum(o.size for o in backup_objects(s3_storage, 'commitlog/'))
        # The values are random, so they can't be compressed.
        assert size >= 100 * 80_000
        # The error isolated the node from its clients, so restart it before
        # the table is dropped.
        os.remove(blocker)
        await manager.server_stop_gracefully(server.server_id)
        await manager.server_start(server.server_id)
        await manager.get_ready_cql([server])


async def test_max_pending(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that during an outage of the object storage, writes stop when the
    files that wait for it reach continuous_backup_max_pending_mb, and continue
    when it is reachable again.
    """
    async with forwarder_to(s3_storage) as forwarder:
        server = await add_server(manager, s3_storage, forwarder.url, SMALL_COMMITLOG | {'write_request_timeout_in_ms': 2000})
        cql = manager.get_cql()
        await cql.run_async('ALTER CLUSTER WITH continuous_backup_max_pending_mb = 4')
        async with new_test_keyspace(manager, TABLETS) as ks, \
                new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
            await sync(manager, server)
            await forwarder.stop()
            with pytest.raises((WriteTimeout, OperationTimedOut)):
                for i in range(20):
                    await write(cql, table, range(i * 100, (i + 1) * 100), 80_000)
            limit = 4 << 20
            assert await metric(manager, server, 'archive_directory_max_bytes') == limit
            assert 0 < await metric(manager, server, 'archive_directory_bytes') <= limit

            await forwarder.start()
            await sync(manager, server)
            await write(cql, table, range(10))
            await sync(manager, server)
            assert await archive_files(manager, server) == []


@pytest.mark.parametrize('operation', ['drain', 'decommission'])
async def test_archive_after_drain(manager: ScyllaClusterManager, s3_storage: Storage, operation: str) -> None:
    """Check that after a node is drained, its last writes can still be
    uploaded as long as it runs, and that a decommission uploads them itself.
    """
    servers = [await add_server(manager, s3_storage)]
    if operation == 'decommission':
        servers.append(await add_server(manager, s3_storage))
    server = servers[-1]
    host_id = await manager.get_host_id(server.server_id)
    cql = manager.get_cql()
    await cql.run_async('ALTER CLUSTER WITH continuous_backup_sealing_seconds = 3600')
    async with new_test_keyspace(manager, TABLETS) as ks, \
            new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
        for s in servers:
            await sync(manager, s)
        await write(cql, table, range(100))
        assert list_objects(s3_storage, f'commitlog/{host_id}/') == []
        await manager.api.client.post(f'/storage_service/{operation}', host=server.ip_addr)
        if operation == 'drain':
            await sync(manager, server)
        assert list_objects(s3_storage, f'commitlog/{host_id}/')
        assert await archive_files(manager, server) == []
        # A drained node doesn't serve requests, so the table can't be dropped.
        await manager.server_stop_gracefully(server.server_id)
        if operation == 'drain':
            await manager.server_start(server.server_id)
            await manager.get_ready_cql([server])


async def test_decommission_when_upload_fails(manager: ScyllaClusterManager, s3_storage: Storage) -> None:
    """Check that a node can be decommissioned although its last writes can't be
    uploaded, and that a warning is logged.
    """
    servers = [await add_server(manager, s3_storage) for _ in range(2)]
    cql = manager.get_cql()
    # A missing bucket makes the upload fail at once. When the object storage is
    # unreachable, the client retries for a long time.
    location = {'endpoint': s3_storage.address, 'bucket': 'no-such-bucket', 'prefix': PREFIX}
    await cql.run_async(f"ALTER CLUSTER WITH continuous_backup_location = '{json.dumps(location)}'")
    async with new_test_keyspace(manager, TABLETS) as ks, \
            new_test_table(manager, ks, 'p int PRIMARY KEY, v blob', PITR) as table:
        await write(cql, table, range(100))
        log = await manager.server_open_log(servers[1].server_id)
        await manager.decommission_node(servers[1].server_id)
        assert await log.grep('The last writes of this node were not archived')
