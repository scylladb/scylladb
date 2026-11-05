#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for the object storage page cache of object-storage keyspaces: a
# keyspace created with STORAGE = {..., 'disk_cache': 'pages'} keeps all of its
# sstables on the object store, but caches byte ranges read from it on the
# node's disk.

import asyncio
import random
import time
import uuid

import pytest
from cassandra.protocol import ConfigurationException, InvalidRequest
from cassandra.query import SimpleStatement

from test.pylib.object_storage import format_tuples
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.util import new_test_keyspace
from test.pylib.tablets import get_tablet_replica
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts


def page_cache_config(object_storage):
    '''The configuration of a node with the page cache.'''
    config = {'object_storage_endpoints': object_storage.create_endpoint_conf()}
    return config


async def set_page_cache_option(manager, servers, name, value):
    '''Sets the cluster config option `name` of the page cache to `value`,
    and waits until the cache of every one of the given nodes follows it.'''
    logs = [await manager.server_open_log(server.server_id) for server in servers]
    marks = [await log.mark() for log in logs]
    await manager.get_cql().run_async(f'ALTER CLUSTER WITH {name} = {value}')
    for log, mark in zip(logs, marks):
        await log.wait_for(f"The object storage page cache's {name} is {value}", from_mark=mark, timeout=60)


async def record_hits_exactly(manager, servers):
    '''Makes the given nodes record every hit of a page. Otherwise, as by
    default, a page's hit is recorded only once in each pass of the hand which
    evicts pages: the pages whose hits were recorded in the pass are
    remembered in a Bloom filter, which by chance misjudges a few pages -
    which ones depends on the sstables' ids, which are random. So a test whose
    result depends on which pages were hit, which could otherwise fail by
    chance, records the hits exactly.'''
    await set_page_cache_option(manager, servers, 'object_storage_page_cache_max_remembered_hits', 0)


def storage_options(object_storage, **extra):
    return format_tuples(type=object_storage.type, endpoint=object_storage.address,
                         bucket=object_storage.bucket_name, **extra)


def keyspace_options(object_storage, tablets=True, initial_tablets=None, **extra):
    tablets_options = f"'enabled': {'true' if tablets else 'false'}"
    if initial_tablets:
        tablets_options += f", 'initial': {initial_tablets}"
    return (f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"
            f' AND tablets = {{{tablets_options}}}'
            f' AND STORAGE = {storage_options(object_storage, **extra)}')


# ALTER KEYSPACE options that change only the storage options.
def alter_options(object_storage, **extra):
    return f'WITH STORAGE = {storage_options(object_storage, **extra)}'


async def test_disk_cache_pages(manager: ScyllaClusterManager, object_storage):
    '''A keyspace can be created with 'disk_cache': 'pages'.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        # Check that DESCRIBE shows the option.
        expected_storage = (f"{{'type': '{object_storage.type}', 'bucket': '{object_storage.bucket_name}',"
                            f" 'disk_cache': 'pages', 'endpoint': '{object_storage.address}'}}")
        desc = cql.execute(f'DESCRIBE KEYSPACE {ks}').one().create_statement
        assert expected_storage in desc

        # Write data to an sstable on the object store.
        await cql.run_async(f'CREATE TABLE {ks}.test (p int PRIMARY KEY, v int)')
        await cql.run_async(f'INSERT INTO {ks}.test (p, v) VALUES (1, 2)')
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # Check that the option survives a restart, which reads it back from
        # the schema tables, and that the data can be read back.
        await manager.server_restart(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        desc = cql.execute(f'DESCRIBE KEYSPACE {ks}').one().create_statement
        assert expected_storage in desc
        assert list(cql.execute(f'SELECT p, v FROM {ks}.test')) == [(1, 2)]


async def test_disk_cache_none(manager: ScyllaClusterManager, s3_storage):
    ''''disk_cache': 'none' is the same as not giving the option.'''
    await manager.server_add(config={'object_storage_endpoints': s3_storage.create_endpoint_conf()})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='none')) as ks:
        # Check that DESCRIBE doesn't show the option.
        desc = cql.execute(f'DESCRIBE KEYSPACE {ks}').one().create_statement
        assert 'disk_cache' not in desc
        # Check that ALTER KEYSPACE may switch between the two forms, as
        # they are the same storage options.
        await cql.run_async(f'ALTER KEYSPACE {ks} {alter_options(s3_storage)}')
        none_options = alter_options(s3_storage, disk_cache='none')
        await cql.run_async(f'ALTER KEYSPACE {ks} {none_options}')


async def test_disk_cache_rejected(manager: ScyllaClusterManager, s3_storage):
    '''Invalid uses of the 'disk_cache' option are refused.'''
    await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()

    # Check that an unknown value 'nonsense' is refused.
    bad_value_options = keyspace_options(s3_storage, disk_cache='nonsense')
    with pytest.raises(InvalidRequest, match="Unknown disk_cache value 'nonsense'"):
        await cql.run_async(f'CREATE KEYSPACE ks_bad_value {bad_value_options}')

    # Check that 'pages' is refused in a keyspace without tablets.
    vnodes_options = keyspace_options(s3_storage, tablets=False, disk_cache='pages')
    with pytest.raises(ConfigurationException, match='only supported in keyspaces with tablets'):
        await cql.run_async(f'CREATE KEYSPACE ks_vnodes {vnodes_options}')

    # Check that the option is refused for local storage.
    with pytest.raises(InvalidRequest, match='Local storage does not accept any custom options'):
        await cql.run_async("CREATE KEYSPACE ks_local WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                            " AND STORAGE = {'type': 'LOCAL', 'disk_cache': 'pages'}")

    # Check that ALTER KEYSPACE cannot add a disk cache: it is chosen when
    # the keyspace is created.
    async with new_test_keyspace(manager, keyspace_options(s3_storage)) as ks:
        pages_options = alter_options(s3_storage, disk_cache='pages')
        with pytest.raises(InvalidRequest, match="changing 'disk_cache' from 'none' to 'pages' is not supported"):
            await cql.run_async(f'ALTER KEYSPACE {ks} {pages_options}')
    # Check that ALTER KEYSPACE cannot remove the disk cache either.
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        with pytest.raises(InvalidRequest, match="changing 'disk_cache' from 'pages' to 'none' is not supported"):
            await cql.run_async(f'ALTER KEYSPACE {ks} {alter_options(s3_storage)}')


async def read_requests(manager: ScyllaClusterManager, server, object_storage):
    '''The number of read requests that the server has sent to the object store.'''
    metrics = await manager.metrics.query(server.ip_addr)
    return metrics.get('scylla_object_storage_total_read_requests', {'type': object_storage.type.lower()}) or 0


async def page_cache_metric(manager: ScyllaClusterManager, server, name, labels={}):
    '''The value of the page cache's metric with the given name (after its
    prefix), summed over the shards of the server.'''
    metrics = await manager.metrics.query(server.ip_addr)
    return metrics.get(f'scylla_object_storage_page_cache_{name}', labels) or 0


PLAINTEXT_MARKER = 'plaintext-marker:Xq7Hz2Lw9Kp4Nr8Vt3'


def marker_in(pages):
    '''Whether any of the pages contains PLAINTEXT_MARKER.'''
    return any(PLAINTEXT_MARKER.encode() in page for page in pages)


async def execute_in_chunks(cql, statement, values):
    '''Executes the prepared statement with each list of values in values,
    up to 100 at a time: when many more are sent at once, a slow server - as
    in sanitize mode - may not read them as fast, so they fill the
    connection's socket buffer, and the driver fails the rest with
    ConnectionBusy.'''
    for i in range(0, len(values), 100):
        await asyncio.gather(*[cql.run_async(statement, v) for v in values[i:i + 100]])


async def create_table(manager: ScyllaClusterManager, server, ks, table_options='', rows=400):
    '''Creates the table ks.test with some data, flushed to sstables, and
    returns the data as a dict. The data does not compress well, so its
    sstables are larger than the sstable reader's 128 KiB read buffer, but
    with the default number of rows, the whole table fits in one page of
    query results.'''
    cql = manager.get_cql()
    await cql.run_async(f'CREATE TABLE {ks}.test (p int PRIMARY KEY, v text) {table_options}')
    insert = cql.prepare(f'INSERT INTO {ks}.test (p, v) VALUES (?, ?)')
    rand = random.Random(1)
    data = {p: rand.randbytes(500).hex() for p in range(rows)}
    # A value whose bytes can be looked for in the sstables, to check if they
    # hold it as plaintext.
    data[400] = PLAINTEXT_MARKER
    await execute_in_chunks(cql, insert, [[p, v] for p, v in data.items()])
    await manager.api.flush_keyspace(server.ip_addr, ks)
    return data


def scan(cql, ks):
    return {row.p: row.v for row in cql.execute(f'SELECT p, v FROM {ks}.test')}


def cached_pages(cql, host=None):
    '''The (sstable, component, offset) of each cached page - of the given
    node, or of the node which the driver chooses.'''
    return sorted((row.sstable, row.component, row.offset) for row in
                  cql.execute('SELECT sstable, component, offset FROM system_cache.pagecache', host=host))


def page_hits(cql):
    '''The time each cached page was last hit - or None, if it wasn't - by
    its (sstable, component, offset).'''
    return {(row.sstable, row.component, row.offset): row.last_hit for row in
            cql.execute('SELECT sstable, component, offset, last_hit FROM system_cache.pagecache_hits')}


def page_hits_with_shard(cql):
    '''The (shard, sstable, component, offset, last_hit) of each hit page.'''
    return sorted((row.shard, row.sstable, row.component, row.offset, row.last_hit) for row in
                  cql.execute('SELECT shard, sstable, component, offset, last_hit FROM system_cache.pagecache_hits'))


async def wait_for_hits_recorded(manager: ScyllaClusterManager, server):
    '''Waits until the server recorded the hits of the reads which completed:
    the cache records the hits of a read's pages in the background, but starts
    recording them before the read completes.'''
    async def recorded():
        return True if await page_cache_metric(manager, server, 'hit_writes_in_progress') == 0 else None
    await wait_for(recorded, time.time() + 60)


def cached_pages_with_shard(cql):
    '''The (shard, sstable, component, offset) of each cached page.'''
    return sorted((row.shard, row.sstable, row.component, row.offset) for row in
                  cql.execute('SELECT shard, sstable, component, offset FROM system_cache.pagecache'))


def cached_data_pages(cql):
    '''The (sstable, offset) of each cached page of a Data component.'''
    return [(row.sstable, row.offset) for row in
            cql.execute("SELECT sstable, offset FROM system_cache.pagecache WHERE component = 'Data' ALLOW FILTERING")]


async def test_scan_reads_each_sstable_in_one_request(manager: ScyllaClusterManager, object_storage):
    '''A scan which misses the page cache reads each sstable's Data from the
    object store in a single request, even though the sstable is
    larger than the sstable reader's read buffer.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)

        requests_before = await read_requests(manager, server, object_storage)
        assert scan(cql, ks) == data
        requests = await read_requests(manager, server, object_storage) - requests_before
        # Check that each sstable's Data was read in one request (whose pages
        # are now in the cache). The scan also reads each sstable's index, to
        # find where the tablet's token range starts: these sstables' indexes
        # are a single page, which this first read of it brings to the cache.
        sstables = {sstable for sstable, _ in cached_data_pages(cql)}
        assert len(sstables) >= 1
        index_requests = len(sstables)
        assert requests == len(sstables) + index_requests


async def test_scan_populates_cache(manager: ScyllaClusterManager, object_storage):
    '''A scan caches the pages it reads, so that a second scan, even after the
    in-memory caches are dropped, sends no request to the object store.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        assert cached_data_pages(cql)
        # Check that the cached Data holds the values as plaintext (a control
        # for test_encrypted_sstables, which checks the opposite).
        assert marker_in(row.page for row in cql.execute(
            "SELECT page FROM system_cache.pagecache WHERE component = 'Data' ALLOW FILTERING"))

        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, object_storage) == requests_before

        # Check that a paged scan - whose sstable readers, with their cursors
        # of the cache, are saved between pages - reads everything from the
        # cache, even when the cache's table is flushed and compacted between
        # pages, which replaces the sstables that the cursors read.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        rs = cql.execute(SimpleStatement(f'SELECT p, v FROM {ks}.test', fetch_size=50))
        paged = {row.p: row.v for row in rs.current_rows}
        pages = 1
        while rs.has_more_pages:
            await manager.api.keyspace_compaction(server.ip_addr, 'system_cache', 'pagecache')
            rs.fetch_next_page()
            paged.update({row.p: row.v for row in rs.current_rows})
            pages += 1
        assert pages > 1
        assert paged == data
        assert await read_requests(manager, server, object_storage) == requests_before


async def test_scan_populates_cache_uncompressed(manager: ScyllaClusterManager, s3_storage):
    '''Like test_scan_populates_cache, for a table without compression, whose
    Data component is cached in fixed-size pages rather than in compressed
    chunks. A point read before the scan caches pages in the middle of the
    table's sstable, which the scan's request returns again - but they aren't
    cached, or counted, again.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, initial_tablets=1, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks, "WITH compression = {'sstable_compression': ''}")
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        # Check that the cache counts each of its pages once.
        cached_bytes = sum(row.size for row in cql.execute('SELECT size FROM system_cache.pagecache_hits'))
        assert await page_cache_metric(manager, server, 'bytes') == cached_bytes
        # Check that the pages are of the fixed size, 4 KiB, apart from the
        # last page of each sstable.
        offsets = [offset for _, offset in cached_data_pages(cql)]
        assert offsets and all(offset % 4096 == 0 for offset in offsets)

        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, s3_storage) == requests_before


async def test_point_read_populates_cache(manager: ScyllaClusterManager, s3_storage):
    '''A point read caches the pages it reads - only some of the pages of the
    sstable - so that reading the same row again sends no request to the
    object store.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)

        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        point_read_pages = len(cached_data_pages(cql))
        assert point_read_pages > 0

        # Check that the same point read again, even after the in-memory
        # caches are dropped, reads both the index and the Data from the
        # cache, and sends no request to the object store.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        assert await read_requests(manager, server, s3_storage) == requests_before

        # Check that a scan, which reads all the pages, caches more.
        assert scan(cql, ks) == data
        assert len(cached_data_pages(cql)) > point_read_pages


async def test_cache_survives_restart(manager: ScyllaClusterManager, s3_storage):
    '''The cached pages survive a restart of the node: a scan after the restart
    sends no request to the object store.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        await manager.server_restart(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        # Check that the node logs the count of its cache's bytes, which it
        # makes in the background when it starts.
        await log.wait_for(r'Counted \d+ bytes in \d+ pages of the object storage page cache, in [\d.]+ seconds',
                           from_mark=mark, timeout=60)
        requests_before = await read_requests(manager, server, s3_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, s3_storage) == requests_before


async def test_restart_evicts_orphan_pages(manager: ScyllaClusterManager, s3_storage):
    '''On startup, the pages of sstables which no longer exist - orphans,
    which a crash for example could leave behind - are evicted from the page
    cache, while the pages of the existing sstables stay. The test adds
    orphan pages to the cache table directly: of an sstable which doesn't
    exist, and of a shard which doesn't exist.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        pages = cached_pages(cql)
        assert pages

        orphan = uuid.uuid4()
        insert = cql.prepare('INSERT INTO system_cache.pagecache (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)')
        cql.execute(insert, [0, orphan, 'Data', 0, b'orphan'])
        cql.execute(insert, [1000, pages[0][0], 'Data', 0, b'orphan'])
        assert len(cached_pages(cql)) == len(pages) + 2
        # Add also an orphan hit, of an sstable which doesn't exist. The pages
        # which the scan cached have rows in the hits table, without hits.
        cql.execute('INSERT INTO system_cache.pagecache_hits (shard, sstable, component, offset, last_hit) '
                    'VALUES (0, %s, %s, 0, toTimestamp(now()))', [orphan, 'Data'])
        assert page_hits(cql)

        await manager.server_restart(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        assert cached_pages(cql) == pages
        assert page_hits(cql) == {page: None for page in pages}
        assert scan(cql, ks) == data


async def test_no_cache_without_disk_cache_option(manager: ScyllaClusterManager, s3_storage):
    '''Reads of a keyspace without the 'disk_cache' option do not use the
    page cache, even though the cache is enabled.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage)) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        assert cached_data_pages(cql) == []


async def test_me_format(manager: ScyllaClusterManager, s3_storage):
    '''Repeated point reads and scans send no request to the object store, also
    for sstables of the older "me" format, whose index is the Index component
    rather than Partitions and Rows, and is read in different ways.'''
    server = await manager.server_add(config=page_cache_config(s3_storage) | {'sstable_format': 'me'})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]

        # Check that the same point read again sends no request.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        assert await read_requests(manager, server, s3_storage) == requests_before

        # Check that after a scan, a second scan sends no request.
        assert scan(cql, ks) == data
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, s3_storage) == requests_before


def encryption_config(tmp_path):
    '''Configuration which encrypts all user tables (encryption at rest).'''
    keys = tmp_path / 'system_keys'
    keys.mkdir()
    return {'system_key_directory': str(keys),
            'user_info_encryption': {'enabled': True, 'key_provider': 'LocalFileSystemKeyProviderFactory'}}


def object_bytes(object_storage, sstable, component):
    '''The content of an sstable component's object in the object store.'''
    obj = object_storage.get_resource().Object(object_storage.bucket_name, f'sstables/{sstable}/{component}.db')
    return obj.get()['Body'].read()


@pytest.mark.parametrize('compression', ['compressed', 'uncompressed'])
async def test_encrypted_sstables(manager: ScyllaClusterManager, s3_storage, tmp_path, compression):
    '''Encrypted sstables are read correctly through the page cache, which
    holds their Data and index exactly as stored in the object store, i.e.,
    encrypted - and needs no more requests to the object store than for
    sstables which are not encrypted. The Data of a compressed table is
    compressed before it is encrypted, so its compressed chunks are not
    aligned to the encryption's blocks.'''
    server = await manager.server_add(config=page_cache_config(s3_storage) | encryption_config(tmp_path))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        table_options = "WITH compression = {'sstable_compression': ''}" if compression == 'uncompressed' else ''
        data = await create_table(manager, server, ks, table_options)

        # Check that a scan which misses the cache returns the right data, and
        # reads each sstable's Data in a single request, and its index once,
        # as for sstables which are not encrypted.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert scan(cql, ks) == data
        requests = await read_requests(manager, server, s3_storage) - requests_before
        sstables = {sstable for sstable, _ in cached_data_pages(cql)}
        assert len(sstables) >= 1
        assert requests == 2 * len(sstables)

        # Check that a second scan, and point reads, are served from the cache.
        for read in [lambda: scan(cql, ks) == data,
                     lambda: cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]]:
            await manager.api.drop_sstable_caches(server.ip_addr)
            requests_before = await read_requests(manager, server, s3_storage)
            assert read()
            assert await read_requests(manager, server, s3_storage) == requests_before

        # Check that the cached pages, of both the Data and the index, are
        # exactly the bytes stored in the object store, i.e., encrypted.
        pages = list(cql.execute("SELECT sstable, component, offset, page FROM system_cache.pagecache"))
        assert {page.component for page in pages} >= {'Data', 'Partitions'}
        for page in pages:
            stored = object_bytes(s3_storage, page.sstable, page.component)
            assert page.page == stored[page.offset:page.offset + len(page.page)]
        # Check that the sstables are indeed encrypted: unlike in an sstable
        # which is not encrypted (see test_scan_populates_cache), neither the
        # stored Data nor the cache holds the values as plaintext.
        assert not marker_in(object_bytes(s3_storage, sstable, 'Data') for sstable in sstables)
        assert not marker_in(page.page for page in pages)


@pytest.mark.parametrize('encryption', ['plain', 'encrypted'])
async def test_large_compression_chunks(manager: ScyllaClusterManager, s3_storage, tmp_path, encryption):
    '''With compression chunks larger than the default 4 KiB (here 64 KiB),
    the pages of an sstable's Data - its compressed chunks - are larger, and
    of varying sizes. For an encrypted sstable the pages are still the
    encryption's 4 KiB blocks, which the chunks straddle. Either way, repeated
    reads are served from the cache, which holds exactly the bytes stored in
    the object store.'''
    config = page_cache_config(s3_storage)
    if encryption == 'encrypted':
        config |= encryption_config(tmp_path)
    server = await manager.server_add(config=config)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks,
                                  "WITH compression = {'sstable_compression': 'LZ4Compressor', 'chunk_length_in_kb': 64}")
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data

        # Check the sizes of the cached Data pages: the compressed 64 KiB
        # chunks, larger than 4 KiB - or, if encrypted, 4 KiB blocks.
        sizes = [len(row.page) for row in cql.execute(
            "SELECT page FROM system_cache.pagecache WHERE component = 'Data' ALLOW FILTERING")]
        if encryption == 'encrypted':
            assert max(sizes) == 4096
        else:
            assert max(sizes) > 4096

        # Check that the scan cached each sstable's Data whole, in pages which
        # follow each other.
        if encryption == 'plain':
            data_pages = {}
            for row in cql.execute("SELECT sstable, offset, page FROM system_cache.pagecache WHERE component = 'Data' ALLOW FILTERING"):
                data_pages.setdefault(row.sstable, []).append((row.offset, len(row.page)))
            for sstable, pages in data_pages.items():
                pages.sort()
                assert pages[0][0] == 0
                for (offset, size), (next_offset, _) in zip(pages, pages[1:]):
                    assert offset + size == next_offset
                assert pages[-1][0] + pages[-1][1] == len(object_bytes(s3_storage, sstable, 'Data'))

        # Check that a second scan, and point reads, are served from the cache.
        for read in [lambda: scan(cql, ks) == data,
                     lambda: cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]]:
            await manager.api.drop_sstable_caches(server.ip_addr)
            requests_before = await read_requests(manager, server, s3_storage)
            assert read()
            assert await read_requests(manager, server, s3_storage) == requests_before

        # Check that the cached pages are exactly the bytes stored in the
        # object store.
        for page in cql.execute("SELECT sstable, component, offset, page FROM system_cache.pagecache"):
            stored = object_bytes(s3_storage, page.sstable, page.component)
            assert page.page == stored[page.offset:page.offset + len(page.page)]


@pytest.mark.parametrize('encryption', ['plain', 'encrypted'])
async def test_point_read_then_scan(manager: ScyllaClusterManager, s3_storage, tmp_path, encryption):
    '''A point read which misses the cache needs one request for the sstable's
    index and one for its Data, and repeating it needs none. A following scan
    needs one request for each sstable's Data - even for the sstable whose
    pages the point read cached in its middle - and one for each sstable's
    index which is not yet cached. An encrypted sstable, whose pages are the
    encryption's 4 KiB blocks rather than its compressed chunks, needs exactly
    the same requests.'''
    config = page_cache_config(s3_storage)
    if encryption == 'encrypted':
        config |= encryption_config(tmp_path)
    server = await manager.server_add(config=config)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)

        # Check the requests of a point read which misses the cache, and of
        # the same point read again.
        for expected_requests in [2, 0]:
            await manager.api.drop_sstable_caches(server.ip_addr)
            requests_before = await read_requests(manager, server, s3_storage)
            assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
            assert await read_requests(manager, server, s3_storage) - requests_before == expected_requests

        # Check the requests of a scan, after the point read cached some of
        # the pages of one of the sstables, including its index.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert scan(cql, ks) == data
        requests = await read_requests(manager, server, s3_storage) - requests_before
        sstables = {sstable for sstable, _ in cached_data_pages(cql)}
        assert requests == len(sstables) + (len(sstables) - 1)


async def test_bypass_cache(manager: ScyllaClusterManager, s3_storage):
    '''A read with BYPASS CACHE doesn't populate the page cache - neither with
    the Data nor with the index - but does read the pages which are already
    cached - both for a scan and for a point read.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        # The table's sstables, and so its cached pages, must stay as they are
        # when the flush below adds another sstable.
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)

        # Check that a scan with BYPASS CACHE caches nothing.
        assert {row.p: row.v for row in cql.execute(f'SELECT p, v FROM {ks}.test BYPASS CACHE')} == data
        assert cached_pages(cql) == []

        # A scan without BYPASS CACHE caches all of the Data, and the index.
        # Check that a scan with BYPASS CACHE then reads everything from the
        # cache, and sends no request to the object store.
        assert scan(cql, ks) == data
        pages = cached_pages(cql)
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert {row.p: row.v for row in cql.execute(f'SELECT p, v FROM {ks}.test BYPASS CACHE')} == data
        assert await read_requests(manager, server, s3_storage) == requests_before
        assert cached_pages(cql) == pages

        # Check the same for a point read with BYPASS CACHE.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17 BYPASS CACHE').one().v == data[17]
        assert await read_requests(manager, server, s3_storage) == requests_before

        # Check that a point read with BYPASS CACHE of a partition whose
        # pages are not cached caches nothing either.
        await cql.run_async(f"INSERT INTO {ks}.test (p, v) VALUES (1000, 'new')")
        await manager.api.flush_keyspace(server.ip_addr, ks)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 1000 BYPASS CACHE').one().v == 'new'
        assert cached_pages(cql) == pages


async def test_scan_then_point_reads(manager: ScyllaClusterManager, s3_storage):
    '''After a scan cached the whole table, a point read of each of its
    partitions sends no request to the object store: the pages which the
    scan cached are the same pages which the point reads look for.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data

        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        select = cql.prepare(f'SELECT v FROM {ks}.test WHERE p = ?')
        for p, v in data.items():
            assert cql.execute(select, [p]).one().v == v
        assert await read_requests(manager, server, s3_storage) == requests_before


async def create_wide_partition(manager: ScyllaClusterManager, server, ks, rows=400):
    '''Creates the table ks.test with a single wide partition, p = 0, flushed
    to sstables, and returns its rows as a list of (c, v). Each row has 1000
    bytes of value, which doesn't compress well. With the default number of
    rows, the partition is larger than the sstable reader's 128 KiB read
    buffer, and has a promoted index, so that reading one row looks it up in
    the Rows component.'''
    cql = manager.get_cql()
    await cql.run_async(f'CREATE TABLE {ks}.test (p int, c int, v text, PRIMARY KEY (p, c))')
    insert = cql.prepare(f'INSERT INTO {ks}.test (p, c, v) VALUES (0, ?, ?)')
    rand = random.Random(1)
    rows = [(c, rand.randbytes(500).hex()) for c in range(rows)]
    await execute_in_chunks(cql, insert, [[c, v] for c, v in rows])
    await manager.api.flush_keyspace(server.ip_addr, ks)
    return rows


def read_partition(cql, ks):
    return [(row.c, row.v) for row in cql.execute(f'SELECT c, v FROM {ks}.test WHERE p = 0')]


def read_rows(cql, ks, rows):
    '''Reads each of the given rows of the wide partition separately, and
    checks its value.'''
    select = cql.prepare(f'SELECT v FROM {ks}.test WHERE p = 0 AND c = ?')
    for c, v in rows:
        assert cql.execute(select, [c]).one().v == v


async def test_wide_partition_read_then_row_reads(manager: ScyllaClusterManager, s3_storage):
    '''A read of a whole wide partition reads its Data in a single request,
    and caches it in many pages. Reading each of its rows separately then
    finds everything it needs in the cache.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        rows = await create_wide_partition(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert read_partition(cql, ks) == rows
        # Check that the read needed one request for the partition's Data, and
        # one for each of the index components, Partitions and Rows (each of
        # them a single page, in this small sstable).
        assert await read_requests(manager, server, s3_storage) - requests_before == 3
        assert len(cached_data_pages(cql)) > 1

        # Check that reading each row separately sends no request.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        read_rows(cql, ks, rows)
        assert await read_requests(manager, server, s3_storage) == requests_before


async def test_wide_partition_row_reads_then_read(manager: ScyllaClusterManager, s3_storage):
    '''Reading each row of a wide partition separately caches the pages
    which reading the whole partition needs: it then sends no request to
    the object store.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        rows = await create_wide_partition(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        read_rows(cql, ks, rows)

        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert read_partition(cql, ks) == rows
        assert await read_requests(manager, server, s3_storage) == requests_before


async def test_wide_partition_some_row_reads_then_read(manager: ScyllaClusterManager, s3_storage):
    '''Reading a whole wide partition, after only some of its rows were read
    - and cached - returns all its rows correctly, and caches the rest of the
    partition, so reading it again sends no request to the object store.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        rows = await create_wide_partition(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        read_rows(cql, ks, [rows[0], rows[200]])

        await manager.api.drop_sstable_caches(server.ip_addr)
        assert read_partition(cql, ks) == rows

        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert read_partition(cql, ks) == rows
        assert await read_requests(manager, server, s3_storage) == requests_before


async def test_wide_partition_rows_far_apart(manager: ScyllaClusterManager, s3_storage):
    '''A read of two rows far apart in a wide partition which isn't cached
    doesn't download - or cache - the megabytes of the partition between
    them. The reader reads the first row, and then skips to the second, and
    a skip that long closes the request to the object store rather than read
    through the pages it skips.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        # About 3 MB of rows.
        rows = await create_wide_partition(manager, server, ks, rows=3000)
        await manager.api.drop_sstable_caches(server.ip_addr)
        result = cql.execute(f'SELECT c, v FROM {ks}.test WHERE p = 0 AND c IN (0, 2999)')
        assert [(row.c, row.v) for row in result] == [rows[0], rows[-1]]
        # Check that the read cached only a few pages of the partition's Data
        # (each page is a compressed chunk, of at most 4 KiB), not the
        # hundreds of pages between the rows.
        assert 0 < len(cached_data_pages(cql)) <= 32


async def test_reversed_read(manager: ScyllaClusterManager, s3_storage):
    '''A reversed read of a partition, which reads the Data in a different
    way than a forward read, also reads it through the page cache, which it
    populates - unless it is a read with BYPASS CACHE.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        reversed_data = list(reversed(await create_wide_partition(manager, server, ks)))

        def reversed_read(options=''):
            return [(row.c, row.v) for row in cql.execute(f'SELECT c, v FROM {ks}.test WHERE p = 0 ORDER BY c DESC {options}')]

        # Check that a reversed read with BYPASS CACHE caches nothing.
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert reversed_read('BYPASS CACHE') == reversed_data
        assert cached_pages(cql) == []

        # Check that a reversed read caches the Data, so that repeating it
        # sends no request to the object store.
        assert reversed_read() == reversed_data
        assert cached_data_pages(cql)
        pages = cached_pages(cql)
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert reversed_read() == reversed_data
        assert await read_requests(manager, server, s3_storage) == requests_before

        # Check that a reversed read with BYPASS CACHE reads the cached Data
        # too, and changes nothing in the cache.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert reversed_read('BYPASS CACHE') == reversed_data
        assert await read_requests(manager, server, s3_storage) == requests_before
        assert cached_pages(cql) == pages


async def test_compaction_does_not_populate_cache(manager: ScyllaClusterManager, s3_storage):
    '''Compaction, which reads whole sstables once, reads them from the object
    store without populating the page cache. The sstable it writes - with the
    rows which a later sstable overwrote or deleted merged correctly - is
    cached when the user reads it.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        # Write a second sstable, overwriting some of the rows, and deleting
        # others.
        update = cql.prepare(f'UPDATE {ks}.test SET v = ? WHERE p = ?')
        for p in range(0, 400, 10):
            data[p] = f'updated {p}'
            await cql.run_async(update, [data[p], p])
        delete = cql.prepare(f'DELETE FROM {ks}.test WHERE p = ?')
        for p in range(5, 400, 10):
            del data[p]
            await cql.run_async(delete, [p])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        misses_before = await page_cache_metric(manager, server, 'misses', {'reads': 'populating'})
        await manager.api.keyspace_compaction(server.ip_addr, ks)
        assert await read_requests(manager, server, s3_storage) > requests_before
        assert cached_pages(cql) == []
        # Check that the compaction's reads weren't populating reads, which
        # could cache pages of the input sstables - and evict them with
        # these sstables, so that the check above wouldn't notice.
        assert await page_cache_metric(manager, server, 'misses', {'reads': 'populating'}) == misses_before

        assert scan(cql, ks) == data
        assert cached_data_pages(cql)


async def test_compaction_reads_cache(manager: ScyllaClusterManager, s3_storage):
    '''Compaction, although it doesn't populate the page cache, reads the
    pages which are already cached: compacting sstables which a scan cached
    needs fewer requests to the object store than compacting the same
    sstables when they are not cached.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()

    async def compaction_requests(scan_first):
        async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
            data = await create_table(manager, server, ks)
            # Automatic compaction mustn't replace the sstables which the
            # scan cached before the compaction which the test measures.
            await manager.api.disable_autocompaction(server.ip_addr, ks)
            # Write a second sstable, overwriting some of the rows.
            update = cql.prepare(f'UPDATE {ks}.test SET v = ? WHERE p = ?')
            for p in range(0, 400, 10):
                data[p] = f'updated {p}'
                await cql.run_async(update, [data[p], p])
            await manager.api.flush_keyspace(server.ip_addr, ks)
            await manager.api.drop_sstable_caches(server.ip_addr)
            if scan_first:
                assert scan(cql, ks) == data
            # Count only the requests of reads through the cache: deleting
            # the compacted sstables lists their objects' references (a GET),
            # maybe after the compaction completes.
            requests_before = await page_cache_metric(manager, server, 'object_reads')
            await manager.api.keyspace_compaction(server.ip_addr, ks)
            requests = await page_cache_metric(manager, server, 'object_reads') - requests_before
            assert scan(cql, ks) == data
            return requests

    # Compaction also reads the sstables which it wrote itself (when it
    # compacts in several rounds), which aren't cached, so it may send some
    # requests even when its input is cached. Check that it sends fewer.
    uncached_requests = await compaction_requests(scan_first=False)
    cached_requests = await compaction_requests(scan_first=True)
    assert cached_requests < uncached_requests


async def test_opening_sstables_does_not_populate_cache(manager: ScyllaClusterManager, s3_storage):
    '''Opening an sstable, which reads the footer of its Partitions component,
    doesn't populate the page cache: after a restart, which opens all the
    sstables again, nothing is cached.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        assert cached_pages(cql) == []

        await manager.server_restart(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        assert cached_pages(cql) == []
        assert scan(cql, ks) == data


async def test_generating_summary_does_not_populate_cache(manager: ScyllaClusterManager, s3_storage):
    '''Opening an sstable of the "me" format whose Summary component is
    missing generates the Summary, by reading the whole Index component -
    which, like the rest of opening an sstable, doesn't populate the page
    cache.'''
    server = await manager.server_add(config=page_cache_config(s3_storage) | {'sstable_format': 'me'})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        assert cached_pages(cql) == []
        bucket = s3_storage.get_resource().Bucket(s3_storage.bucket_name)
        summaries = [obj for obj in bucket.objects.all() if obj.key.endswith('Summary.db')]
        assert summaries

        await manager.server_stop_gracefully(server.server_id)
        for obj in summaries:
            obj.delete()
        await manager.server_start(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        assert cached_pages(cql) == []
        assert scan(cql, ks) == data


def cached_sstables(cql):
    '''The sstables which have cached pages.'''
    return {sstable for sstable, _, _ in cached_pages(cql)}


async def wait_for_eviction(cql, sstables):
    '''Waits until none of the given sstables has cached pages, or hits. An
    sstable is deleted - and its pages evicted - only after its last user is
    done with it, which may happen some time after the operation which
    deleted it.'''
    async def evicted():
        hit_sstables = {sstable for sstable, _, _ in page_hits(cql)}
        return True if not (cached_sstables(cql) | hit_sstables) & sstables else None
    await wait_for(evicted, time.time() + 60)


async def test_compaction_evicts_compacted_sstables(manager: ScyllaClusterManager, s3_storage):
    '''The cached pages of the sstables which compaction replaces, and
    deletes, are evicted from the page cache.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        # The test checks which sstables are cached before compaction, so
        # automatic compaction mustn't replace them earlier.
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        update = cql.prepare(f'UPDATE {ks}.test SET v = ? WHERE p = ?')
        for p in range(0, 400, 10):
            data[p] = f'updated {p}'
            await cql.run_async(update, [data[p], p])
        await manager.api.flush_keyspace(server.ip_addr, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        compacted = cached_sstables(cql)
        assert compacted
        # Scan again, to record the hits of the cached pages.
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        assert {sstable for sstable, _, _ in page_hits(cql)} == compacted

        await manager.api.keyspace_compaction(server.ip_addr, ks)
        await wait_for_eviction(cql, compacted)
        assert scan(cql, ks) == data


async def write_two_sstables(manager: ScyllaClusterManager, server, ks, table_options=''):
    '''Creates the table ks.test with two sstables - the second overwriting
    some of the rows of the first - which automatic compaction doesn't
    replace, and returns the data.'''
    data = await create_table(manager, server, ks, table_options)
    await manager.api.disable_autocompaction(server.ip_addr, ks)
    cql = manager.get_cql()
    update = cql.prepare(f'UPDATE {ks}.test SET v = ? WHERE p = ?')
    for p in range(0, 400, 10):
        data[p] = f'updated {p}'
        await cql.run_async(update, [data[p], p])
    await manager.api.flush_keyspace(server.ip_addr, ks)
    return data


async def test_compaction_keeps_cached_data(manager: ScyllaClusterManager, s3_storage):
    '''When compaction rewrites sstables whose data was cached, it copies to
    the cache the pages of the sstable it writes which hold that data, so the
    data stays cached after the compacted sstables, and their pages, are
    deleted - and only that data: compaction copies only a few pages. The
    copied pages have the last hit of the pages which they were copied from.'''
    # The test checks the hits of the Data pages, so they are recorded exactly
    # (see record_hits_exactly()).
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    await record_hits_exactly(manager, [server])
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await write_two_sstables(manager, server, ks)
        # Read a row twice: the first read caches its pages, and the second
        # records their hits.
        for _ in range(2):
            await manager.api.drop_sstable_caches(server.ip_addr)
            assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        await wait_for_hits_recorded(manager, server)
        hits = page_hits(cql)
        latest_data_hit = max(hit for (_, component, _), hit in hits.items() if component == 'Data' and hit)
        compacted = cached_sstables(cql)

        copies_before = await page_cache_metric(manager, server, 'compaction_copies')
        await manager.api.keyspace_compaction(server.ip_addr, ks)
        await wait_for_eviction(cql, compacted)
        copied_data_pages = cached_data_pages(cql)
        # Check that compaction copied some Data pages - those which hold the
        # row which was cached - but only a few of the sstable's pages.
        assert 0 < len(copied_data_pages) <= 4
        assert await page_cache_metric(manager, server, 'compaction_copies') - copies_before >= len(copied_data_pages)
        # Check that the latest hit of the compacted Data pages is now the
        # latest hit of the copied pages.
        hits = page_hits(cql)
        assert max(hit for (_, component, _), hit in hits.items() if component == 'Data' and hit) == latest_data_hit
        # Check that reading the row again reads its data from the cache, so
        # it caches no other Data page.
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        assert sorted(cached_data_pages(cql)) == sorted(copied_data_pages)
        assert scan(cql, ks) == data


@pytest.mark.parametrize('sstable_format', ['me', 'ms'])
async def test_compaction_keeps_cached_index(manager: ScyllaClusterManager, s3_storage, sstable_format):
    '''Compaction copies to the cache the index pages which a point read of
    cached data needs, as well as its data pages, so after the compaction,
    reading the data again sends no request to the object store.'''
    server = await manager.server_add(config=page_cache_config(s3_storage) | {'sstable_format': sstable_format})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await write_two_sstables(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        compacted = cached_sstables(cql)
        await manager.api.keyspace_compaction(server.ip_addr, ks)
        await wait_for_eviction(cql, compacted)

        # Count only the requests of reads through the cache: deleting the
        # compacted sstables lists their objects' references (a GET), maybe
        # after their pages were evicted.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await page_cache_metric(manager, server, 'object_reads')
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        assert await page_cache_metric(manager, server, 'object_reads') == requests_before


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_compaction_cache_errors(manager: ScyllaClusterManager, s3_storage):
    '''A failure to find which data of the compacted sstables was cached
    doesn't fail the compaction, which then copies nothing to the cache - nor
    does a failure to copy the pages of its output to the cache.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await write_two_sstables(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        compacted = cached_sstables(cql)
        await manager.api.enable_injection(server.ip_addr, 'object_storage_page_cache_get_page_hits', one_shot=False)
        await manager.api.keyspace_compaction(server.ip_addr, ks)
        await manager.api.disable_injection(server.ip_addr, 'object_storage_page_cache_get_page_hits')
        await wait_for_eviction(cql, compacted)
        assert cached_pages(cql) == []
        assert await page_cache_metric(manager, server, 'errors', {'operation': 'compaction'}) > 0
        assert scan(cql, ks) == data

        # Check that when copying pages to the cache fails, a compaction of
        # the sstable which the scan cached, and of another one, succeeds,
        # and copies nothing.
        update = cql.prepare(f'UPDATE {ks}.test SET v = ? WHERE p = ?')
        for p in range(5, 400, 10):
            data[p] = f'updated again {p}'
            await cql.run_async(update, [data[p], p])
        await manager.api.flush_keyspace(server.ip_addr, ks)
        compacted = cached_sstables(cql)
        assert compacted
        errors = await page_cache_metric(manager, server, 'errors', {'operation': 'compaction'})
        await manager.api.enable_injection(server.ip_addr, 'object_storage_page_cache_put_page', one_shot=False)
        await manager.api.keyspace_compaction(server.ip_addr, ks)
        await wait_for_eviction(cql, compacted)
        assert cached_pages(cql) == []
        assert await page_cache_metric(manager, server, 'errors', {'operation': 'compaction'}) > errors

        await manager.api.disable_injection(server.ip_addr, 'object_storage_page_cache_put_page')
        assert scan(cql, ks) == data


async def test_drop_table_evicts_its_sstables(manager: ScyllaClusterManager, s3_storage):
    '''Dropping a table evicts the cached pages of all its sstables from the
    page cache - but not the cached pages of another table.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks1, \
               new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks2:
        data1 = await create_table(manager, server, ks1)
        data2 = await create_table(manager, server, ks2)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks1) == data1
        sstables1 = cached_sstables(cql)
        assert scan(cql, ks2) == data2
        pages2 = [page for page in cached_pages(cql) if page[0] not in sstables1]
        assert sstables1 and pages2

        await cql.run_async(f'DROP TABLE {ks1}.test')
        await wait_for_eviction(cql, sstables1)
        # Check that the pages of the other table were not evicted.
        assert cached_pages(cql) == pages2


async def test_truncate_evicts_sstables(manager: ScyllaClusterManager, s3_storage):
    '''Truncating a table evicts the cached pages of all its sstables from
    the page cache.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        sstables = cached_sstables(cql)
        assert sstables

        await cql.run_async(f'TRUNCATE TABLE {ks}.test')
        await wait_for_eviction(cql, sstables)
        assert scan(cql, ks) == {}


async def test_intranode_migration_copies_pages(manager: ScyllaClusterManager, s3_storage):
    '''When a tablet moves between shards of the same node, its sstables keep
    their objects, and their sstable_id, so the pages which the old shard
    cached are still useful: they are copied to the new shard's cache - with
    the times they were last hit - and evicted from the old shard's cache.'''
    server = await manager.server_add(config=page_cache_config(s3_storage), cmdline=['--smp', '2'])
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks, "WITH tablets = {'min_tablet_count': 1}")
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        host, src_shard = await get_tablet_replica(manager, server, ks, 'test', 0)
        pages = cached_pages_with_shard(cql)
        assert pages and all(shard == src_shard for shard, _, _, _ in pages)
        # Scan again, to record the hits of the cached pages.
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        await wait_for_hits_recorded(manager, server)
        hits = page_hits_with_shard(cql)
        assert any(last_hit for *_, last_hit in hits)

        dst_shard = 1 - src_shard
        await manager.api.move_tablet(server.ip_addr, ks, 'test', host, src_shard, host, dst_shard, 0)
        # Check that all the pages moved to the new shard. The old sstables,
        # and their pages on the old shard, are deleted only after their last
        # reader is done, so wait for it - and for their rows in
        # pagecache_hits, which are deleted after the pages.
        moved_pages = sorted((dst_shard, sstable, component, offset) for _, sstable, component, offset in pages)
        async def pages_moved():
            hits_moved = all(shard == dst_shard for shard, *_ in page_hits_with_shard(cql))
            return True if cached_pages_with_shard(cql) == moved_pages and hits_moved else None
        await wait_for(pages_moved, time.time() + 60)
        # Check that the hits moved too.
        assert page_hits_with_shard(cql) == sorted((dst_shard, sstable, component, offset, last_hit)
                                                   for _, sstable, component, offset, last_hit in hits)

        # Check that a scan, on the new shard, reads everything from the cache.
        # The old shard's sstable may still be deleted meanwhile, and list its
        # objects' references (a GET), so count only the requests of reads
        # through the cache.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await page_cache_metric(manager, server, 'object_reads')
        assert scan(cql, ks) == data
        assert await page_cache_metric(manager, server, 'object_reads') == requests_before


async def test_migration_to_another_node_evicts_pages(manager: ScyllaClusterManager, s3_storage):
    '''When a tablet moves to another node, the old node evicts the pages
    which it cached for the tablet's sstables - although the new node shares
    their objects. The new node's cache starts empty, and its reads populate
    it.'''
    servers = [await manager.server_add(config=page_cache_config(s3_storage)) for _ in range(2)]
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, servers[0], ks, "WITH tablets = {'min_tablet_count': 1}")
        await manager.api.flush_keyspace(servers[1].ip_addr, ks)
        src_host_id, src_shard = await get_tablet_replica(manager, servers[0], ks, 'test', 0)
        host_ids = [await manager.get_host_id(server.server_id) for server in servers]
        src = host_ids.index(str(src_host_id))
        dst = 1 - src
        await manager.api.drop_sstable_caches(servers[src].ip_addr)
        assert scan(cql, ks) == data
        assert cached_pages(cql, hosts[src])
        assert cached_pages(cql, hosts[dst]) == []

        await manager.api.move_tablet(servers[0].ip_addr, ks, 'test', src_host_id, src_shard, host_ids[dst], 0, 0)
        # The old node deletes its sstables, and evicts their pages, only after
        # their last reader is done, so wait for it.
        async def pages_evicted():
            return True if cached_pages(cql, hosts[src]) == [] else None
        await wait_for(pages_evicted, time.time() + 60)

        # Check that the new node's cache is empty, until it reads the table.
        assert cached_pages(cql, hosts[dst]) == []
        await manager.api.drop_sstable_caches(servers[dst].ip_addr)
        assert scan(cql, ks) == data
        assert cached_pages(cql, hosts[dst])


async def test_hits(manager: ScyllaClusterManager, s3_storage):
    '''The page cache records when each cached page was last hit - read from
    the cache by a read which may populate it - but only once in each pass of
    the hand which evicts pages. Caching a page isn't a hit, so a page which
    was read only once looks old. A read with BYPASS CACHE reads the cached
    pages, but doesn't record their hits: a scan with BYPASS CACHE would
    otherwise make all of a table's pages look recently used.'''
    # The test can't fail by chance with the filter of the pages whose hits
    # were recorded in a pass (see record_hits_exactly()): it holds only the
    # pages which the test checks, and is empty until they are hit.
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)

        def point_read(options=''):
            assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17 {options}').one().v == data[17]

        # Check that a point read which caches its pages records no hits:
        # each cached page has a row in the hits table, without a hit.
        await manager.api.drop_sstable_caches(server.ip_addr)
        point_read()
        pages = cached_pages(cql)
        assert pages
        assert page_hits(cql) == {page: None for page in pages}

        # The filter of the pages whose hits were recorded is also emptied
        # when it gets old - a minute or more after it was last emptied -
        # after which the pages' hits are recorded again. Changing its size
        # empties it now, so that it doesn't get old during the checks below.
        await set_page_cache_option(manager, [server], 'object_storage_page_cache_max_remembered_hits', 100000)

        # Check that reading them again records a hit of each of them.
        await manager.api.drop_sstable_caches(server.ip_addr)
        point_read()
        await wait_for_hits_recorded(manager, server)
        first_hits = page_hits(cql)
        assert sorted(first_hits) == pages
        assert all(first_hits.values())

        # Check that the next read doesn't record their hits again: the cache
        # is far from full, so the hand which evicts pages didn't start a new
        # pass, and the pages were already hit in its current pass. The clock
        # has millisecond resolution, so wait for it to advance.
        await asyncio.sleep(0.002)
        await manager.api.drop_sstable_caches(server.ip_addr)
        point_read()
        await wait_for_hits_recorded(manager, server)
        assert page_hits(cql) == first_hits

        # Check that a read with BYPASS CACHE records no hits - also when every
        # hit would be recorded, rather than once in each pass of the hand,
        # which would hide a hit which the read recorded.
        await record_hits_exactly(manager, [server])
        await asyncio.sleep(0.002)
        await manager.api.drop_sstable_caches(server.ip_addr)
        point_read('BYPASS CACHE')
        await wait_for_hits_recorded(manager, server)
        assert page_hits(cql) == first_hits


def cached_bytes(cql):
    '''The number of bytes in the page cache. A row of the hits table may
    have no size, if a hit of a page was recorded after it was evicted.'''
    return sum(row.size or 0 for row in cql.execute('SELECT size FROM system_cache.pagecache_hits'))


async def test_cache_size_limit(manager: ScyllaClusterManager, s3_storage):
    '''The page cache is limited to the configured size: when it grows beyond
    it, it evicts pages - first the pages which weren't hit recently - so the
    pages which are read repeatedly stay in the cache, while it fills with
    pages which are read only once.'''
    # Which pages stay depends on which pages were hit, so the hits are
    # recorded exactly (see record_hits_exactly()).
    # One shard, whose share of the cache is all of it, so that the cache's
    # size, which the test checks, is the size which the shard keeps to.
    server = await manager.server_add(config=page_cache_config(s3_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    await record_hits_exactly(manager, [server])
    await set_page_cache_option(manager, [server], 'object_storage_page_cache_size_in_mb', 1)
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        # A table of a few MiB, larger than the cache.
        data = await create_table(manager, server, ks, rows=4000)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        # Check that the cache evicts pages, until it is within its limit. The
        # eviction runs in the background, so wait for it.
        async def within_limit():
            return True if cached_bytes(cql) <= 1024 * 1024 else None
        await wait_for(within_limit, time.time() + 60)
        assert await page_cache_metric(manager, server, 'evictions', {'reason': 'capacity'}) > 0
        assert await page_cache_metric(manager, server, 'capacity_bytes') == 1024 * 1024

        # Read many partitions, each only once, which fills the cache again
        # with pages which aren't hit - but read one partition again and
        # again, so its pages are hit. Drop the row cache before each read of
        # that partition, so it reads its pages from the page cache.
        select = cql.prepare(f'SELECT v FROM {ks}.test WHERE p = ?')
        await manager.api.drop_sstable_caches(server.ip_addr)
        for i, p in enumerate(range(100, 1100)):
            assert cql.execute(select, [p]).one().v == data[p]
            if i % 5 == 0:
                await manager.api.drop_sstable_caches(server.ip_addr)
                assert cql.execute(select, [17]).one().v == data[17]
        await wait_for(within_limit, time.time() + 60)
        # Check that the partition which was read repeatedly is still cached.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert cql.execute(select, [17]).one().v == data[17]
        assert await read_requests(manager, server, s3_storage) == requests_before


async def test_cache_size_lowered(manager: ScyllaClusterManager, s3_storage):
    '''When the size of the page cache is lowered while the node runs, the
    cache evicts pages until it is within its new size - promptly, even if no
    read adds pages to it.'''
    # One shard, so that no tablet migration between shards caches pages.
    server = await manager.server_add(config=page_cache_config(s3_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    await set_page_cache_option(manager, [server], 'object_storage_page_cache_size_in_mb', 3)
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        # A table of a few MiB, larger than the cache. Reading it makes the
        # cache evict pages, so its background fiber is up, and waiting.
        data = await create_table(manager, server, ks, rows=4000)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        def within_limit(mib):
            async def check():
                return True if cached_bytes(cql) <= mib * 1024 * 1024 else None
            return check
        await wait_for(within_limit(3), time.time() + 60)
        assert cached_bytes(cql) > 1024 * 1024

        await set_page_cache_option(manager, [server], 'object_storage_page_cache_size_in_mb', 1)
        # Check that the cache shrinks to its new size, well before the
        # background fiber would wake up by itself, once a minute.
        await wait_for(within_limit(1), time.time() + 10)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cache_errors(manager: ScyllaClusterManager, s3_storage):
    '''A failure to write or read the page cache - for example, because the
    node's disk is full, or broken - doesn't fail the read, which reads from
    the object store instead.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)

        # Check that a scan, when writing the cache fails, caches nothing.
        await manager.api.enable_injection(server.ip_addr, 'object_storage_page_cache_put_page', one_shot=False)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        assert cached_pages(cql) == []
        assert await page_cache_metric(manager, server, 'errors', {'operation': 'write'}) > 0
        await manager.api.disable_injection(server.ip_addr, 'object_storage_page_cache_put_page')

        # Cache the table. Check that a scan, when reading the cache fails,
        # reads from the object store.
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        assert cached_pages(cql)
        await manager.api.enable_injection(server.ip_addr, 'object_storage_page_cache_read_pages', one_shot=False)
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, s3_storage) > requests_before
        assert await page_cache_metric(manager, server, 'errors', {'operation': 'read'}) > 0
        await manager.api.disable_injection(server.ip_addr, 'object_storage_page_cache_read_pages')

        # Check that the cache works again, when its errors are gone.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, s3_storage) == requests_before


async def test_metrics(manager: ScyllaClusterManager, s3_storage):
    '''The page cache's metrics count its hits and misses - separately for
    reads which may populate the cache, and reads which must not - the bytes
    in it, its requests to the object store, and its evictions.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async def exported_counters():
        '''The names of the cache's counters which the server exports.'''
        metrics = await manager.metrics.query(server.ip_addr)
        return {l.split()[2] for l in metrics.lines
                if l.startswith('# TYPE scylla_object_storage_page_cache_') and l.endswith(' counter')}
    # Check that the new server, whose cache wasn't used yet, exports none of
    # the cache's counters: they are exported only once they aren't zero.
    assert not await exported_counters()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        populating = {'reads': 'populating'}
        non_populating = {'reads': 'non_populating'}

        # Check that a scan which misses the cache counts misses, but no hits,
        # and the requests it sent to the object store.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, s3_storage)
        assert scan(cql, ks) == data
        requests = await read_requests(manager, server, s3_storage) - requests_before
        assert await page_cache_metric(manager, server, 'misses', populating) > 0
        # Check that once the cache is used, its counters are exported.
        assert 'scylla_object_storage_page_cache_misses' in await exported_counters()
        assert await page_cache_metric(manager, server, 'hits', populating) == 0
        assert await page_cache_metric(manager, server, 'object_reads') == requests
        assert await page_cache_metric(manager, server, 'object_read_bytes') > 0
        # Check that the gauge of the cache's bytes shows its size. The cache
        # counts its bytes in memory, which may count a page which was cached
        # twice twice, until it recounts them.
        gauge = await page_cache_metric(manager, server, 'bytes')
        assert cached_bytes(cql) <= gauge <= cached_bytes(cql) * 1.1

        # Check that scans which hit the cache count hits, of the right kind.
        misses = await page_cache_metric(manager, server, 'misses', populating)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        assert await page_cache_metric(manager, server, 'hits', populating) > 0
        assert await page_cache_metric(manager, server, 'misses', populating) == misses
        assert await page_cache_metric(manager, server, 'hits', non_populating) == 0
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert {row.p: row.v for row in cql.execute(f'SELECT p, v FROM {ks}.test BYPASS CACHE')} == data
        assert await page_cache_metric(manager, server, 'hits', non_populating) > 0

        # Check that dropping the table counts the evictions of its pages.
        sstables = cached_sstables(cql)
        await cql.run_async(f'DROP TABLE {ks}.test')
        await wait_for_eviction(cql, sstables)
        # The rows are deleted before the evictions are counted.
        async def evictions_counted():
            return True if await page_cache_metric(manager, server, 'evictions', {'reason': 'sstable_deleted'}) > 0 else None
        await wait_for(evictions_counted, time.time() + 60)
        assert await page_cache_metric(manager, server, 'evictions', {'reason': 'capacity'}) == 0


async def test_table_metrics(manager: ScyllaClusterManager, s3_storage):
    '''With per-table metrics enabled, each table reports the hits and misses
    of its reads through the page cache, and its requests to the object
    store.'''
    config = page_cache_config(s3_storage) | {'enable_keyspace_column_family_metrics': True}
    server = await manager.server_add(config=config)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks1, \
               new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks2:
        data1 = await create_table(manager, server, ks1)
        await create_table(manager, server, ks2)

        async def table_metric(ks, name, labels={}):
            metrics = await manager.metrics.query(server.ip_addr)
            return metrics.get(f'scylla_column_family_page_cache_{name}', {'ks': ks, 'cf': 'test'} | labels) or 0

        # Scan the first table twice: a miss, and then a hit, of each page.
        for _ in range(2):
            await manager.api.drop_sstable_caches(server.ip_addr)
            assert scan(cql, ks1) == data1
        populating = {'reads': 'populating'}
        assert await table_metric(ks1, 'misses', populating) > 0
        assert await table_metric(ks1, 'hits', populating) > 0
        assert await table_metric(ks1, 'object_reads') > 0
        # Check that the other table, which wasn't read, counted nothing.
        assert await table_metric(ks2, 'misses', populating) == 0
        assert await table_metric(ks2, 'hits', populating) == 0
        assert await table_metric(ks2, 'object_reads') == 0
        # Check that the table's misses are all of the shard's misses.
        assert await table_metric(ks1, 'misses', populating) == \
            await page_cache_metric(manager, server, 'misses', populating)


async def test_lwt_populates_cache(manager: ScyllaClusterManager, s3_storage):
    '''The read of a conditional update (LWT) is a user read, which reads
    through the page cache, and populates it.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert cql.execute(f"UPDATE {ks}.test SET v = 'new' WHERE p = 17 IF v = '{data[17]}'").one().applied
        assert cached_data_pages(cql)


def table_sstables(cql, ks, table):
    '''The ids of the sstables of the table ks.table, from the sstables
    registry.'''
    table_id = cql.execute('SELECT id FROM system_schema.tables WHERE keyspace_name = %s AND table_name = %s',
                           [ks, table]).one().id
    return {row.sstable_id for row in cql.execute('SELECT table_id, sstable_id FROM system.sstables')
            if row.table_id == table_id}


async def test_view_update_populates_cache(manager: ScyllaClusterManager, s3_storage):
    '''The read of the old row which a write to a table with a materialized
    view needs, to update the view (read-before-write), is a user read, which
    reads through the page cache, and populates it.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.test (p int PRIMARY KEY, v text)')
        await cql.run_async(f'CREATE MATERIALIZED VIEW {ks}.mv AS SELECT p, v FROM {ks}.test '
                            'WHERE v IS NOT NULL AND p IS NOT NULL PRIMARY KEY (v, p)')
        await cql.run_async(f"INSERT INTO {ks}.test (p, v) VALUES (17, 'old')")
        await manager.api.flush_keyspace(server.ip_addr, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert cached_data_pages(cql) == []

        await cql.run_async(f"UPDATE {ks}.test SET v = 'new' WHERE p = 17")
        # Check that the write read the old row from the table's sstable,
        # through the cache, and replaced the view's row.
        assert {sstable for sstable, _ in cached_data_pages(cql)} == table_sstables(cql, ks, 'test')
        assert [(row.v, row.p) for row in cql.execute(f'SELECT v, p FROM {ks}.mv')] == [('new', 17)]


async def test_many_concurrent_reads(manager: ScyllaClusterManager, s3_storage):
    '''Many more concurrent reads than the reader concurrency semaphore admits
    (100 per shard) all complete. A read looks pages up in the cache while it
    holds its permit, so a lookup must not wait for admission on the same
    semaphore, behind reads which wait for it.'''
    server = await manager.server_add(config=page_cache_config(s3_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        # Without the row cache, every read reads the sstables.
        data = await create_table(manager, server, ks, "WITH caching = {'enabled': 'false'}")
        select = cql.prepare(f'SELECT v FROM {ks}.test WHERE p = ?')
        rand = random.Random(1)
        keys = [rand.randrange(len(data)) for _ in range(500)]

        # Check that the reads complete both while the cache is cold - when
        # they miss, and cache pages - and when it is warm.
        for _ in range(2):
            results = await asyncio.gather(*[cql.run_async(select, [p]) for p in keys])
            assert [result[0].v for result in results] == [data[p] for p in keys]


@pytest.mark.parametrize('compression', ['compressed', 'uncompressed'])
async def test_point_read_requests_few_bytes(manager: ScyllaClusterManager, s3_storage, compression):
    '''A point read which misses the cache requests from the object store
    only the pages of the partition which it reads, and of the index which
    leads to it - not the rest of the sstable after them.'''
    server = await manager.server_add(config=page_cache_config(s3_storage))
    cql = manager.get_cql()
    table_options = "WITH caching = {'enabled': 'false'}"
    if compression == 'uncompressed':
        table_options += " AND compression = {'sstable_compression': ''}"
    async with new_test_keyspace(manager, keyspace_options(s3_storage, disk_cache='pages')) as ks:
        # Each row has 1000 bytes of value, so each sstable is about a
        # megabyte.
        data = await create_table(manager, server, ks, table_options, rows=4000)
        select = cql.prepare(f'SELECT v FROM {ks}.test WHERE p = ?')
        total_requested = 0
        for p in random.Random(1).sample(range(4000), 10):
            await manager.api.drop_sstable_caches(server.ip_addr)
            before = await page_cache_metric(manager, server, 'object_read_bytes')
            assert cql.execute(select, [p]).one().v == data[p]
            requested = await page_cache_metric(manager, server, 'object_read_bytes') - before
            # Check that the read requested at most a few pages: of its
            # partition's Data, and of the index, read through the cache.
            assert requested <= 64 * 1024
            total_requested += requested
        # Check that the reads did miss the cache, and request pages.
        assert total_requested > 0
