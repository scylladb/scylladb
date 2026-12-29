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
import glob
import os
import random
import time
import uuid
from datetime import datetime, timezone

import pytest
from cassandra.protocol import ConfigurationException, InvalidRequest
from cassandra.query import BatchStatement, BatchType, SimpleStatement

from test.pylib.object_storage import format_tuples
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.cluster.util import new_test_keyspace
from test.pylib.tablets import get_tablet_count, get_tablet_replica
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts

# The codes of the sstable components in the component column of the cache's
# tables (db::object_storage_page_cache_table::encode_component()).
COMPONENT_CODES = {'CRC': 1, 'CompressionInfo': 2, 'Data': 3, 'Digest': 4, 'Filter': 5,
                   'Index': 6, 'Partitions': 7, 'Rows': 8, 'Scylla': 9, 'Statistics': 10,
                   'Summary': 11, 'TOC': 12, 'TemporaryHashes': 13, 'TemporaryStatistics': 14, 'TemporaryTOC': 15}
COMPONENT_NAMES = {code: name for name, code in COMPONENT_CODES.items()}


# The sstable format of the nodes of a test which doesn't choose one itself:
# every such test runs with both of the formats which the cache caches
# differently - `mt`, whose compressed Data component it caches in its
# compressed chunks, at the positions which its CompressionInfo lists, and
# `mu`, whose compressed Data component it caches in its compressed chunks
# too, but which it finds in the component's bytes, because its
# CompressionInfo keeps only a sample of their positions. Both are chosen
# explicitly, so the tests keep testing both if the default format changes.
test_sstable_format = None


@pytest.fixture(params=['mt', 'mu'], autouse=True)
def sstable_format(request):
    global test_sstable_format
    test_sstable_format = request.param
    yield request.param
    test_sstable_format = None


# The object store of each test, by its sstable format: since every test runs
# with both `mt` and `mu` (see above), pairing each of them with an object
# store runs every test on both S3 and GCS, without running it more times.
# The object store matters only below the cache - how the cache reads a range
# of an object - and the format above it, so a test loses little by not
# running each format with each object store.
object_storage_of_format = {'mt': 's3', 'mu': 'gs', 'me': 's3'}


@pytest.fixture
async def object_storage(sstable_format, object_storage_factory):
    return await object_storage_factory(object_storage_of_format[sstable_format])


def page_cache_config(object_storage):
    '''The configuration of a node with the page cache.'''
    config = {'object_storage_endpoints': object_storage.create_endpoint_conf()}
    if test_sstable_format:
        config['sstable_format'] = test_sstable_format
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
    default, a page's hit is recorded only once in each eviction pass: the
    pages whose hits were recorded in the pass are remembered in a Bloom
    filter, which by chance misjudges a few pages - which ones depends on the
    sstables' ids, which are random. So a test whose
    result depends on which pages were hit, which could otherwise fail by
    chance, records the hits exactly.'''
    await set_page_cache_option(manager, servers, 'object_storage_page_cache_hit_filter_size_in_kb', 0)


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


async def test_disk_cache_none(manager: ScyllaClusterManager, object_storage):
    ''''disk_cache': 'none' is the same as not giving the option.'''
    await manager.server_add(config={'object_storage_endpoints': object_storage.create_endpoint_conf()})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='none')) as ks:
        # Check that DESCRIBE doesn't show the option.
        desc = cql.execute(f'DESCRIBE KEYSPACE {ks}').one().create_statement
        assert 'disk_cache' not in desc
        # Check that ALTER KEYSPACE accepts both forms.
        await cql.run_async(f'ALTER KEYSPACE {ks} {alter_options(object_storage)}')
        none_options = alter_options(object_storage, disk_cache='none')
        await cql.run_async(f'ALTER KEYSPACE {ks} {none_options}')


async def test_disk_cache_rejected(manager: ScyllaClusterManager, object_storage):
    '''Invalid uses of the 'disk_cache' option are refused.'''
    await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()

    # Check that an unknown value 'nonsense' is refused.
    bad_value_options = keyspace_options(object_storage, disk_cache='nonsense')
    with pytest.raises(InvalidRequest, match="Unknown disk_cache value 'nonsense'"):
        await cql.run_async(f'CREATE KEYSPACE ks_bad_value {bad_value_options}')

    # Check that 'pages' is refused in a keyspace without tablets.
    vnodes_options = keyspace_options(object_storage, tablets=False, disk_cache='pages')
    with pytest.raises(ConfigurationException, match='only supported in keyspaces with tablets'):
        await cql.run_async(f'CREATE KEYSPACE ks_vnodes {vnodes_options}')

    # Check that the option is refused for local storage.
    with pytest.raises(InvalidRequest, match='Local storage does not accept any custom options'):
        await cql.run_async("CREATE KEYSPACE ks_local WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
                            " AND STORAGE = {'type': 'LOCAL', 'disk_cache': 'pages'}")

    # Check that ALTER KEYSPACE cannot add 'pages' to a keyspace without
    # tablets either.
    async with new_test_keyspace(manager, keyspace_options(object_storage, tablets=False)) as ks:
        pages_options = alter_options(object_storage, disk_cache='pages')
        with pytest.raises(ConfigurationException, match='only supported in keyspaces with tablets'):
            await cql.run_async(f'ALTER KEYSPACE {ks} {pages_options}')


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


async def create_table(manager: ScyllaClusterManager, server, ks, table_options='', rows=400, table='test'):
    '''Creates the table ks.table with some data, flushed to sstables, and
    returns the data as a dict. The data does not compress well, so its
    sstables are larger than the sstable reader's 128 KiB read buffer, but
    with the default number of rows, the whole table fits in one page of
    query results.'''
    cql = manager.get_cql()
    await cql.run_async(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY, v text) {table_options}')
    insert = cql.prepare(f'INSERT INTO {ks}.{table} (p, v) VALUES (?, ?)')
    rand = random.Random(1)
    data = {p: rand.randbytes(500).hex() for p in range(rows)}
    # A value whose bytes can be looked for in the sstables, to check if they
    # hold it as plaintext.
    data[400] = PLAINTEXT_MARKER
    await execute_in_chunks(cql, insert, [[p, v] for p, v in data.items()])
    await manager.api.flush_keyspace(server.ip_addr, ks)
    return data


def scan(cql, ks, table='test'):
    return {row.p: row.v for row in cql.execute(f'SELECT p, v FROM {ks}.{table}')}


def cached_pages(cql, host=None):
    '''The (sstable, component, offset) of each cached page - of the given
    node, or of the node which the driver chooses.'''
    return sorted((row.sstable, COMPONENT_NAMES[row.component], row.offset) for row in
                  cql.execute('SELECT sstable, component, offset FROM system_cache.pagecache', host=host))


def page_hits(cql):
    '''The time each cached page was last hit - or None, if it wasn't - by
    its (sstable, component, offset).'''
    return {(row.sstable, COMPONENT_NAMES[row.component], row.offset): row.last_hit for row in
            cql.execute('SELECT sstable, component, offset, last_hit FROM system_cache.pagecache_hits')}


def page_hits_with_shard(cql):
    '''The (shard, sstable, component, offset, last_hit) of each hit page.'''
    return sorted((row.shard, row.sstable, COMPONENT_NAMES[row.component], row.offset, row.last_hit) for row in
                  cql.execute('SELECT shard, sstable, component, offset, last_hit FROM system_cache.pagecache_hits'))


def cached_pages_with_shard(cql):
    '''The (shard, sstable, component, offset) of each cached page.'''
    return sorted((row.shard, row.sstable, COMPONENT_NAMES[row.component], row.offset) for row in
                  cql.execute('SELECT shard, sstable, component, offset FROM system_cache.pagecache'))


def cached_data_pages(cql):
    '''The (sstable, offset) of each cached page of a Data component.'''
    return [(row.sstable, row.offset) for row in
            cql.execute(f"SELECT sstable, offset FROM system_cache.pagecache WHERE component = {COMPONENT_CODES['Data']} ALLOW FILTERING")]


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
            f"SELECT page FROM system_cache.pagecache WHERE component = {COMPONENT_CODES['Data']} ALLOW FILTERING"))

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


async def test_scan_populates_cache_uncompressed(manager: ScyllaClusterManager, object_storage):
    '''Like test_scan_populates_cache, for a table without compression, whose
    Data component is cached in fixed-size pages rather than in compressed
    chunks. A point read before the scan caches pages in the middle of the
    table's sstable, which the scan's request returns again - but they aren't
    cached, or counted, again.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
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
        requests_before = await read_requests(manager, server, object_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, object_storage) == requests_before


async def test_point_read_populates_cache(manager: ScyllaClusterManager, object_storage):
    '''A point read caches the pages it reads - only some of the pages of the
    sstable - so that reading the same row again sends no request to the
    object store.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)

        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        point_read_pages = len(cached_data_pages(cql))
        assert point_read_pages > 0

        # Check that the same point read again, even after the in-memory
        # caches are dropped, reads both the index and the Data from the
        # cache, and sends no request to the object store.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        assert await read_requests(manager, server, object_storage) == requests_before

        # Check that a scan, which reads all the pages, caches more.
        assert scan(cql, ks) == data
        assert len(cached_data_pages(cql)) > point_read_pages


async def test_cache_survives_restart(manager: ScyllaClusterManager, object_storage):
    '''The cached pages survive a restart of the node: a scan after the restart
    sends no request to the object store.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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
        requests_before = await read_requests(manager, server, object_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, object_storage) == requests_before


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_crash_leaves_no_uncounted_pages(manager: ScyllaClusterManager, object_storage):
    '''The cache's tables skip the commitlog, and are flushed separately, so a
    crash may leave pages without their rows in pagecache_hits - which
    eviction and the count of the cache's bytes go by - and such pages would
    stay, uncounted, until their sstable is deleted. So when no clean shutdown
    was recorded, the cache looks for them when it starts, among the pages
    written since it last flushed pagecache_hits, and adds their rows. A
    clean shutdown is recorded after flushing the tables, so a restart after
    it doesn't look for them.'''
    # One shard, which logs the count of the cache's bytes after looking for
    # a record of a clean shutdown.
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    log = await manager.server_open_log(server.server_id)
    no_clean_shutdown = 'No clean shutdown of the object storage page cache was recorded'
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)

        # The node is new, so the cache found no record of a clean shutdown,
        # and looks for pages without rows in the background. It records a
        # clean shutdown only after it looked, so wait for that.
        await log.wait_for(r'Found \d+ pages, of \d+ bytes, of the object storage page cache without rows in pagecache_hits', timeout=60)

        # Check that after a clean shutdown, the cache doesn't look for pages
        # without rows: the count of its bytes comes after that.
        mark = await log.mark()
        await manager.server_restart(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        await log.wait_for(r'Counted \d+ bytes in \d+ pages of the object storage page cache', from_mark=mark, timeout=60)
        assert not await log.grep(no_clean_shutdown, from_mark=mark)

        # Cache pages, and leave them without their rows in pagecache_hits,
        # as a crash may - which loses their rows, which are only in memory,
        # while their pages were flushed - by deleting the rows and flushing
        # the tables. Then kill the node, so it records no clean shutdown.
        # A crash loses only rows written since pagecache_hits was flushed,
        # so the cache keeps the time of its last flush meanwhile, as if it
        # didn't flush it since.
        await manager.api.enable_injection(server.ip_addr, 'object_storage_page_cache_keep_flushed_before', one_shot=False)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        pages = cached_pages_with_shard(cql)
        assert pages
        for shard, sstable in {(shard, sstable) for shard, sstable, _, _ in pages}:
            cql.execute(f'DELETE FROM system_cache.pagecache_hits WHERE shard = {shard} AND sstable = {sstable}')
        assert page_hits(cql) == {}
        await manager.api.keyspace_flush(server.ip_addr, 'system_cache')
        mark = await log.mark()
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        cql, _ = await manager.get_ready_cql([server])

        # Check that the cache finds the pages, and adds their rows.
        await log.wait_for(no_clean_shutdown, from_mark=mark, timeout=60)
        await log.wait_for(f'Found {len(pages)} pages, of \\d+ bytes, of the object storage page cache without rows in pagecache_hits',
                           from_mark=mark, timeout=60)
        assert cached_pages_with_shard(cql) == pages
        sizes = {(row.shard, row.sstable, COMPONENT_NAMES[row.component], row.offset): row.size for row in
                 cql.execute('SELECT shard, sstable, component, offset, size FROM system_cache.pagecache_hits')}
        assert all(sizes.get(page) for page in pages)


async def test_restart_evicts_orphan_pages(manager: ScyllaClusterManager, object_storage):
    '''On startup, the pages of sstables which no longer exist - orphans,
    which a crash for example could leave behind - are evicted from the page
    cache, while the pages of the existing sstables stay. The test adds
    orphan pages to the cache table directly: of an sstable which doesn't
    exist, and of a shard which doesn't exist.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        pages = cached_pages(cql)
        assert pages

        orphan = uuid.uuid4()
        insert = cql.prepare('INSERT INTO system_cache.pagecache (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)')
        cql.execute(insert, [0, orphan, COMPONENT_CODES['Data'], 0, b'orphan'])
        cql.execute(insert, [1000, pages[0][0], COMPONENT_CODES['Data'], 0, b'orphan'])
        assert len(cached_pages(cql)) == len(pages) + 2
        # Add also an orphan hit, of an sstable which doesn't exist. The pages
        # which the scan cached have rows in the hits table, without hits.
        cql.execute('INSERT INTO system_cache.pagecache_hits (shard, sstable, component, offset, last_hit) '
                    'VALUES (0, %s, %s, 0, toTimestamp(now()))', [orphan, COMPONENT_CODES['Data']])
        assert page_hits(cql)

        await manager.server_restart(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        assert cached_pages(cql) == pages
        assert page_hits(cql) == {page: None for page in pages}
        assert scan(cql, ks) == data


async def test_alter_keyspace_adds_disk_cache(manager: ScyllaClusterManager, object_storage):
    '''ALTER KEYSPACE can add the 'disk_cache' option to a keyspace: then the
    reads of its sstables read through the page cache - also of the sstables
    which were open before, whose index files were opened when they didn't
    cache pages.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage)) as ks:
        data = await create_table(manager, server, ks)
        # The test checks the sstables which were open before the ALTER, so
        # automatic compaction mustn't replace them.
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        assert cached_pages(cql) == []

        pages_options = alter_options(object_storage, disk_cache='pages')
        await cql.run_async(f'ALTER KEYSPACE {ks} {pages_options}')
        # Check that DESCRIBE shows the option.
        desc = cql.execute(f'DESCRIBE KEYSPACE {ks}').one().create_statement
        assert "'disk_cache': 'pages'" in desc
        # Check that a scan caches the sstables' Data, and their index, which
        # they read through files opened before the ALTER.
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        components = {component for _, component, _ in cached_pages(cql)}
        assert 'Data' in components
        assert components - {'Data'}
        # Check that a second scan reads everything from the cache.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, object_storage) == requests_before


async def test_alter_keyspace_removes_disk_cache(manager: ScyllaClusterManager, object_storage):
    '''ALTER KEYSPACE can remove the 'disk_cache' option of a keyspace, with
    'disk_cache': 'none': then the pages of its sstables are evicted from the
    page cache, and the reads of its sstables no longer populate the cache -
    also of the sstables which were open before, whose index files were opened
    through the cache. Storage options which don't mention 'disk_cache' keep
    the cache. Pages of sstables which no longer cache pages, which a read
    which was running during the ALTER may still have cached, are evicted on
    the next startup.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        # The test checks the sstables which were open before the ALTER, so
        # automatic compaction mustn't replace them.
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        pages = cached_pages_with_shard(cql)
        sstables = {sstable for _, sstable, _, _ in pages}
        assert sstables

        # Check that an ALTER KEYSPACE which restates the storage options
        # without 'disk_cache' - as it must also to change any other option of
        # the keyspace - keeps the cache and its pages.
        await cql.run_async(f'ALTER KEYSPACE {ks} WITH durable_writes = true AND STORAGE = {storage_options(object_storage)}')
        desc = cql.execute(f'DESCRIBE KEYSPACE {ks}').one().create_statement
        assert "'disk_cache': 'pages'" in desc
        assert cached_pages_with_shard(cql) == pages

        await cql.run_async(f"ALTER KEYSPACE {ks} {alter_options(object_storage, disk_cache='none')}")
        # Check that DESCRIBE no longer shows the option.
        desc = cql.execute(f'DESCRIBE KEYSPACE {ks}').one().create_statement
        assert 'disk_cache' not in desc
        # Check that the pages of the keyspace's sstables are evicted.
        await wait_for_eviction(cql, sstables)
        # Check that a scan no longer caches the sstables' pages, of their
        # Data or of their index.
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        assert cached_pages(cql) == []

        # Check that the next startup evicts a page of an sstable which no
        # longer caches pages, which the test adds to the cache table
        # directly.
        shard, sstable, _, _ = pages[0]
        insert = cql.prepare('INSERT INTO system_cache.pagecache (shard, sstable, component, offset, page) VALUES (?, ?, ?, ?, ?)')
        cql.execute(insert, [shard, sstable, COMPONENT_CODES['Data'], 0, b'left behind'])
        assert cached_pages(cql)
        await manager.server_restart(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        assert cached_pages(cql) == []
        assert scan(cql, ks) == data


async def test_no_cache_without_disk_cache_option(manager: ScyllaClusterManager, object_storage):
    '''Reads of a keyspace without the 'disk_cache' option do not use the
    page cache, even though the cache is enabled.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage)) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        assert cached_data_pages(cql) == []


# A test of the "me" format, which doesn't run with the default formats.
@pytest.mark.parametrize('sstable_format', ['me'])
async def test_me_format(manager: ScyllaClusterManager, object_storage, sstable_format):
    '''Repeated point reads and scans send no request to the object store, also
    for sstables of the older "me" format, whose index is the Index component
    rather than Partitions and Rows, and is read in different ways.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': 'me'})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]

        # Check that the same point read again sends no request.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        assert await read_requests(manager, server, object_storage) == requests_before

        # Check that after a scan, a second scan sends no request.
        assert scan(cql, ks) == data
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, object_storage) == requests_before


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
async def test_encrypted_sstables(manager: ScyllaClusterManager, object_storage, tmp_path, compression):
    '''Encrypted sstables are read correctly through the page cache, which
    holds their Data and index exactly as stored in the object store, i.e.,
    encrypted - and needs no more requests to the object store than for
    sstables which are not encrypted. The Data of a compressed table is
    compressed before it is encrypted, so its compressed chunks are not
    aligned to the encryption's blocks.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | encryption_config(tmp_path))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        table_options = "WITH compression = {'sstable_compression': ''}" if compression == 'uncompressed' else ''
        data = await create_table(manager, server, ks, table_options)

        # Check that a scan which misses the cache returns the right data, and
        # reads each sstable's Data in a single request, and its index once,
        # as for sstables which are not encrypted.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert scan(cql, ks) == data
        requests = await read_requests(manager, server, object_storage) - requests_before
        sstables = {sstable for sstable, _ in cached_data_pages(cql)}
        assert len(sstables) >= 1
        assert requests == 2 * len(sstables)

        # Check that a second scan, and point reads, are served from the cache.
        for read in [lambda: scan(cql, ks) == data,
                     lambda: cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]]:
            await manager.api.drop_sstable_caches(server.ip_addr)
            requests_before = await read_requests(manager, server, object_storage)
            assert read()
            assert await read_requests(manager, server, object_storage) == requests_before

        # Check that the cached pages, of both the Data and the index, are
        # exactly the bytes stored in the object store, i.e., encrypted.
        pages = list(cql.execute('SELECT sstable, component, offset, page FROM system_cache.pagecache'))
        assert {COMPONENT_NAMES[page.component] for page in pages} >= {'Data', 'Partitions'}
        for page in pages:
            stored = object_bytes(object_storage, page.sstable, COMPONENT_NAMES[page.component])
            assert page.page == stored[page.offset:page.offset + len(page.page)]
        # Check that the sstables are indeed encrypted: unlike in an sstable
        # which is not encrypted (see test_scan_populates_cache), neither the
        # stored Data nor the cache holds the values as plaintext.
        assert not marker_in(object_bytes(object_storage, sstable, 'Data') for sstable in sstables)
        assert not marker_in(page.page for page in pages)


async def test_system_info_encryption(manager: ScyllaClusterManager, object_storage, tmp_path):
    '''The sstables of a table which isn't encrypted are cached as they are,
    but system_info_encryption encrypts the cache's own sstables, so the
    node's disk doesn't hold the table's data as plaintext. Enabling it on a
    node which already has a cache encrypts what is already cached once the
    cache's sstables are upgraded, and the cached pages are still used.'''
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    workdir = await manager.server_get_workdir(server.server_id)

    def in_cache_files(table, values):
        '''Whether any file of the sstables of the given table of the cache
        contains any of the given values.'''
        files = glob.glob(f'{workdir}/data/system_cache/{table}-*/*.db')
        assert files
        for file in files:
            try:
                with open(file, 'rb') as f:
                    content = f.read()
            except FileNotFoundError:
                # Deleted after it was listed.
                continue
            if any(value in content for value in values):
                return True
        return False

    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks, "WITH compression = {'sstable_compression': ''}")
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        sstables = [sstable.bytes for sstable in cached_sstables(cql)]

        # Check that without system_info_encryption, the cache's files hold
        # the table's data, and tell which sstables were read.
        await manager.api.flush_keyspace(server.ip_addr, 'system_cache')
        assert in_cache_files('pagecache', [PLAINTEXT_MARKER.encode()])
        assert in_cache_files('pagecache_hits', sstables)

        # Enable system_info_encryption, and upgrade the cache's sstables.
        keys = tmp_path / 'system_keys'
        keys.mkdir()
        await manager.server_update_config(server.server_id, config_options={
            'system_key_directory': str(keys),
            'system_info_encryption': {'enabled': True, 'key_provider': 'LocalFileSystemKeyProviderFactory'}})
        await manager.server_restart(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        await manager.api.keyspace_upgrade_sstables(server.ip_addr, 'system_cache')

        # Check that now they don't, once the old sstables are deleted.
        async def encrypted():
            return True if not in_cache_files('pagecache', [PLAINTEXT_MARKER.encode()]) \
                    and not in_cache_files('pagecache_hits', sstables) else None
        await wait_for(encrypted, time.time() + 60)

        # Check that the pages which were cached are still read from the cache.
        def read():
            assert scan(cql, ks) == data
        await check_no_requests(manager, server, object_storage, read)


@pytest.mark.parametrize('encryption', ['plain', 'encrypted'])
async def test_large_compression_chunks(manager: ScyllaClusterManager, object_storage, tmp_path, encryption):
    '''With compression chunks larger than the default 4 KiB (here 64 KiB),
    the pages of an sstable's Data - its compressed chunks - are larger, and
    of varying sizes. For an encrypted sstable the pages are still the
    encryption's 4 KiB blocks, which the chunks straddle. Either way, repeated
    reads are served from the cache, which holds exactly the bytes stored in
    the object store.'''
    config = page_cache_config(object_storage)
    if encryption == 'encrypted':
        config |= encryption_config(tmp_path)
    server = await manager.server_add(config=config)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks,
                                  "WITH compression = {'sstable_compression': 'LZ4Compressor', 'chunk_length_in_kb': 64}")
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data

        # Check the sizes of the cached Data pages: the compressed 64 KiB
        # chunks, larger than 4 KiB - or, if encrypted, 4 KiB blocks.
        sizes = [len(row.page) for row in cql.execute(
            f"SELECT page FROM system_cache.pagecache WHERE component = {COMPONENT_CODES['Data']} ALLOW FILTERING")]
        if encryption == 'encrypted':
            assert max(sizes) == 4096
        else:
            assert max(sizes) > 4096

        # Check that the scan cached each sstable's Data whole, in pages which
        # follow each other - the chunks, which the cache finds, in the "mu"
        # format, from the start of each chunk to the next one.
        if encryption == 'plain':
            data_pages = {}
            for row in cql.execute(f"SELECT sstable, offset, page FROM system_cache.pagecache WHERE component = {COMPONENT_CODES['Data']} ALLOW FILTERING"):
                data_pages.setdefault(row.sstable, []).append((row.offset, len(row.page)))
            for sstable, pages in data_pages.items():
                pages.sort()
                assert pages[0][0] == 0
                for (offset, size), (next_offset, _) in zip(pages, pages[1:]):
                    assert offset + size == next_offset
                assert pages[-1][0] + pages[-1][1] == len(object_bytes(object_storage, sstable, 'Data'))

        # Check that a second scan, and point reads, are served from the cache.
        for read in [lambda: scan(cql, ks) == data,
                     lambda: cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]]:
            await manager.api.drop_sstable_caches(server.ip_addr)
            requests_before = await read_requests(manager, server, object_storage)
            assert read()
            assert await read_requests(manager, server, object_storage) == requests_before

        # Check that the cached pages are exactly the bytes stored in the
        # object store.
        for page in cql.execute('SELECT sstable, component, offset, page FROM system_cache.pagecache'):
            stored = object_bytes(object_storage, page.sstable, COMPONENT_NAMES[page.component])
            assert page.page == stored[page.offset:page.offset + len(page.page)]


@pytest.mark.parametrize('encryption', ['plain', 'encrypted'])
async def test_point_read_then_scan(manager: ScyllaClusterManager, object_storage, tmp_path, encryption):
    '''A point read which misses the cache needs one request for the sstable's
    index and one for its Data, and repeating it needs none. A following scan
    needs one request for each sstable's Data - even for the sstable whose
    pages the point read cached in its middle - and one for each sstable's
    index which is not yet cached. An encrypted sstable, whose pages are the
    encryption's 4 KiB blocks rather than its compressed chunks, needs exactly
    the same requests.'''
    config = page_cache_config(object_storage)
    if encryption == 'encrypted':
        config |= encryption_config(tmp_path)
    server = await manager.server_add(config=config)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)

        # Check the requests of a point read which misses the cache, and of
        # the same point read again.
        for expected_requests in [2, 0]:
            await manager.api.drop_sstable_caches(server.ip_addr)
            requests_before = await read_requests(manager, server, object_storage)
            assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
            assert await read_requests(manager, server, object_storage) - requests_before == expected_requests

        # Check the requests of a scan, after the point read cached some of
        # the pages of one of the sstables, including its index.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert scan(cql, ks) == data
        requests = await read_requests(manager, server, object_storage) - requests_before
        sstables = {sstable for sstable, _ in cached_data_pages(cql)}
        assert requests == len(sstables) + (len(sstables) - 1)


async def test_bypass_cache(manager: ScyllaClusterManager, object_storage):
    '''A read with BYPASS CACHE doesn't populate the page cache - neither with
    the Data nor with the index - but does read the pages which are already
    cached - both for a scan and for a point read.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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
        requests_before = await read_requests(manager, server, object_storage)
        assert {row.p: row.v for row in cql.execute(f'SELECT p, v FROM {ks}.test BYPASS CACHE')} == data
        assert await read_requests(manager, server, object_storage) == requests_before
        assert cached_pages(cql) == pages

        # Check the same for a point read with BYPASS CACHE.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17 BYPASS CACHE').one().v == data[17]
        assert await read_requests(manager, server, object_storage) == requests_before

        # Check that a point read with BYPASS CACHE of a partition whose
        # pages are not cached caches nothing either.
        await cql.run_async(f"INSERT INTO {ks}.test (p, v) VALUES (1000, 'new')")
        await manager.api.flush_keyspace(server.ip_addr, ks)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 1000 BYPASS CACHE').one().v == 'new'
        assert cached_pages(cql) == pages


# The rows of each sstable of fill_sstables_of_one_partition().
rows_per_sstable = 200


async def fill_sstables_of_one_partition(manager: ScyllaClusterManager, server, ks):
    '''Writes three sstables of the table ks.test (p int, c int, v text), each
    with rows_per_sstable rows of the partition p = 0 - about 1 MB, more than
    a reader reads at once, so a reader of the partition stops in the middle
    of its sstable's range - and drops the sstables' cached index pages.'''
    cql = manager.get_cql()
    await manager.api.disable_autocompaction(server.ip_addr, ks)
    insert = cql.prepare(f'INSERT INTO {ks}.test (p, c, v) VALUES (0, ?, ?)')
    for i in range(3):
        for c in range(i * rows_per_sstable, (i + 1) * rows_per_sstable):
            await cql.run_async(insert, [c, 'x' * 5000])
        await manager.api.flush_keyspace(server.ip_addr, ks)
    await manager.api.drop_sstable_caches(server.ip_addr)


async def test_reads_of_more_sstables_than_connections(manager: ScyllaClusterManager, object_storage_factory):
    '''A read or a compaction which misses the cache in more sstables than its
    pool of streaming downloads has connections to the object store doesn't
    wait forever for a connection: the download of one sstable must not keep a
    connection while its reader waits for a connection for another sstable.
    Reproduces a hang in a longevity test, where reads and compactions which
    read many sstables at once each held some of their pool's connections,
    and waited for more. The test uses S3, which counts the downloads it
    ended in a metric (test/boost tests the same for GCS).'''
    object_storage = await object_storage_factory('s3')
    config = page_cache_config(object_storage)
    # One connection for each scheduling group's streaming downloads.
    config['object_storage_connections'] = {'streams': 1}
    server = await manager.server_add(config=config)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (p int, c int, v text, PRIMARY KEY (p, c)) WITH compression = {{'sstable_compression': ''}}")
        await fill_sstables_of_one_partition(manager, server, ks)
        # Check that a read of the partition, which reads all three sstables
        # from the object store, completes, and ended a download whose reader
        # didn't read it, to free its connection. Queries use the
        # service_levels pools.
        rows = cql.execute(SimpleStatement(f'SELECT count(*) FROM {ks}.test WHERE p = 0 BYPASS CACHE'), timeout=60)
        assert rows.one().count == 3 * rows_per_sstable
        metrics = await manager.metrics.query(server.ip_addr)
        assert metrics.get('scylla_s3_evicted_downloads', {'class': 'service_levels:streams'}) > 0
        # Check the same for a compaction of the three sstables, which reads
        # them all at once (in the longevity test, compactions hung first).
        # Compactions which the API starts use the maintenance_compaction pools.
        # The read above, with BYPASS CACHE, cached nothing.
        await asyncio.wait_for(manager.api.keyspace_compaction(server.ip_addr, ks), timeout=60)
        metrics = await manager.metrics.query(server.ip_addr)
        assert metrics.get('scylla_s3_evicted_downloads', {'class': 'maintenance_compaction:streams'}) > 0
        rows = cql.execute(SimpleStatement(f'SELECT count(*) FROM {ks}.test WHERE p = 0 BYPASS CACHE'), timeout=60)
        assert rows.one().count == 3 * rows_per_sstable


async def test_scan_then_point_reads(manager: ScyllaClusterManager, object_storage):
    '''After a scan cached the whole table, a point read of each of its
    partitions sends no request to the object store: the pages which the
    scan cached are the same pages which the point reads look for.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data

        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        select = cql.prepare(f'SELECT v FROM {ks}.test WHERE p = ?')
        for p, v in data.items():
            assert cql.execute(select, [p]).one().v == v
        assert await read_requests(manager, server, object_storage) == requests_before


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


def read_rows(cql, ks, rows, table='test'):
    '''Reads each of the given rows of the wide partition separately, and
    checks its value.'''
    select = cql.prepare(f'SELECT v FROM {ks}.{table} WHERE p = 0 AND c = ?')
    for c, v in rows:
        assert cql.execute(select, [c]).one().v == v


async def test_wide_partition_read_then_row_reads(manager: ScyllaClusterManager, object_storage):
    '''A read of a whole wide partition reads its Data in a single request,
    and caches it in many pages. Reading each of its rows separately then
    finds everything it needs in the cache.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        rows = await create_wide_partition(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert read_partition(cql, ks) == rows
        # Check that the read needed one request for the partition's Data, and
        # one for each of the index components, Partitions and Rows (each of
        # them a single page, in this small sstable).
        assert await read_requests(manager, server, object_storage) - requests_before == 3
        assert len(cached_data_pages(cql)) > 1

        # Check that reading each row separately sends no request.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        read_rows(cql, ks, rows)
        assert await read_requests(manager, server, object_storage) == requests_before


async def test_wide_partition_row_reads_then_read(manager: ScyllaClusterManager, object_storage):
    '''Reading each row of a wide partition separately caches the pages
    which reading the whole partition needs: it then sends no request to
    the object store.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        rows = await create_wide_partition(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        read_rows(cql, ks, rows)

        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert read_partition(cql, ks) == rows
        assert await read_requests(manager, server, object_storage) == requests_before


async def test_wide_partition_some_row_reads_then_read(manager: ScyllaClusterManager, object_storage):
    '''Reading a whole wide partition, after only some of its rows were read
    - and cached - returns all its rows correctly, and caches the rest of the
    partition, so reading it again sends no request to the object store.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        rows = await create_wide_partition(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        read_rows(cql, ks, [rows[0], rows[200]])

        await manager.api.drop_sstable_caches(server.ip_addr)
        assert read_partition(cql, ks) == rows

        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert read_partition(cql, ks) == rows
        assert await read_requests(manager, server, object_storage) == requests_before


async def test_wide_partition_rows_far_apart(manager: ScyllaClusterManager, object_storage):
    '''A read of two rows far apart in a wide partition which isn't cached
    doesn't download - or cache - the megabytes of the partition between
    them. The reader reads the first row, and then skips to the second, and
    a skip that long closes the request to the object store rather than read
    through the pages it skips.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        # About 3 MB of rows.
        rows = await create_wide_partition(manager, server, ks, rows=3000)
        await manager.api.drop_sstable_caches(server.ip_addr)
        result = cql.execute(f'SELECT c, v FROM {ks}.test WHERE p = 0 AND c IN (0, 2999)')
        assert [(row.c, row.v) for row in result] == [rows[0], rows[-1]]
        # Check that the read cached only a few pages of the partition's Data
        # (each page is a compressed chunk, of at most 4 KiB), not the
        # hundreds of pages between the rows.
        assert 0 < len(cached_data_pages(cql)) <= 32


async def test_reversed_read(manager: ScyllaClusterManager, object_storage):
    '''A reversed read of a partition, which reads the Data in a different
    way than a forward read, also reads it through the page cache, which it
    populates - unless it is a read with BYPASS CACHE.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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
        requests_before = await read_requests(manager, server, object_storage)
        assert reversed_read() == reversed_data
        assert await read_requests(manager, server, object_storage) == requests_before

        # Check that a reversed read with BYPASS CACHE reads the cached Data
        # too, and changes nothing in the cache.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert reversed_read('BYPASS CACHE') == reversed_data
        assert await read_requests(manager, server, object_storage) == requests_before
        assert cached_pages(cql) == pages


@pytest.mark.parametrize('compression', ['compressed', 'uncompressed'])
async def test_reversed_read_requests(manager: ScyllaClusterManager, object_storage, compression):
    '''A forward read of a large partition which isn't cached reads it from
    the object store with a single request - even when the partition is in the
    middle of the sstable - while a reversed read reads it backwards in ranges
    of at most 128 KiB, each of which is a request: 10 MiB take at least 80
    requests - but not one per row.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    # One tablet, so that both partitions are in the same sstable.
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        table_options = "WITH compression = {'sstable_compression': ''}" if compression == 'uncompressed' else ''
        await cql.run_async(f'CREATE TABLE {ks}.test (p int, c int, v blob, PRIMARY KEY (p, c)) {table_options}')
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        # Two partitions of 10 MiB, of random data, which doesn't compress.
        rows = 10 * 1024
        insert = cql.prepare(f'INSERT INTO {ks}.test (p, c, v) VALUES (?, ?, ?)')
        rand = random.Random(1)
        for p in [0, 1]:
            await execute_in_chunks(cql, insert, [[p, c, rand.randbytes(1024)] for c in range(rows)])
        await manager.api.flush_keyspace(server.ip_addr, ks)
        # The partitions are in the sstable in the order of their tokens.
        first, second = (row.p for row in sorted(cql.execute(f'SELECT DISTINCT p, token(p) AS t FROM {ks}.test'), key=lambda row: row.t))
        # Cache the index of both partitions, which a read of a partition reads
        # first, so that the requests which are counted below read only their
        # Data: read the first row of each.
        await manager.api.drop_sstable_caches(server.ip_addr)
        for p in [0, 1]:
            assert len(cql.execute(f'SELECT v FROM {ks}.test WHERE p = {p} AND c = 0').one().v) == 1024

        # Check that a forward read of the second partition, in the middle of
        # the sstable, sends a single request.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert len(list(cql.execute(f'SELECT c FROM {ks}.test WHERE p = {second}'))) == rows
        assert await read_requests(manager, server, object_storage) == requests_before + 1

        # Check that a reversed read of the first partition sends a request for
        # each range of at most 128 KiB - but not a request for each row.
        requests_before = await read_requests(manager, server, object_storage)
        assert len(list(cql.execute(f'SELECT c FROM {ks}.test WHERE p = {first} ORDER BY c DESC'))) == rows
        requests = await read_requests(manager, server, object_storage) - requests_before
        assert 10 * 1024 // 128 <= requests <= rows // 20



async def test_estimated_misses(manager: ScyllaClusterManager, object_storage):
    '''The cache estimates how many misses it would have if it were smaller or
    larger. An LRU cache which is smaller than a table which is scanned again
    and again misses all of its pages, while a cache which holds it hits all of
    them - so scanning twice a table of about 1.5 times the cache's size is
    estimated to miss the second scan's pages with the cache's size and the
    smaller sizes, but not with the larger ones. The table is small enough
    that the estimate samples all of its pages, so it is exact.'''
    sizes = ['0.25x', '0.5x', '1x', '2x', '4x', '8x']
    # One shard, whose cache is the node's whole cache of 1 MiB.
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    await set_page_cache_option(manager, [server], 'object_storage_page_cache_size_in_mb', 1)
    async def estimates():
        return [await page_cache_metric(manager, server, 'estimated_misses', {'size': size}) for size in sizes]
    async def reads():
        return (await page_cache_metric(manager, server, 'hits', {'reads': 'populating'})
                + await page_cache_metric(manager, server, 'misses', {'reads': 'populating'}))
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        # About 1.5 MiB of uncompressed data, in rows of about 1 KiB. The row
        # cache is disabled, so each scan reads the sstable.
        data = await create_table(manager, server, ks, rows=1500,
                table_options="WITH compression = {'sstable_compression': ''} AND caching = {'enabled': 'false'}")
        await manager.api.disable_autocompaction(server.ip_addr, ks)

        # Check that the first scan's reads of pages are estimated to miss at
        # every size: it reads each page for the first time.
        reads_before = await reads()
        assert scan(cql, ks) == data
        first_scan = await reads() - reads_before
        assert first_scan > 0
        assert await estimates() == [first_scan] * len(sizes)

        # Check that the second scan's reads of pages are estimated to miss
        # with the cache's size and the smaller sizes, but to hit with the
        # larger sizes.
        reads_before = await reads()
        assert scan(cql, ks) == data
        second_scan = await reads() - reads_before
        assert second_scan > 0
        assert await estimates() == [first_scan + second_scan] * 3 + [first_scan] * 3


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
async def test_reversed_row_reads(manager: ScyllaClusterManager, object_storage, sstable_format):
    '''Reversed reads of a few rows of a wide partition - which read whole
    blocks of the partition's row index, rather than from the start of a
    block up to the row, as forward reads do - populate the cache, so that
    repeating them sends no request to the object store.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': sstable_format})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        rows = await create_wide_partition(manager, server, ks)

        def read():
            for low, high in [(195, 205), (101, 103)]:
                result = [(row.c, row.v) for row in cql.execute(
                    f'SELECT c, v FROM {ks}.test WHERE p = 0 AND c >= {low} AND c <= {high} ORDER BY c DESC')]
                assert result == list(reversed(rows[low:high + 1]))

        await manager.api.drop_sstable_caches(server.ip_addr)
        read()
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        read()
        assert await read_requests(manager, server, object_storage) == requests_before


async def test_compaction_does_not_populate_cache(manager: ScyllaClusterManager, object_storage):
    '''Compaction, which reads whole sstables once, reads them from the object
    store without populating the page cache. The sstable it writes - with the
    rows which a later sstable overwrote or deleted merged correctly - is
    cached when the user reads it.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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
        requests_before = await read_requests(manager, server, object_storage)
        misses_before = await page_cache_metric(manager, server, 'misses', {'reads': 'populating'})
        await manager.api.keyspace_compaction(server.ip_addr, ks)
        assert await read_requests(manager, server, object_storage) > requests_before
        assert cached_pages(cql) == []
        # Check that the compaction's reads weren't populating reads, which
        # could cache pages of the input sstables - and evict them with
        # these sstables, so that the check above wouldn't notice.
        assert await page_cache_metric(manager, server, 'misses', {'reads': 'populating'}) == misses_before

        assert scan(cql, ks) == data
        assert cached_data_pages(cql)


async def test_compaction_reads_cache(manager: ScyllaClusterManager, object_storage):
    '''Compaction, although it doesn't populate the page cache, reads the
    pages which are already cached: compacting sstables which a scan cached
    needs fewer requests to the object store than compacting the same
    sstables when they are not cached.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()

    async def compaction_requests(scan_first):
        async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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


async def test_opening_sstables_does_not_populate_cache(manager: ScyllaClusterManager, object_storage):
    '''Opening an sstable, which reads the footer of its Partitions component,
    doesn't populate the page cache: after a restart, which opens all the
    sstables again, nothing is cached.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        assert cached_pages(cql) == []

        await manager.server_restart(server.server_id)
        cql, _ = await manager.get_ready_cql([server])
        assert cached_pages(cql) == []
        assert scan(cql, ks) == data


# A test of the "me" format, which doesn't run with the default formats.
@pytest.mark.parametrize('sstable_format', ['me'])
async def test_generating_summary_does_not_populate_cache(manager: ScyllaClusterManager, object_storage, sstable_format):
    '''Opening an sstable of the "me" format whose Summary component is
    missing generates the Summary, by reading the whole Index component -
    which, like the rest of opening an sstable, doesn't populate the page
    cache.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': 'me'})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        assert cached_pages(cql) == []
        bucket = object_storage.get_resource().Bucket(object_storage.bucket_name)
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


async def test_compaction_evicts_compacted_sstables(manager: ScyllaClusterManager, object_storage):
    '''The cached pages of the sstables which compaction replaces, and
    deletes, are evicted from the page cache.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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


async def write_two_sstables(manager: ScyllaClusterManager, server, ks, table_options='', table='test'):
    '''Creates the table ks.table with two sstables - the second overwriting
    some of the rows of the first - which automatic compaction doesn't
    replace, and returns the data. The keyspace's other tables must have
    nothing to flush.'''
    data = await create_table(manager, server, ks, table_options, table=table)
    await manager.api.disable_autocompaction(server.ip_addr, ks)
    cql = manager.get_cql()
    update = cql.prepare(f'UPDATE {ks}.{table} SET v = ? WHERE p = ?')
    for p in range(0, 400, 10):
        data[p] = f'updated {p}'
        await cql.run_async(update, [data[p], p])
    await manager.api.flush_keyspace(server.ip_addr, ks)
    return data


async def test_compaction_keeps_cached_data(manager: ScyllaClusterManager, object_storage):
    '''When compaction rewrites sstables whose data was cached, it copies to
    the cache the pages of the sstable it writes which hold that data, so the
    data stays cached after the compacted sstables, and their pages, are
    deleted - and only that data: compaction copies only a few pages. The
    copied pages have the last hit of the pages which they were copied from.'''
    # The test checks the hits of the Data pages, so they are recorded exactly
    # (see record_hits_exactly()).
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    await record_hits_exactly(manager, [server])
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await write_two_sstables(manager, server, ks)
        # Read a row twice: the first read caches its pages, and the second
        # records their hits.
        for _ in range(2):
            await manager.api.drop_sstable_caches(server.ip_addr)
            assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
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


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
async def test_compaction_keeps_cached_index(manager: ScyllaClusterManager, object_storage, sstable_format):
    '''Compaction copies to the cache the index pages which a point read of
    cached data needs, as well as its data pages, so after the compaction,
    reading the data again sends no request to the object store.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': sstable_format})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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
async def test_compaction_cache_errors(manager: ScyllaClusterManager, object_storage):
    '''A failure to find which data of the compacted sstables was cached
    doesn't fail the compaction, which then copies nothing to the cache - nor
    does a failure to copy the pages of its output to the cache, nor a
    failure to copy the pages of a flush which caches its pages, nor a
    failure to add the sstables to which the flush copied its pages.'''
    # One shard: the line which the cache logs when the option of a table
    # changes is logged by shard 0, so that every shard has the new value
    # after it is logged.
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    log = await manager.server_open_log(server.server_id)
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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

        # Check that so does a flush which caches its pages.
        mark = await log.mark()
        await cql.run_async(f'ALTER TABLE {ks}.test WITH object_storage_page_cache_populate_on_flush = true')
        await log.wait_for(f'Caching on flush to the object storage page cache is enabled for {ks}.test',
                           from_mark=mark, timeout=60)
        data[17] = 'flushed'
        await cql.run_async(f"UPDATE {ks}.test SET v = 'flushed' WHERE p = 17")
        await manager.api.flush_keyspace(server.ip_addr, ks)
        assert cached_pages(cql) == []
        assert await page_cache_metric(manager, server, 'errors', {'operation': 'flush'}) > 0
        await manager.api.disable_injection(server.ip_addr, 'object_storage_page_cache_put_page')

        # Check that so does a flush which fails to add the sstables to which
        # it copied its pages.
        errors = await page_cache_metric(manager, server, 'errors', {'operation': 'flush'})
        await manager.api.enable_injection(server.ip_addr, 'object_storage_page_cache_copy_finish', one_shot=False)
        data[27] = 'flushed again'
        await cql.run_async(f"UPDATE {ks}.test SET v = 'flushed again' WHERE p = 27")
        await manager.api.flush_keyspace(server.ip_addr, ks)
        await manager.api.disable_injection(server.ip_addr, 'object_storage_page_cache_copy_finish')
        assert cached_pages(cql) == []
        assert await page_cache_metric(manager, server, 'errors', {'operation': 'flush'}) > errors
        assert scan(cql, ks) == data


def table_variants(tmp_path, encryption=True):
    '''The options of the tables on which a test runs, by the tables' names:
    the data, the index and the cache's pages are different for compressed
    and uncompressed sstables, and for encrypted ones - in which the cache's
    pages are the encryption's 4 KiB blocks, which hold parts of several
    compressed chunks. The variants are tables of one node, so the test
    starts a node, and waits for its compactions, once for all of them.'''
    uncompressed = "compression = {'sstable_compression': ''}"
    variants = {'compressed': '', 'uncompressed': f'WITH {uncompressed}'}
    if encryption:
        encrypted = ("scylla_encryption_options = {'key_provider': 'LocalFileSystemKeyProviderFactory', "
                     f"'secret_key_file': '{tmp_path / 'secret_key'}'}}")
        variants |= {'encrypted': f'WITH {encrypted}', 'uncompressed_encrypted': f'WITH {uncompressed} AND {encrypted}'}
    return variants


async def wait_for_deletions(cql):
    '''Waits until the sstables which were removed - by a compaction, for
    example - are deleted. An sstable is deleted only after its last user is
    done with it, which may happen some time after the operation which removed
    it, and deleting it sends a read request to the object store (to list its
    objects' references), after its pages are evicted. Its entry in the
    sstables registry, which the operation marked "removing", is deleted last.'''
    async def deleted():
        statuses = {row.status for row in cql.execute('SELECT status FROM system.sstables')}
        return True if 'removing' not in statuses else None
    await wait_for(deleted, time.time() + 60)


async def check_no_requests(manager: ScyllaClusterManager, server, object_storage, read):
    '''Drops the in-memory caches - the row cache, and the sstables' caches of
    their index - so they can't serve read() instead of the page cache, and
    checks that read() - which checks what it reads - sends no request to the
    object store.'''
    await manager.api.drop_sstable_caches(server.ip_addr)
    await wait_for_deletions(manager.get_cql())
    requests_before = await read_requests(manager, server, object_storage)
    read()
    assert await read_requests(manager, server, object_storage) == requests_before


async def compact_and_wait_for_eviction(manager: ScyllaClusterManager, server, ks):
    '''Compacts the keyspace, and waits until the pages of the compacted
    sstables are evicted, so they can't serve reads.'''
    cql = manager.get_cql()
    compacted = cached_sstables(cql)
    await manager.api.keyspace_compaction(server.ip_addr, ks)
    await wait_for_eviction(cql, compacted)


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
async def test_compaction_resistant_caching(manager: ScyllaClusterManager, object_storage, tmp_path, sstable_format):
    '''Compaction-resistant caching, end to end: rows which were read from two
    sstables are cached, so reading them again sends no request to the object
    store - and after the two sstables are compacted, and their pages
    evicted, reading the rows still sends no request, because compaction
    copied the pages of their data and index to the cache. The data, the
    index and the cache's pages are different for compressed and
    uncompressed sstables, for encrypted ones (see table_variants()), and for
    the "me" format, with the Index component, and the BTI ("ms") format,
    with the Partitions and Rows components.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': sstable_format})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = {}
        for table, table_options in table_variants(tmp_path).items():
            data[table] = await write_two_sstables(manager, server, ks, table_options, table)

        def reader(table):
            def read():
                # Row 17 is only in the first sstable, and row 20 in both.
                for p in [17, 20]:
                    assert cql.execute(f'SELECT v FROM {ks}.{table} WHERE p = {p}').one().v == data[table][p]
            return read

        # Check that the rows, once read, are read again from the cache.
        await manager.api.drop_sstable_caches(server.ip_addr)
        for table in data:
            reader(table)()
        for table in data:
            await check_no_requests(manager, server, object_storage, reader(table))

        # Check that they are still read from the cache after a compaction.
        await compact_and_wait_for_eviction(manager, server, ks)
        for table in data:
            await check_no_requests(manager, server, object_storage, reader(table))
        for table in data:
            assert scan(cql, ks, table) == data[table]
        # Check that the encrypted variants are indeed encrypted: unlike the
        # Data of the uncompressed table, theirs doesn't hold the values as
        # plaintext.
        for table in ['uncompressed', 'encrypted', 'uncompressed_encrypted']:
            stored = [object_bytes(object_storage, sstable, 'Data') for sstable in table_sstables(cql, ks, table)]
            assert marker_in(stored) == (table == 'uncompressed'), table


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
async def test_compaction_resistant_caching_wide_partition(manager: ScyllaClusterManager, object_storage, sstable_format):
    '''Rows of a wide partition, which a read finds through the partition's
    row index - in the Index component of "me" sstables, and in the Rows
    component of BTI sstables - are still read from the cache after a
    compaction.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': sstable_format})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        rows = await create_wide_partition(manager, server, ks)
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        # A second sstable, overwriting some of the rows.
        update = cql.prepare(f'UPDATE {ks}.test SET v = ? WHERE p = 0 AND c = ?')
        for c in range(0, len(rows), 10):
            rows[c] = (c, f'updated {c}')
            await cql.run_async(update, [rows[c][1], c])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        def read():
            read_rows(cql, ks, [rows[123], rows[200]])
        await manager.api.drop_sstable_caches(server.ip_addr)
        read()
        await check_no_requests(manager, server, object_storage, read)
        await compact_and_wait_for_eviction(manager, server, ks)
        await check_no_requests(manager, server, object_storage, read)
        assert read_partition(cql, ks) == rows


async def test_compaction_resistant_caching_overwrite(manager: ScyllaClusterManager, object_storage):
    '''A row which was read, and then overwritten - in an sstable which was
    never read - is read from the cache after a compaction merges the two
    sstables: its new version is in the range of keys which was cached, so
    compaction copies it to the cache too.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data[17]
        data[17] = 'overwritten'
        await cql.run_async(f"UPDATE {ks}.test SET v = 'overwritten' WHERE p = 17")
        await manager.api.flush_keyspace(server.ip_addr, ks)

        def read():
            assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == 'overwritten'
        await compact_and_wait_for_eviction(manager, server, ks)
        await check_no_requests(manager, server, object_storage, read)


async def test_compaction_resistant_caching_scan(manager: ScyllaClusterManager, object_storage):
    '''A table which was all cached stays all cached after a compaction: a
    scan after it sends no request. Unlike the point reads of the other
    tests, which check that the pages of a few rows are copied, a scan
    checks that no page is missed when all of them are hot - the last page of
    each component, and every page of the index.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await write_two_sstables(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        def read():
            assert scan(cql, ks) == data
        await compact_and_wait_for_eviction(manager, server, ks)
        await check_no_requests(manager, server, object_storage, read)


async def test_compaction_resistant_caching_incremental(manager: ScyllaClusterManager, object_storage):
    '''Incremental compaction of a run of sstables replaces the input
    sstables which it exhausted - and so evicts their pages - while it is
    still writing its output. Data which was cached in all of the run's
    sstables stays cached.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    await manager.api.set_logger_level(server.ip_addr, 'compaction', 'debug')
    cql = manager.get_cql()
    # A single tablet, so that all of the data is compacted together.
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        # About 4 MB of uncompressed rows of 1 KB, which compaction writes in
        # runs of sstables of 1 MB.
        table_options = ("WITH compression = {'sstable_compression': ''}"
                         " AND compaction = {'class': 'IncrementalCompactionStrategy', 'sstable_size_in_mb': 1}")
        data = await create_table(manager, server, ks, table_options, rows=4000)
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        # Compact the table into a run of several sstables, and write another
        # sstable, overwriting some of the rows.
        await manager.api.keyspace_compaction(server.ip_addr, ks)
        update = cql.prepare(f'UPDATE {ks}.test SET v = ? WHERE p = ?')
        for p in range(0, 4000, 10):
            data[p] = f'updated {p}'
            await cql.run_async(update, [data[p], p])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        def read():
            # Rows in different sstables of the run, some overwritten.
            for p in [17, 1500, 2600, 3990]:
                assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = {p}').one().v == data[p]

        await manager.api.drop_sstable_caches(server.ip_addr)
        read()
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        await compact_and_wait_for_eviction(manager, server, ks)
        # Check that the compaction replaced some of its inputs early.
        assert await log.grep('Replacing earlier exhausted sstable', from_mark=mark)
        await check_no_requests(manager, server, object_storage, read)
        assert scan(cql, ks) == data


async def write_in_batches(cql, statement, rows, batch=50):
    '''Writes the rows - each a list of the values of the prepared statement
    - in unlogged batches of up to batch rows, which is much faster than
    writing them one by one, and writes the same data.'''
    batches = []
    for i in range(0, len(rows), batch):
        b = BatchStatement(batch_type=BatchType.UNLOGGED)
        for row in rows[i:i + batch]:
            b.add(statement, row)
        batches.append(b)
    for i in range(0, len(batches), 20):
        await asyncio.gather(*[cql.run_async(b) for b in batches[i:i + 20]])


async def insert_rows(cql, ks, rows, table='test'):
    '''Writes the rows {p: v} into ks.table.'''
    insert = cql.prepare(f'INSERT INTO {ks}.{table} (p, v) VALUES (?, ?)')
    await write_in_batches(cql, insert, [[p, v] for p, v in rows.items()])


def copied_and_total_pages(cql, object_storage, sstable, component):
    '''The number of cached pages of the component of the sstable - which
    compaction copied - and the number of 4 KiB pages it has (a lower bound
    for a compressed Data component, whose chunks are smaller).'''
    copied = sum(1 for sst, comp, _ in cached_pages(cql) if sst == sstable and comp == component)
    total = (len(object_bytes(object_storage, sstable, component)) + 4095) // 4096
    return copied, total


# Why the following tests: in the other tests, the sstables are so small that
# most of their components - certainly their index - have one page, or two.
# In such a tiny sstable, even a badly broken way of finding which pages of
# the output hold the cached data can work by accident: copying all of the
# pages, or the page next to the right one, or none of the index's inner
# nodes, all copy the one page there is, and the reads after the compaction
# find everything they need. So these tests use sstables whose components
# span many pages - and whose tries have several levels - and check both
# that reads after the compaction need no request, and that compaction
# copied only a few of the pages.


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
async def test_compaction_resistant_caching_many_pages(manager: ScyllaClusterManager, object_storage, tmp_path, sstable_format):
    '''Compaction-resistant caching of a few rows of a table of many small
    partitions, whose Data has hundreds of pages and whose index - the Index
    component of "me" sstables, or the Partitions trie of BTI sstables - has
    many pages: the reads after the compaction need no request, and the
    compaction copied only a few of the pages (see above). It is repeated
    for compressed Data, whose pages are its compressed chunks, of different
    sizes, which the output finds as it writes them; uncompressed Data, in
    4 KiB pages; and encrypted Data, in 4 KiB pages of the compressed data,
    each of which holds parts of several chunks (see table_variants()).'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': sstable_format})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        tables = table_variants(tmp_path)
        for table, table_options in tables.items():
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY, v text) {table_options}')
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        rand = random.Random(1)
        data = {p: rand.randbytes(20).hex() for p in range(50000)}
        await asyncio.gather(*[insert_rows(cql, ks, data, table) for table in tables])
        await manager.api.flush_keyspace(server.ip_addr, ks)
        # A second sstable, overwriting some of the rows.
        overwrites = {p: f'updated {p}' for p in range(0, 50000, 100)}
        data.update(overwrites)
        await asyncio.gather(*[insert_rows(cql, ks, overwrites, table) for table in tables])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        keys = [17, 12345, 30000, 49999]

        def reader(table):
            def read():
                for p in keys:
                    assert cql.execute(f'SELECT v FROM {ks}.{table} WHERE p = {p}').one().v == data[p]
            return read

        await manager.api.drop_sstable_caches(server.ip_addr)
        for table in tables:
            reader(table)()
        await compact_and_wait_for_eviction(manager, server, ks)
        outputs = set()
        for table in tables:
            await check_no_requests(manager, server, object_storage, reader(table))
            # Check that compaction copied only a few pages of the output's
            # components - those which hold the rows which were read, and the
            # index which leads to them - while each component has many pages.
            [output] = cached_sstables(cql) & table_sstables(cql, ks, table)
            outputs.add(output)
            index = 'Index' if sstable_format == 'me' else 'Partitions'
            for component, max_copied in [('Data', 6 * len(keys)), (index, 4 * len(keys))]:
                copied, total = copied_and_total_pages(cql, object_storage, output, component)
                assert 0 < copied <= max_copied, (table, component)
                assert total >= 5 * max_copied, (table, component)
        assert cached_sstables(cql) == outputs


def cached_pages_by_component(cql, sstables):
    '''The number of cached pages of each component of the given sstables.'''
    counts = {}
    for sst, component, _ in cached_pages(cql):
        if sst in sstables:
            counts[component] = counts.get(component, 0) + 1
    return counts


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
async def test_compaction_resistant_caching_copies_no_more(manager: ScyllaClusterManager, object_storage, tmp_path, sstable_format):
    '''The opposite of the tests above: compaction doesn't copy to the cache
    data which wasn't cached. A single row is read from a table of many
    small partitions, so only a page or two of each of the input sstable's
    components is cached - and after the compaction, the output has at most
    two pages more of each component cached: the data of the input's cached
    page, which the output splits differently into pages, may span three of
    its pages - with the other input's rows among it, and the rest of the
    partition which starts at the end of the page - and the Index, which is
    copied by the intervals between the Summary's entries, as a read reads
    it, may need two of the output's intervals where the input's read read
    one. Where the boundaries fall depends on the size of the rows, which
    depends on their timestamps. For compressed and uncompressed sstables
    (see table_variants()).'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': sstable_format})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        tables = table_variants(tmp_path, encryption=False)
        for table, table_options in tables.items():
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY, v text) {table_options}')
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        rand = random.Random(1)
        data = {p: rand.randbytes(20).hex() for p in range(50000)}
        await asyncio.gather(*[insert_rows(cql, ks, data, table) for table in tables])
        await manager.api.flush_keyspace(server.ip_addr, ks)
        # A second sstable, which is never read, so has nothing cached.
        overwrites = {p: f'updated {p}' for p in range(0, 50000, 100)}
        data.update(overwrites)
        await asyncio.gather(*[insert_rows(cql, ks, overwrites, table) for table in tables])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        def reader(table):
            def read():
                assert cql.execute(f'SELECT v FROM {ks}.{table} WHERE p = 12345').one().v == data[12345]
            return read

        await manager.api.drop_sstable_caches(server.ip_addr)
        cached_before = {}
        for table in tables:
            reader(table)()
            inputs = cached_sstables(cql) & table_sstables(cql, ks, table)
            cached_before[table] = cached_pages_by_component(cql, inputs)
        await compact_and_wait_for_eviction(manager, server, ks)
        outputs = set()
        for table in tables:
            [output] = cached_sstables(cql) & table_sstables(cql, ks, table)
            outputs.add(output)
            cached_after = cached_pages_by_component(cql, {output})
            # Check that each component of the output has at most two pages
            # more cached than the input had (see above), and that it has the
            # row's Data cached.
            assert cached_after.get('Data', 0) > 0, table
            for component, count in cached_after.items():
                assert count <= cached_before[table].get(component, 0) + 2, (table, component, cached_before[table], cached_after)
            await check_no_requests(manager, server, object_storage, reader(table))
        assert cached_sstables(cql) == outputs


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
async def test_compaction_resistant_caching_many_index_blocks(manager: ScyllaClusterManager, object_storage, tmp_path, sstable_format):
    '''Compaction-resistant caching of a few rows of a wide partition, whose
    Data has thousands of pages, with many blocks in its row index - the
    Rows trie of BTI sstables, or the promoted index in the Index component
    of "me" sstables - which span a dozen pages or more: the reads after the
    compaction need no request, and the compaction copied only a few of the
    pages (see above). For each of the variants of table_variants().'''
    config = page_cache_config(object_storage) | {'sstable_format': sstable_format, 'column_index_size_in_kb': 1}
    server = await manager.server_add(config=config)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        tables = table_variants(tmp_path)
        for table, table_options in tables.items():
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p int, c int, v text, PRIMARY KEY (p, c)) {table_options}')
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        rand = random.Random(1)
        rows = [(c, rand.randbytes(500).hex()) for c in range(12000)]
        inserts = [cql.prepare(f'INSERT INTO {ks}.{table} (p, c, v) VALUES (0, ?, ?)') for table in tables]
        await asyncio.gather(*[write_in_batches(cql, insert, [[c, v] for c, v in rows]) for insert in inserts])
        await manager.api.flush_keyspace(server.ip_addr, ks)
        for c in range(0, len(rows), 100):
            rows[c] = (c, f'updated {c}')
        updates = [cql.prepare(f'UPDATE {ks}.{table} SET v = ? WHERE p = 0 AND c = ?') for table in tables]
        await asyncio.gather(*[write_in_batches(cql, update, [[rows[c][1], c] for c in range(0, len(rows), 100)])
                               for update in updates])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        def reader(table):
            def read():
                read_rows(cql, ks, [rows[123], rows[6000], rows[11999]], table)
            return read

        await manager.api.drop_sstable_caches(server.ip_addr)
        for table in tables:
            reader(table)()
        await compact_and_wait_for_eviction(manager, server, ks)
        outputs = set()
        for table in tables:
            await check_no_requests(manager, server, object_storage, reader(table))
            # Check that compaction copied only a few pages of the output's
            # Data - those which hold the rows which were read - and of a BTI
            # sstable's Rows: the header of the partition's entry, and the
            # paths to the rows' blocks. (The Index of a "me" sstable is
            # copied by intervals of partitions, so the whole entry of a hot
            # partition is copied, with all of its promoted index.)
            [output] = cached_sstables(cql) & table_sstables(cql, ks, table)
            outputs.add(output)
            copied, total = copied_and_total_pages(cql, object_storage, output, 'Data')
            assert 0 < copied <= 18, table
            assert total >= 5 * 18, table
            if sstable_format != 'me':
                copied, total = copied_and_total_pages(cql, object_storage, output, 'Rows')
                assert 0 < copied <= 6, table
                assert total >= 2 * 6, table
        assert cached_sstables(cql) == outputs


async def write_wide_partition(manager: ScyllaClusterManager, server, ks, rows, value_bytes=500, static=False, table_options='', table='test'):
    '''Creates the table ks.table, with a static column if static, and writes
    to it a wide partition, p = 0, of the given number of rows, with
    random values of value_bytes bytes (as hex, so twice as many
    characters), in chunks, and then a second sstable which overwrites one
    of every 10 rows. Automatic compaction doesn't replace them. Returns the
    rows as a list of (c, v).'''
    cql = manager.get_cql()
    static_column = ', s text static' if static else ''
    await cql.run_async(f'CREATE TABLE {ks}.{table} (p int, c int, v text{static_column}, PRIMARY KEY (p, c)) {table_options}')
    await manager.api.disable_autocompaction(server.ip_addr, ks)
    if static:
        await cql.run_async(f"INSERT INTO {ks}.{table} (p, s) VALUES (0, 'static value')")
    insert = cql.prepare(f'INSERT INTO {ks}.{table} (p, c, v) VALUES (0, ?, ?)')
    rand = random.Random(1)
    data = [(c, rand.randbytes(value_bytes).hex()) for c in range(rows)]
    await execute_in_chunks(cql, insert, [[c, v] for c, v in data])
    await manager.api.flush_keyspace(server.ip_addr, ks)
    update = cql.prepare(f'UPDATE {ks}.{table} SET v = ? WHERE p = 0 AND c = ?')
    for c in range(0, rows, 10):
        data[c] = (c, f'updated {c}')
        await cql.run_async(update, [data[c][1], c])
    await manager.api.flush_keyspace(server.ip_addr, ks)
    return data


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
@pytest.mark.parametrize('index_block_kb', [1, 64])
async def test_compaction_resistant_caching_reversed_reads(manager: ScyllaClusterManager, object_storage, index_block_kb, sstable_format):
    '''Reversed reads of a few rows of a wide partition read whole blocks of
    the partition's row index - and the blocks of the compaction's output
    aren't those of its inputs - so compaction copies the whole blocks of
    the output which hold the rows, and reversed reads of the rows after
    the compaction send no request. With blocks of 1 KiB, smaller than a
    page, and of 64 KiB (the default), of many pages.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': sstable_format,
                                                                              'column_index_size_in_kb': index_block_kb})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        rows = await write_wide_partition(manager, server, ks, rows=2000)

        def read():
            for low, high in [(1195, 1205), (101, 103)]:
                result = [(row.c, row.v) for row in cql.execute(
                    f'SELECT c, v FROM {ks}.test WHERE p = 0 AND c >= {low} AND c <= {high} ORDER BY c DESC')]
                assert result == list(reversed(rows[low:high + 1]))

        await manager.api.drop_sstable_caches(server.ip_addr)
        read()
        await compact_and_wait_for_eviction(manager, server, ks)
        await check_no_requests(manager, server, object_storage, read)


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
async def test_compaction_resistant_caching_static_columns(manager: ScyllaClusterManager, object_storage, sstable_format):
    '''A read of a row of a wide partition with static columns reads the
    partition's static row, at its start, as well as the row's block, so
    compaction copies the pages with the static row too: reads of the rows
    after the compaction - forward and reversed - send no request.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': sstable_format})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        rows = await write_wide_partition(manager, server, ks, rows=2000, static=True)

        def read():
            select = cql.prepare(f'SELECT s, v FROM {ks}.test WHERE p = 0 AND c = ?')
            for c in [1500, 1234, 1901]:
                row = cql.execute(select, [c]).one()
                assert (row.s, row.v) == ('static value', rows[c][1])
            result = [(row.s, row.c) for row in cql.execute(
                f'SELECT s, c FROM {ks}.test WHERE p = 0 AND c >= 1700 AND c <= 1702 ORDER BY c DESC')]
            assert result == [('static value', c) for c in [1702, 1701, 1700]]

        await manager.api.drop_sstable_caches(server.ip_addr)
        read()
        await check_no_requests(manager, server, object_storage, read)
        await compact_and_wait_for_eviction(manager, server, ks)
        # The read has one reversed read.
        await check_no_requests(manager, server, object_storage, read)


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
async def test_compaction_resistant_caching_default_index_blocks(manager: ScyllaClusterManager, object_storage, sstable_format):
    '''With the default blocks of 64 KiB in a wide partition's row index -
    16 pages - compaction copies the blocks which hold the rows which were
    read, but not much more: reads of the rows after the compaction send no
    request, and the copied pages of the Data are about those of one block
    for each row.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': sstable_format})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        rows = await write_wide_partition(manager, server, ks, rows=12000)
        keys = [1234, 6001, 11999]

        def read():
            read_rows(cql, ks, [rows[c] for c in keys])

        await manager.api.drop_sstable_caches(server.ip_addr)
        read()
        inputs = cached_sstables(cql)
        cached_before = cached_pages_by_component(cql, inputs).get('Data', 0)
        await compact_and_wait_for_eviction(manager, server, ks)
        await check_no_requests(manager, server, object_storage, read)
        [output] = cached_sstables(cql)
        copied, total = copied_and_total_pages(cql, object_storage, output, 'Data')
        # The reads cached about a block for each row, and more, which they
        # read ahead. Check that compaction copied about as much - at most a
        # block more for each row: a block of 64 KiB spans 16 pages, or 17,
        # and the page with the start of the next row after the block.
        assert 0 < copied <= cached_before + len(keys) * 18
        assert total >= 10 * (cached_before + len(keys) * 18)


@pytest.mark.parametrize('sstable_format', ['me', 'mt', 'mu'])
async def test_compaction_resistant_caching_large_rows(manager: ScyllaClusterManager, object_storage, sstable_format):
    '''Rows larger than a page (20 KB): rows which were read before a
    compaction are read after it from the cache.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': sstable_format})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        rows = await write_wide_partition(manager, server, ks, rows=200, value_bytes=10000)
        keys = [17, 120, 199]

        def read():
            read_rows(cql, ks, [rows[c] for c in keys])

        await manager.api.drop_sstable_caches(server.ip_addr)
        read()
        await compact_and_wait_for_eviction(manager, server, ks)
        await check_no_requests(manager, server, object_storage, read)


@pytest.mark.parametrize('tombstone_gc', ['disabled', 'immediate'])
async def test_compaction_resistant_caching_tombstones(manager: ScyllaClusterManager, object_storage, tombstone_gc):
    '''Deleted and expired data - a deleted partition, a deleted row, a range
    of deleted rows, a row which was read and then deleted, and a row and a
    partition whose TTL expired - which was read before a compaction is read
    after it from the cache: both when the compaction keeps the tombstones
    (tombstone_gc disabled), which the reads then read, and when it purges
    them, with the data which they delete (immediate), so that the reads
    don't find the data which was there.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (p int, c int, v text, PRIMARY KEY (p, c)) "
                            f"WITH tombstone_gc = {{'mode': '{tombstone_gc}'}}")
        await manager.api.disable_autocompaction(server.ip_addr, ks)
        insert = cql.prepare(f'INSERT INTO {ks}.test (p, c, v) VALUES (?, ?, ?)')
        rand = random.Random(1)
        await execute_in_chunks(cql, insert, [[p, c, rand.randbytes(100).hex()] for p in range(100) for c in range(20)])
        await cql.run_async(f'DELETE FROM {ks}.test WHERE p = 17')
        await cql.run_async(f'DELETE FROM {ks}.test WHERE p = 18 AND c = 5')
        await cql.run_async(f'DELETE FROM {ks}.test WHERE p = 19 AND c >= 3 AND c <= 9')
        # A row of a partition, and a whole partition, which expire in a
        # second - while the test reads them, and writes another sstable.
        await cql.run_async(f"INSERT INTO {ks}.test (p, c, v) VALUES (21, 3, 'expiring') USING TTL 1")
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (p, c, v) VALUES (150, {c}, 'expiring') USING TTL 1")
                               for c in range(20)])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        def read_deleted():
            assert list(cql.execute(f'SELECT * FROM {ks}.test WHERE p = 17')) == []
            assert list(cql.execute(f'SELECT * FROM {ks}.test WHERE p = 18 AND c = 5')) == []
            assert list(cql.execute(f'SELECT * FROM {ks}.test WHERE p = 19 AND c >= 4 AND c <= 8')) == []

        await manager.api.drop_sstable_caches(server.ip_addr)
        read_deleted()
        assert len(list(cql.execute(f'SELECT * FROM {ks}.test WHERE p = 20'))) == 20
        # The expiring rows may already have expired.
        cql.execute(f'SELECT * FROM {ks}.test WHERE p = 21')
        cql.execute(f'SELECT * FROM {ks}.test WHERE p = 150')
        # Delete a row which was read, in a second sstable.
        await cql.run_async(f'DELETE FROM {ks}.test WHERE p = 20 AND c = 7')
        deleted_at = time.time()
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # Wait for the expiring rows to expire - and for a second after the
        # deletion: deletion times are in seconds, and with tombstone_gc
        # 'immediate', a tombstone is purged only if it was deleted before
        # the second in which the compaction runs. The expiring rows were
        # written before the deletion, so they may expire in its second.
        async def expired():
            return True if time.time() >= deleted_at + 1 and not list(cql.execute(f'SELECT * FROM {ks}.test WHERE p = 150')) else None
        await wait_for(expired, time.time() + 60, period=0.1)

        def read():
            read_deleted()
            assert [row.c for row in cql.execute(f'SELECT c FROM {ks}.test WHERE p = 20')] == [c for c in range(20) if c != 7]
            assert [row.c for row in cql.execute(f'SELECT c FROM {ks}.test WHERE p = 21')] == [c for c in range(20) if c != 3]
            assert list(cql.execute(f'SELECT * FROM {ks}.test WHERE p = 150')) == []

        await compact_and_wait_for_eviction(manager, server, ks)
        await check_no_requests(manager, server, object_storage, read)

        # Check that the compaction kept the tombstones and the expired data,
        # or purged them, so that the reads above read what they should have.
        def sstable_rows(p):
            return {(f.mutation_fragment_kind, f.c) for f in cql.execute(
                f"SELECT * FROM MUTATION_FRAGMENTS({ks}.test) WHERE p = {p} AND mutation_source > 'sstable:'")}
        kept = tombstone_gc == 'disabled'
        assert bool(sstable_rows(17)) == kept
        assert (('clustering row', 7) in sstable_rows(20)) == kept
        assert (('clustering row', 3) in sstable_rows(21)) == kept
        assert bool(sstable_rows(150)) == kept


async def test_compaction_resistant_caching_large_chunks(manager: ScyllaClusterManager, object_storage):
    '''With compression chunks of 64 KiB - so a point read caches a whole
    chunk of many rows - rows which were read before a compaction are read
    after it from the cache.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        table_options = "WITH compression = {'sstable_compression': 'LZ4Compressor', 'chunk_length_in_kb': 64}"
        data = await write_two_sstables(manager, server, ks, table_options)

        def read():
            for p in [17, 20, 333]:
                assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = {p}').one().v == data[p]

        await manager.api.drop_sstable_caches(server.ip_addr)
        read()
        await compact_and_wait_for_eviction(manager, server, ks)
        await check_no_requests(manager, server, object_storage, read)


async def test_compaction_resistant_caching_format_change(manager: ScyllaClusterManager, object_storage, sstable_format):
    '''After the sstable format changes from "me" to a BTI format (the test's
    sstable_format, "mt" or "mu"), compaction rewrites "me" sstables, which
    have an Index component, as BTI sstables, which have Partitions and Rows
    components instead: rows which were read from the "me" sstables are read
    after the compaction from the cache, so it copied the pages of the new
    kind of index which reading them needs.'''
    server = await manager.server_add(config=page_cache_config(object_storage) | {'sstable_format': 'me'})
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await write_two_sstables(manager, server, ks)

        def read():
            for p in [17, 20, 333]:
                assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = {p}').one().v == data[p]

        await manager.api.drop_sstable_caches(server.ip_addr)
        read()
        assert 'Index' in {component for _, component, _ in cached_pages(cql)}
        cql.execute(f"UPDATE system.config SET value = '{sstable_format}' WHERE name = 'sstable_format'")
        await compact_and_wait_for_eviction(manager, server, ks)
        # Check that the compaction wrote BTI sstables.
        components = {component for _, component, _ in cached_pages(cql)}
        assert 'Partitions' in components and 'Index' not in components
        await check_no_requests(manager, server, object_storage, read)


async def test_compaction_resistant_caching_tablet_split(manager: ScyllaClusterManager, object_storage):
    '''Splitting a tablet rewrites its sstables, with a compaction which
    writes an sstable for each new tablet: rows which were read before the
    split are read after it from the cache.'''
    # One shard, so the load balancer can't move a tablet to another shard
    # - reading its sstables - while the test counts requests.
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        data = await write_two_sstables(manager, server, ks)

        def read():
            for p in [17, 20, 333, 101]:
                assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = {p}').one().v == data[p]

        await manager.api.drop_sstable_caches(server.ip_addr)
        read()
        before = cached_sstables(cql)
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")

        async def split():
            return True if await get_tablet_count(manager, server, ks, 'test') >= 2 else None
        await wait_for(split, time.time() + 120)
        await wait_for_eviction(cql, before)
        assert len(cached_sstables(cql)) >= 2
        await check_no_requests(manager, server, object_storage, read)
        assert scan(cql, ks) == data


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_compaction_resistant_caching_aborted_compaction(manager: ScyllaClusterManager, object_storage):
    '''A compaction which is stopped while it copies pages to the cache
    leaves no pages of its output in the cache, but keeps those of its
    inputs, and a later compaction copies them.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        data = await write_two_sstables(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        inputs = cached_sstables(cql)

        # Pause the compaction while it copies a page, stop it, and then let
        # it continue - and stop. (Stopping a compaction waits until it
        # stops.)
        injection = 'object_storage_page_cache_compaction_copy'
        await manager.api.enable_injection(server.ip_addr, injection, one_shot=False)
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        compaction = asyncio.create_task(manager.api.keyspace_compaction(server.ip_addr, ks))
        stop = None
        try:
            await manager.api.wait_for_injection_enter(server.ip_addr, injection)
            stop = asyncio.create_task(manager.api.stop_compaction(server.ip_addr, 'COMPACTION'))
            await log.wait_for(f'Stopping .* compactions for table {ks}.test .* due to user request', from_mark=mark, timeout=60)
        finally:
            # Also when a check fails, let the compaction continue, and wait
            # for it.
            await manager.api.disable_injection(server.ip_addr, injection)
            await manager.api.message_injection(server.ip_addr, injection)
            if stop:
                await stop
            await compaction
        assert await log.grep('Compacting of .* interrupted due to: Compaction for .* was stopped', from_mark=mark)

        # Check that the pages of the abandoned output were evicted with it,
        # and that the inputs' pages are all still cached.
        async def only_inputs():
            return True if cached_sstables(cql) <= inputs else None
        await wait_for(only_inputs, time.time() + 60)
        def read():
            assert scan(cql, ks) == data
        await check_no_requests(manager, server, object_storage, read)

        # Check that a compaction which isn't stopped keeps the cache.
        await compact_and_wait_for_eviction(manager, server, ks)
        await check_no_requests(manager, server, object_storage, read)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_compaction_resistant_caching_reads_during_compaction(manager: ScyllaClusterManager, object_storage):
    '''Reads while a compaction copies pages - of rows which were cached
    before the compaction, and of rows which weren't - read the compacted
    sstables without waiting for the compaction, and the rows which were
    cached before it are still cached after it. (Whether a row which was
    first read during the compaction is copied depends on whether the
    compaction had already passed it; if it had, the row's next read caches
    it again.)'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, initial_tablets=1, disk_cache='pages')) as ks:
        data = await write_two_sstables(manager, server, ks)

        def read(keys):
            for p in keys:
                assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = {p}').one().v == data[p]

        cached_before = [17, 20]
        read_during = [101, 333]
        await manager.api.drop_sstable_caches(server.ip_addr)
        read(cached_before)
        compacted = cached_sstables(cql)

        # Pause the compaction while it copies a page, and read meanwhile.
        injection = 'object_storage_page_cache_compaction_copy'
        await manager.api.enable_injection(server.ip_addr, injection, one_shot=False)
        compaction = asyncio.create_task(manager.api.keyspace_compaction(server.ip_addr, ks))
        try:
            await manager.api.wait_for_injection_enter(server.ip_addr, injection)
            await manager.api.drop_sstable_caches(server.ip_addr)
            read(cached_before + read_during)
        finally:
            # Also when a check fails, let the compaction continue, and wait
            # for it.
            await manager.api.disable_injection(server.ip_addr, injection)
            await manager.api.message_injection(server.ip_addr, injection)
            await compaction
        await wait_for_eviction(cql, compacted)

        # Check that the rows which were cached before the compaction are
        # read from the cache after it, and that the others are cached again
        # by their next read, if the compaction didn't copy them.
        await check_no_requests(manager, server, object_storage, lambda: read(cached_before))
        read(read_during)
        await check_no_requests(manager, server, object_storage, lambda: read(cached_before + read_during))


async def test_drop_table_evicts_its_sstables(manager: ScyllaClusterManager, object_storage):
    '''Dropping a table evicts the cached pages of all its sstables from the
    page cache - but not the cached pages of another table.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks1, \
               new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks2:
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


async def test_truncate_evicts_sstables(manager: ScyllaClusterManager, object_storage):
    '''Truncating a table evicts the cached pages of all its sstables from
    the page cache.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        sstables = cached_sstables(cql)
        assert sstables

        await cql.run_async(f'TRUNCATE TABLE {ks}.test')
        await wait_for_eviction(cql, sstables)
        assert scan(cql, ks) == {}


async def test_intranode_migration_copies_pages(manager: ScyllaClusterManager, object_storage):
    '''When a tablet moves between shards of the same node, its sstables keep
    their objects, and their sstable_id, so the pages which the old shard
    cached are still useful: they are copied to the new shard's cache - with
    the times they were last hit - and evicted from the old shard's cache.'''
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '2'])
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks, "WITH tablets = {'min_tablet_count': 1}")
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        host, src_shard = await get_tablet_replica(manager, server, ks, 'test', 0)
        pages = cached_pages_with_shard(cql)
        assert pages and all(shard == src_shard for shard, _, _, _ in pages)
        # Scan again, to record the hits of the cached pages.
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        hits = page_hits_with_shard(cql)
        assert hits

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
        def read():
            assert scan(cql, ks) == data
        await check_no_requests(manager, server, object_storage, read)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_intranode_migration_copies_pages_of_sstables_compacted_meanwhile(manager: ScyllaClusterManager, object_storage):
    '''When a tablet moves between shards of the same node, the pages which
    the old shard cached for its sstables are copied to the new shard after the
    sstables are cloned. A compaction on the old shard which ends in between
    deletes the sstables there - but they are kept, with their pages, until the
    copy is done, so the clones still get the pages.'''
    # Reproduces a bug where the compaction's deletion evicted the pages
    # before they were copied, so the clones, and the sstables which
    # compaction wrote from them on the new shard, were never cached.
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '2'])
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await write_two_sstables(manager, server, ks, "WITH tablets = {'min_tablet_count': 1}")
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        host, src_shard = await get_tablet_replica(manager, server, ks, 'test', 0)
        pages = cached_pages_with_shard(cql)
        assert pages and all(shard == src_shard for shard, _, _, _ in pages)
        dst_shard = 1 - src_shard

        compaction_injection = 'object_storage_page_cache_compaction_copy'
        copy_injection = 'object_storage_page_cache_copy_page'
        compaction = None
        migration = None
        try:
            # Pause a compaction of the tablet's two sstables while it copies
            # a page, before it replaces them...
            await manager.api.enable_injection(server.ip_addr, compaction_injection, one_shot=False)
            compaction = asyncio.create_task(manager.api.keyspace_compaction(server.ip_addr, ks))
            await manager.api.wait_for_injection_enter(server.ip_addr, compaction_injection)
            # ...move the tablet, which clones the two sstables, and pause the
            # copy of their pages to the new shard...
            await manager.api.enable_injection(server.ip_addr, copy_injection, one_shot=False)
            migration = asyncio.create_task(manager.api.move_tablet(server.ip_addr, ks, 'test', host, src_shard, host, dst_shard, 0))
            await manager.api.wait_for_injection_enter(server.ip_addr, copy_injection)
            # ...and let the compaction end, deleting the two sstables on the
            # old shard.
            await manager.api.disable_injection(server.ip_addr, compaction_injection)
            await manager.api.message_injection(server.ip_addr, compaction_injection)
            await compaction
            # Check that the old shard still has the pages of the two
            # sstables, which the copy hasn't copied yet.
            assert set(pages) <= set(cached_pages_with_shard(cql))
        finally:
            # Also when a check fails, let the compaction and the copy
            # continue, and wait for them.
            await manager.api.disable_injection(server.ip_addr, compaction_injection)
            await manager.api.message_injection(server.ip_addr, compaction_injection)
            await manager.api.disable_injection(server.ip_addr, copy_injection)
            await manager.api.message_injection(server.ip_addr, copy_injection)
            for task in (compaction, migration):
                if task:
                    await task

        # Check that all the pages moved to the new shard: the old sstables,
        # and the compaction's output, and their pages on the old shard, are
        # deleted once the migration released them.
        moved_pages = sorted((dst_shard, sstable, component, offset) for _, sstable, component, offset in pages)
        async def pages_moved():
            return True if cached_pages_with_shard(cql) == moved_pages else None
        await wait_for(pages_moved, time.time() + 60)

        # Check that a scan, on the new shard, reads everything from the cache.
        def read():
            assert scan(cql, ks) == data
        await check_no_requests(manager, server, object_storage, read)


async def test_migration_to_another_node_evicts_pages(manager: ScyllaClusterManager, object_storage):
    '''When a tablet moves to another node, the old node evicts the pages
    which it cached for the tablet's sstables - although the new node shares
    their objects. The new node's cache starts empty, and its reads populate
    it.'''
    servers = [await manager.server_add(config=page_cache_config(object_storage)) for _ in range(2)]
    await manager.disable_tablet_balancing()
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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


async def test_hits(manager: ScyllaClusterManager, object_storage):
    '''The page cache records when each cached page was last hit - read from
    the cache by a read which may populate it - but only once in each
    eviction pass. Caching a page isn't a hit, so a page which
    was read only once looks old. A read with BYPASS CACHE reads the cached
    pages, but doesn't record their hits: a scan with BYPASS CACHE would
    otherwise make all of a table's pages look recently used.'''
    # The test can't fail by chance with the filter of the pages whose hits
    # were recorded in a pass (see record_hits_exactly()): it holds only the
    # pages which the test checks, and is empty until they are hit.
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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
        await set_page_cache_option(manager, [server], 'object_storage_page_cache_hit_filter_size_in_kb', 128)

        # Check that reading them again records a hit of each of them.
        await manager.api.drop_sstable_caches(server.ip_addr)
        point_read()
        first_hits = page_hits(cql)
        assert sorted(first_hits) == pages

        # Check that the next read doesn't record their hits again: the cache
        # is far from full, so no new eviction pass started, and the pages
        # were already hit in the current one. The clock
        # has millisecond resolution, so wait for it to advance.
        await asyncio.sleep(0.002)
        await manager.api.drop_sstable_caches(server.ip_addr)
        point_read()
        assert page_hits(cql) == first_hits

        # Check that a read with BYPASS CACHE records no hits - also when every
        # hit would be recorded, rather than once in each eviction pass,
        # which would hide a hit which the read recorded.
        await record_hits_exactly(manager, [server])
        await asyncio.sleep(0.002)
        await manager.api.drop_sstable_caches(server.ip_addr)
        point_read('BYPASS CACHE')
        assert page_hits(cql) == first_hits


def cached_bytes(cql):
    '''The number of bytes in the page cache. A row of the hits table may
    have no size, if a hit of a page was recorded after it was evicted.'''
    return sum(row.size or 0 for row in cql.execute('SELECT size FROM system_cache.pagecache_hits'))


async def cache_within(manager: ScyllaClusterManager, server, cql, mib):
    '''True if both the bytes of the page cache's pages, and the disk space of
    its tables, are within the given size in MiB - the pages in a memtable
    take no disk space yet - or None, for wait_for().'''
    limit = mib * 1024 * 1024
    if cached_bytes(cql) > limit or await page_cache_metric(manager, server, 'disk_bytes') > limit:
        return None
    return True


async def test_cache_size_limit(manager: ScyllaClusterManager, object_storage):
    '''The disk space of the page cache's tables is limited to the configured
    size: when it grows beyond it, the cache evicts pages - first the pages
    which weren't hit recently - so the pages which are read repeatedly stay
    in the cache, while it fills with pages which are read only once.'''
    # Which pages stay depends on which pages were hit, so the hits are
    # recorded exactly (see record_hits_exactly()).
    # One shard, whose share of the cache is all of it, so that the cache's
    # size, which the test checks, is the size which the shard keeps to.
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    await record_hits_exactly(manager, [server])
    await set_page_cache_option(manager, [server], 'object_storage_page_cache_size_in_mb', 1)
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        # A table of a few MiB, larger than the cache.
        data = await create_table(manager, server, ks, rows=4000)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        # Check that the cache evicts pages, until it is within its limit. The
        # eviction runs in the background, so wait for it.
        within_limit = lambda: cache_within(manager, server, cql, 1)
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
        requests_before = await read_requests(manager, server, object_storage)
        assert cql.execute(select, [17]).one().v == data[17]
        assert await read_requests(manager, server, object_storage) == requests_before


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cache_size_lowered(manager: ScyllaClusterManager, object_storage):
    '''When the size of the page cache is lowered while the node runs, the
    cache evicts pages until its tables' disk space is within its new size -
    promptly, even if no read adds pages to it.'''
    # The cache's background fiber wakes up by itself every 10 minutes, rather
    # than every 10 seconds, so that only the change of the size can wake it
    # up in time for the check below. The injection is enabled at startup,
    # when the fiber begins its first wait.
    config = page_cache_config(object_storage) | {'error_injections_at_startup': [
        {'name': 'object_storage_page_cache_compaction_timing', 'check_ms': '600000'}]}
    # One shard, so that no tablet migration between shards caches pages.
    server = await manager.server_add(config=config, cmdline=['--smp', '1'])
    cql = manager.get_cql()
    await set_page_cache_option(manager, [server], 'object_storage_page_cache_size_in_mb', 16)
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        # A table of a few MiB, which the cache holds whole, so that no
        # eviction pass runs before the size is lowered: a pass which left the
        # cache over its limit would make the next one wait 10 minutes too.
        data = await create_table(manager, server, ks, rows=4000)
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        async def cached_over_1_mib():
            return True if cached_bytes(cql) > 1024 * 1024 else None
        await wait_for(cached_over_1_mib, time.time() + 60)

        await set_page_cache_option(manager, [server], 'object_storage_page_cache_size_in_mb', 1)
        # Check that the cache shrinks to its new size, long before the
        # background fiber would wake up by itself.
        await wait_for(lambda: cache_within(manager, server, cql, 1), time.time() + 60)


async def test_cache_disk_fraction(manager: ScyllaClusterManager, object_storage):
    '''The page cache's limit is object_storage_page_cache_disk_fraction of the
    capacity of the node's local disk, which the disk space monitor tells the
    cache, divided equally among the shards. The test reads the limit from its
    metric: test_cache_size_limit checks that the cache keeps to it.'''
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '2'])
    # The disk space monitor watches the node's data directory, which is in
    # its working directory.
    stat = os.statvfs(await manager.server_get_workdir(server.server_id))
    capacity = stat.f_blocks * stat.f_frsize

    async def check_limit(fraction):
        # Each shard's share, as the cache computes it, summed over the shards.
        expected = 2 * (int(fraction * capacity) // 2)
        async def limit_is_expected():
            return True if await page_cache_metric(manager, server, 'capacity_bytes') == expected else None
        await wait_for(limit_is_expected, time.time() + 60)

    # Check that the default fraction, 0.8, applies - on every shard - and
    # that a new fraction replaces it.
    await check_limit(0.8)
    await set_page_cache_option(manager, [server], 'object_storage_page_cache_disk_fraction', 0.5)
    await check_limit(0.5)


async def test_flush_caches_pages(manager: ScyllaClusterManager, object_storage):
    '''A memtable flush caches the pages of the sstable which it writes, as it
    writes them, so data which is read soon after it is written is read from
    the cache - if the object_storage_page_cache_populate_on_flush option,
    which a table may take from its own setting, its keyspace's or the
    cluster's, is true for the table. It is false by default.'''
    # One shard: the line which the cache logs when the option of a table
    # changes is logged by shard 0, so that every shard has the new value
    # after it is logged.
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    log = await manager.server_open_log(server.server_id)
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        for table in ['test', 'other']:
            await cql.run_async(f'CREATE TABLE {ks}.{table} (p int PRIMARY KEY, v text)')
        await manager.api.disable_autocompaction(server.ip_addr, ks)

        async def set_option(target, value, table, enabled):
            mark = await log.mark()
            await cql.run_async(f'ALTER {target} WITH object_storage_page_cache_populate_on_flush = {value}')
            state = 'enabled' if enabled else 'disabled'
            await log.wait_for(f'Caching on flush to the object storage page cache is {state} for {ks}.{table}',
                               from_mark=mark, timeout=60)

        rand = random.Random(1)
        data = {table: {} for table in ['test', 'other']}
        async def write_and_flush(table):
            insert = cql.prepare(f'INSERT INTO {ks}.{table} (p, v) VALUES (?, ?)')
            new_data = {len(data[table]) + p: rand.randbytes(500).hex() for p in range(100)}
            await asyncio.gather(*[cql.run_async(insert, [p, v]) for p, v in new_data.items()])
            data[table] |= new_data
            await manager.api.keyspace_flush(server.ip_addr, ks, table)

        # Check that by default, a flush caches nothing.
        await write_and_flush('other')
        assert cached_pages(cql) == []

        # Check that with the option set for the table, a flush of the table
        # caches the new sstable's pages - as if they were hit when the flush
        # started - so reading the data sends no request to the object store,
        # while a flush of another table of the keyspace still caches nothing.
        await set_option(f'TABLE {ks}.test', 'true', 'test', True)
        await write_and_flush('other')
        assert cached_pages(cql) == []
        # The hits are stored in milliseconds, and those of the index pages
        # of BTI sstables in seconds (see page_cache_compaction_output::mark()).
        before_flush = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
        await write_and_flush('test')
        after_flush = datetime.now(timezone.utc).replace(tzinfo=None)
        pages = cached_pages(cql)
        assert pages
        hits = page_hits(cql)
        assert sorted(hits) == pages
        assert all(hit and before_flush <= hit <= after_flush for hit in hits.values())
        assert await page_cache_metric(manager, server, 'flush_copies') == len(pages)
        def read():
            assert {row.p: row.v for row in cql.execute(f'SELECT p, v FROM {ks}.test')} == data['test']
            assert cql.execute(f'SELECT v FROM {ks}.test WHERE p = 17').one().v == data['test'][17]
        await check_no_requests(manager, server, object_storage, read)

        # Check that with the option set for the keyspace, a flush of the
        # other table caches its new sstable's pages too.
        await set_option(f'KEYSPACE {ks}', 'true', 'other', True)
        await write_and_flush('other')
        assert len(cached_pages(cql)) > len(pages)
        pages = cached_pages(cql)

        # Check that once the option is false for the keyspace, a flush of the
        # other table caches nothing again.
        await set_option(f'KEYSPACE {ks}', 'false', 'other', False)
        await write_and_flush('other')
        assert cached_pages(cql) == pages


async def cache_table_disk_space(manager: ScyllaClusterManager, server):
    '''The disk space which the server's sstables of system_cache.pagecache take.'''
    return await manager.api.client.get_json('/column_family/metrics/live_disk_space_used/system_cache:pagecache',
                                             host=server.ip_addr)


async def cache_table_sstables(manager: ScyllaClusterManager, server):
    '''The number of the server's sstables of system_cache.pagecache.'''
    return await manager.api.client.get_json('/column_family/metrics/live_ss_table_count/system_cache:pagecache',
                                             host=server.ip_addr)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cache_compacts_evicted_pages(manager: ScyllaClusterManager, object_storage):
    '''When the cache's sstables take much more disk space than its pages
    need, because the pages which it evicted are still in them, the cache
    compacts them all, which frees that space. Here, caching on flush writes
    the pages of each flushed sstable to sstables of the cache of their own,
    and compaction soon deletes the flushed sstables, which evicts their pages
    - but the tombstones which delete them are in other sstables of the cache,
    which incremental compaction doesn't compact with them.'''
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    log = await manager.server_open_log(server.server_id)
    # A cache of 100 MB, so that it compacts for 1 MB of evicted pages (1% of
    # its size), which the test leaves - and checks whether to compact every
    # 100 ms, rather than every 10 seconds.
    await set_page_cache_option(manager, [server], 'object_storage_page_cache_size_in_mb', 100)
    await manager.api.enable_injection(server.ip_addr, 'object_storage_page_cache_compaction_timing', one_shot=False,
                                       parameters={'check_ms': 100})
    mark = await log.mark()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        await cql.run_async(f'CREATE TABLE {ks}.test (p int PRIMARY KEY, v text) '
                            'WITH object_storage_page_cache_populate_on_flush = true')
        insert = cql.prepare(f'INSERT INTO {ks}.test (p, v) VALUES (?, ?)')
        rand = random.Random(1)
        for _ in range(20):
            await write_in_batches(cql, insert, [[rand.randrange(2000), rand.randbytes(500).hex()] for _ in range(200)])
            await manager.api.keyspace_flush(server.ip_addr, ks, 'test')
        await manager.api.keyspace_compaction(server.ip_addr, ks)
        await wait_for_deletions(cql)
        pages = cached_pages(cql)

        # Check that the cache compacted its sstables because they took too
        # much disk space, and that then they take about the space of its
        # pages, and still hold all of them.
        await log.wait_for('sstables take [0-9]+ bytes on disk, for [0-9]+ bytes of pages: compacting them',
                           from_mark=mark, timeout=60)
        async def compacted():
            cached_bytes = await page_cache_metric(manager, server, 'bytes')
            # The cache may have compacted its sstables before the last pages
            # were deleted. If these are less than 1 MB, they may stay on disk.
            return True if await cache_table_disk_space(manager, server) < 1.2 * cached_bytes + 2**20 else None
        await wait_for(compacted, time.time() + 60)
        assert cached_pages(cql) == pages


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cache_compacts_when_unchanged(manager: ScyllaClusterManager, object_storage):
    '''When the cache changed little for a while, and its pages are spread
    over several sstable runs, it compacts them all into one, so that a
    lookup reads one sstable of the cache.'''
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    log = await manager.server_open_log(server.server_id)
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        # Two sstables of the cache, of 4 times different sizes - so
        # incremental compaction doesn't compact them together.
        data = await create_table(manager, server, ks)
        small = await create_table(manager, server, ks, rows=100, table='small')
        await manager.api.drop_sstable_caches(server.ip_addr)
        assert scan(cql, ks) == data
        await manager.api.keyspace_flush(server.ip_addr, 'system_cache', 'pagecache')
        assert scan(cql, ks, 'small') == small
        await manager.api.keyspace_flush(server.ip_addr, 'system_cache', 'pagecache')
        assert await cache_table_sstables(manager, server) == 2
        pages = cached_pages(cql)

        # Check that once the cache changed little for a second, it compacted
        # its sstables into one, which holds all of its pages.
        mark = await log.mark()
        await manager.api.enable_injection(server.ip_addr, 'object_storage_page_cache_compaction_timing', one_shot=False,
                                           parameters={'check_ms': 100, 'quiet_ms': 1000})
        await log.wait_for('changed little, and [0-9]+ of the [0-9]+ bytes of its sstables are outside their largest run',
                           from_mark=mark, timeout=60)
        async def compacted():
            return True if await cache_table_sstables(manager, server) == 1 else None
        await wait_for(compacted, time.time() + 60)
        assert cached_pages(cql) == pages


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_cache_errors(manager: ScyllaClusterManager, object_storage):
    '''A failure to write or read the page cache - for example, because one of
    its sstables is corrupt - doesn't fail the read, which reads from the
    object store instead.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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
        requests_before = await read_requests(manager, server, object_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, object_storage) > requests_before
        assert await page_cache_metric(manager, server, 'errors', {'operation': 'read'}) > 0
        await manager.api.disable_injection(server.ip_addr, 'object_storage_page_cache_read_pages')

        # Check that the cache works again, when its errors are gone.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        assert scan(cql, ks) == data
        assert await read_requests(manager, server, object_storage) == requests_before


async def test_metrics(manager: ScyllaClusterManager, object_storage):
    '''The page cache's metrics count its hits and misses - separately for
    reads which may populate the cache, and reads which must not - the bytes
    in it, its requests to the object store, and its evictions.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async def exported_counters():
        '''The names of the cache's counters which the server exports.'''
        metrics = await manager.metrics.query(server.ip_addr)
        return {l.split()[2] for l in metrics.lines
                if l.startswith('# TYPE scylla_object_storage_page_cache_') and l.endswith(' counter')}
    # Check that the new server, whose cache wasn't used yet, exports none of
    # the cache's counters: they are exported only once they aren't zero.
    assert not await exported_counters()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = await create_table(manager, server, ks)
        populating = {'reads': 'populating'}
        non_populating = {'reads': 'non_populating'}

        # Check that a scan which misses the cache counts misses, but no hits,
        # and the requests it sent to the object store.
        await manager.api.drop_sstable_caches(server.ip_addr)
        requests_before = await read_requests(manager, server, object_storage)
        object_reads_before = await page_cache_metric(manager, server, 'object_reads')
        assert scan(cql, ks) == data
        requests = await read_requests(manager, server, object_storage) - requests_before
        assert await page_cache_metric(manager, server, 'misses', populating) > 0
        # Check that once the cache is used, its counters are exported.
        assert 'scylla_object_storage_page_cache_misses' in await exported_counters()
        assert await page_cache_metric(manager, server, 'hits', populating) == 0
        assert await page_cache_metric(manager, server, 'object_reads') - object_reads_before == requests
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


async def test_table_metrics(manager: ScyllaClusterManager, object_storage):
    '''With per-table metrics enabled, each table reports the hits and misses
    of its reads through the page cache, and its requests to the object
    store.'''
    config = page_cache_config(object_storage) | {'enable_keyspace_column_family_metrics': True}
    server = await manager.server_add(config=config)
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks1, \
               new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks2:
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


async def test_lwt_populates_cache(manager: ScyllaClusterManager, object_storage):
    '''The read of a conditional update (LWT) is a user read, which reads
    through the page cache, and populates it.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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


async def test_view_update_populates_cache(manager: ScyllaClusterManager, object_storage):
    '''The read of the old row which a write to a table with a materialized
    view needs, to update the view (read-before-write), is a user read, which
    reads through the page cache, and populates it.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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


async def test_many_concurrent_reads(manager: ScyllaClusterManager, object_storage):
    '''Many more concurrent reads than the reader concurrency semaphore admits
    (100 per shard) all complete. A read looks pages up in the cache while it
    holds its permit, so a lookup must not wait for admission on the same
    semaphore, behind reads which wait for it.'''
    server = await manager.server_add(config=page_cache_config(object_storage), cmdline=['--smp', '1'])
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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
async def test_point_read_requests_few_bytes(manager: ScyllaClusterManager, object_storage, compression):
    '''A point read which misses the cache requests from the object store
    only the pages of the partition which it reads, and of the index which
    leads to it - not the rest of the sstable after them.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    table_options = "WITH caching = {'enabled': 'false'}"
    if compression == 'uncompressed':
        table_options += " AND compression = {'sstable_compression': ''}"
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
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


async def test_corrupt_cached_data_is_read_again(manager: ScyllaClusterManager, object_storage, tmp_path):
    '''A cached page of an sstable's Data - a copy, on the node's disk, of
    bytes which the object store holds - may get corrupt. A read which finds
    that a chunk which it read from the cache fails its checksum reads the
    chunk again from the object store, replaces the cached pages which hold
    it, and returns the right data. Scylla checks the checksum of every
    compressed chunk which it reads, but the Data of an uncompressed sstable
    - against its CRC component - only in reads which check the sstable's
    integrity, such as compaction's. So the test corrupts a cached page of
    each table of table_variants(), and checks that a forward read and a
    reversed read (which reads the Data differently) of each compressed
    table, and a compaction of every table, read the right data. A read which
    doesn't populate the cache, such as one with BYPASS CACHE, reads the chunk
    again too, but leaves the corrupt page in the cache. A corrupt
    byte of an encrypted page garbles a 16-byte block of the decrypted data,
    so its chunk's checksum misses that only with probability 2^-32.'''
    server = await manager.server_add(config=page_cache_config(object_storage))
    cql = manager.get_cql()
    async with new_test_keyspace(manager, keyspace_options(object_storage, disk_cache='pages')) as ks:
        data = {}
        for table, table_options in table_variants(tmp_path).items():
            data[table] = await write_wide_partition(manager, server, ks, 400, table_options=table_options, table=table)

        def read(table, order='ASC', bypass_cache=False):
            bypass = ' BYPASS CACHE' if bypass_cache else ''
            return [(row.c, row.v) for row in cql.execute(f'SELECT c, v FROM {ks}.{table} WHERE p = 0 ORDER BY c {order}{bypass}')]

        def corrupt_page(table):
            '''Corrupts a byte of a cached page of the Data of the table's
            larger sstable, and returns the page's row of
            system_cache.pagecache, as it was before.'''
            sstables = table_sstables(cql, ks, table)
            pages = [row for row in cql.execute('SELECT shard, sstable, component, offset, page FROM system_cache.pagecache')
                     if COMPONENT_NAMES[row.component] == 'Data' and row.sstable in sstables]
            larger = max(sstables, key=lambda sstable: sum(row.sstable == sstable for row in pages))
            pages = sorted((row for row in pages if row.sstable == larger), key=lambda row: row.offset)
            row = pages[len(pages) // 2]
            page = bytearray(row.page)
            page[len(page) // 2] ^= 0xff
            cql.execute('INSERT INTO system_cache.pagecache (shard, sstable, component, offset, page) VALUES (%s, %s, %s, %s, %s)',
                        [row.shard, row.sstable, row.component, row.offset, bytes(page)])
            return row

        def cached_page(row):
            return cql.execute('SELECT page FROM system_cache.pagecache WHERE shard = %s AND sstable = %s AND component = %s AND offset = %s',
                               [row.shard, row.sstable, row.component, row.offset]).one().page

        async def checksum_errors():
            return await page_cache_metric(manager, server, 'errors', {'operation': 'checksum'})

        # Cache the Data of every table - read from the sstables, not from
        # the row cache, which their flushes populated.
        await manager.api.drop_sstable_caches(server.ip_addr)
        for table in data:
            assert read(table) == data[table]

        # Check that a forward read and a reversed read of each compressed
        # table read the corrupt chunk again, return the right rows, and
        # replace the corrupt page.
        for table in ['compressed', 'encrypted']:
            for order in ['ASC', 'DESC']:
                row = corrupt_page(table)
                await manager.api.drop_sstable_caches(server.ip_addr)
                errors = await checksum_errors()
                assert read(table, order) == (data[table] if order == 'ASC' else list(reversed(data[table])))
                assert await checksum_errors() > errors
                assert cached_page(row) == row.page

        # Check that a read with BYPASS CACHE of each compressed table reads
        # the corrupt chunk again and returns the right rows, but doesn't
        # replace the corrupt page. Then restore the page, which the next
        # corrupt_page() would otherwise flip back.
        for table in ['compressed', 'encrypted']:
            row = corrupt_page(table)
            await manager.api.drop_sstable_caches(server.ip_addr)
            errors = await checksum_errors()
            assert read(table, bypass_cache=True) == data[table]
            assert await checksum_errors() > errors
            assert cached_page(row) != row.page
            cql.execute('INSERT INTO system_cache.pagecache (shard, sstable, component, offset, page) VALUES (%s, %s, %s, %s, %s)',
                        [row.shard, row.sstable, row.component, row.offset, row.page])

        # Check that a compaction of each table reads the corrupt chunk again
        # - of an uncompressed table too - and writes the right rows.
        for table in data:
            corrupt_page(table)
        errors = await checksum_errors()
        await manager.api.keyspace_compaction(server.ip_addr, ks)
        assert await checksum_errors() >= errors + len(data)
        await manager.api.drop_sstable_caches(server.ip_addr)
        for table in data:
            assert read(table) == data[table]
