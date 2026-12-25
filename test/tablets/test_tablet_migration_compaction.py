#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Tablet file streaming sends the sstables of a tablet to the pending replica one at a time.
The pending replica must not compact them until all of them have arrived: until then it sees
only part of the tablet's sstables (and only fragments of its sstable runs), so whatever it
compacts is rewritten again when the rest arrives.
"""
import asyncio
import logging
import time
from datetime import datetime

import pytest

from test.cluster.cluster_specs import EmptyCluster, use_cluster
from test.pylib.internal_types import HostID, ServerInfo
from test.pylib.rest_client import HTTPError
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_count, get_tablet_replica
from test.pylib.util import wait_for
from test.cluster.util import FeatureConfig, new_test_keyspace

pytestmark = use_cluster(EmptyCluster)

logger = logging.getLogger(__name__)

# More than twice the default min_threshold of 4, so that size-tiered compaction has a job
# for the sstables long before the last of them is streamed.
SSTABLE_COUNT = 10
ROWS_PER_SSTABLE = 100

# stream_tablet() waits here on the pending replica, after all the sstables were streamed.
STREAMING_DONE_INJECTION = "pause_after_streaming_tablet_before_fetch_column_mappings"


async def get_sstable_count(manager: ScyllaClusterManager, server: ServerInfo, ks: str) -> int:
    info = await manager.api.get_sstable_info(server.ip_addr, ks, 'test')
    # A shard which has no sstables of the table reports no list at all.
    return sum(len(shard.get('sstables', [])) for shard in info)


async def get_pending_compactions(manager: ScyllaClusterManager, server: ServerInfo, ks: str) -> int:
    return await manager.api.client.get_json(f"/column_family/metrics/pending_compactions/{ks}:test", host=server.ip_addr)


async def get_data_sizes(manager: ScyllaClusterManager, server: ServerInfo, ks: str) -> list[int]:
    """Returns the sizes of the Data components of the sstables of the table `test`, sorted."""
    info = await manager.api.get_sstable_info(server.ip_addr, ks, 'test')
    return sorted(sst['data_size'] for shard in info for sst in shard.get('sstables', []))


async def wait_for_sstable_count(manager: ScyllaClusterManager, server: ServerInfo, ks: str, expected: int):
    async def reached():
        count = await get_sstable_count(manager, server, ks)
        return True if count == expected else None
    await wait_for(reached, time.time() + 60, label=f"sstable_count_{expected}")


async def create_table(manager: ScyllaClusterManager, servers: list[ServerInfo], ks: str, table_opts: str = "") \
        -> tuple[ServerInfo, ServerInfo, tuple[HostID, int], HostID]:
    """
    Creates the single-tablet table `test` and disables auto-compaction for it on its replica
    only, so that the sstables stay as they are written there, while the other node compacts
    normally.

    Returns the source server, the destination server, the source replica and the destination host id.
    """
    await manager.get_cql().run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c text) {table_opts}")
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    replica = await get_tablet_replica(manager, servers[0], ks, 'test', 0)
    src = servers[host_ids.index(replica[0])]
    dst = next(s for s in servers if s != src)
    dst_host_id = host_ids[servers.index(dst)]
    # The REST API disables it in memory, and only on this node.
    await manager.api.disable_autocompaction(src.ip_addr, ks, 'test')
    return src, dst, replica, dst_host_id


async def prepare_tablet_with_similar_sstables(manager: ScyllaClusterManager, servers: list[ServerInfo], ks: str) \
        -> tuple[ServerInfo, ServerInfo, tuple[HostID, int], HostID]:
    """Creates the table `test`, see create_table(), with SSTABLE_COUNT sstables of similar size on its replica."""
    cql = manager.get_cql()
    src, dst, replica, dst_host_id = await create_table(manager, servers, ks)
    value = 'x' * 1024
    for i in range(SSTABLE_COUNT):
        keys = range(i * ROWS_PER_SSTABLE, (i + 1) * ROWS_PER_SSTABLE)
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, '{value}')") for k in keys])
        await manager.api.keyspace_flush(src.ip_addr, ks, 'test')
    assert await get_sstable_count(manager, src, ks) == SSTABLE_COUNT
    return src, dst, replica, dst_host_id


async def assert_streamed_sstables_are_untouched(manager: ScyllaClusterManager, dst: ServerInfo, ks: str, log, mark, expected: int):
    """All the streamed sstables are on the pending replica, and compaction neither ran on them nor wants to."""
    assert await get_sstable_count(manager, dst, ks) == expected
    assert await log.grep(rf'\[Compact {ks}\.test ', from_mark=mark) == []
    assert await get_pending_compactions(manager, dst, ks) == 0


async def assert_all_loaded_sstables_were_integrated(log, mark: int):
    """Checks that every sstable the streaming added since `mark`, and nothing else, was handed over to compaction."""
    loaded = await log.grep('Loaded sstable .* successfully', from_mark=mark)
    integrated = await log.grep('Integrated ([0-9]+) sstables of the maintenance set', from_mark=mark)
    assert sum(int(m.group(1)) for _, m in integrated) == len(loaded) > 0


async def assert_all_rows(manager: ScyllaClusterManager, ks: str, expected: int = SSTABLE_COUNT * ROWS_PER_SSTABLE):
    rows = await manager.get_cql().run_async(f"SELECT COUNT(*) FROM {ks}.test")
    assert rows[0].count == expected


async def start_cluster(manager: ScyllaClusterManager, storage_config: FeatureConfig = FeatureConfig(), nodes: int = 2, smp: int = 1) -> list[ServerInfo]:
    # The compaction log level makes each compaction log when it starts, which the tests look for.
    # The short refresh interval lets the coordinator learn quickly that a split is ready.
    servers = await manager.servers_add(nodes, cmdline=['--smp', str(smp), '--logger-log-level', 'compaction=debug:compaction_manager=debug:table=debug:storage_service=debug'],
                                        config=storage_config.get_cluster_cfg({'tablet_load_stats_refresh_interval_in_seconds': 1}))
    await manager.disable_tablet_balancing()
    return servers


KEYSPACE_OPTS = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_streamed_sstables_are_compacted_only_when_streaming_completes(manager: ScyllaClusterManager, storage_config: FeatureConfig):
    """
    The pending replica of a migrating tablet leaves the sstables it receives alone while the
    tablet is still being streamed, and only once all of them are there does compaction see
    them, all at once. So the sstables, which all fall into one size tier, are compacted by a
    single compaction, rather than by one per min_threshold sstables as they arrive.
    Runs also on object storage, where the sstables are cloned rather than streamed.
    Reproduces SCYLLADB-6143.
    """
    servers = await start_cluster(manager, storage_config)
    async with new_test_keyspace(manager, storage_config.get_keyspace_opts(KEYSPACE_OPTS)) as ks:
        src, dst, replica, dst_host_id = await prepare_tablet_with_similar_sstables(manager, servers, ks)

        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        await manager.api.enable_injection(dst.ip_addr, STREAMING_DONE_INJECTION, one_shot=True, parameters={'keyspace': ks, 'table': 'test'})
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, 'test', replica[0], replica[1], dst_host_id, 0, 0))
        await log.wait_for(f'{STREAMING_DONE_INJECTION}: waiting for message', from_mark=mark)

        await assert_streamed_sstables_are_untouched(manager, dst, ks, log, mark, SSTABLE_COUNT)

        await manager.api.message_injection(dst.ip_addr, STREAMING_DONE_INJECTION)
        await move

        # The sstables aren't held back for good.
        await wait_for_sstable_count(manager, dst, ks, 1)
        compactions = await log.grep(rf'\[Compact {ks}\.test .*\] Compacting ', from_mark=mark)
        assert len(compactions) == 1, f"expected a single compaction of all the streamed sstables, got: {[line for line, _ in compactions]}"
        await assert_all_rows(manager, ks)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sstables_of_failed_streaming_attempt_are_released_by_the_retry(manager: ScyllaClusterManager):
    """
    When streaming a tablet fails and the coordinator retries it, the sstables which the failed
    attempt left on the pending replica stay held back from compaction, like the ones of the
    retry, and are handed over to compaction with them once the retry completes, rather than
    being stranded outside of the main set.
    FIXME: the retry should rather start by dropping what the failed attempt left (SCYLLADB-7515).
    """
    servers = await start_cluster(manager)
    async with new_test_keyspace(manager, KEYSPACE_OPTS) as ks:
        src, dst, replica, dst_host_id = await prepare_tablet_with_similar_sstables(manager, servers, ks)

        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        await manager.api.enable_injection(dst.ip_addr, STREAMING_DONE_INJECTION, one_shot=True, parameters={'keyspace': ks, 'table': 'test'})
        await manager.api.enable_injection(dst.ip_addr, "stream_tablet_fail_after_streaming", one_shot=True)
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, 'test', replica[0], replica[1], dst_host_id, 0, 0))

        # The first attempt streams everything and then fails.
        await log.wait_for(f'{STREAMING_DONE_INJECTION}: waiting for message', from_mark=mark)
        await assert_streamed_sstables_are_untouched(manager, dst, ks, log, mark, SSTABLE_COUNT)
        await manager.api.message_injection(dst.ip_addr, STREAMING_DONE_INJECTION)
        await log.wait_for('stream_tablet failed after streaming due to error injection', from_mark=mark)

        # The retry streams everything again, on top of what the first attempt left behind.
        await move

        # The sstables of both attempts were handed over to compaction: had the ones of the
        # first attempt stayed behind in the maintenance set, they would never be compacted.
        await log.wait_for(f'Integrated {2 * SSTABLE_COUNT} sstables of the maintenance set', from_mark=mark)
        await wait_for_sstable_count(manager, dst, ks, 1)
        await assert_all_rows(manager, ks)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_failed_streaming_attempt_waits_for_sstables_being_added(manager: ScyllaClusterManager):
    """
    A streaming attempt which fails while the pending replica is still adding one of its
    sstables must not end before that sstable is added. Otherwise the retry could complete
    first, and the late sstable would stay held back from compaction with nothing left to
    hand it over.
    """
    # The third node keeps the group 0 quorum while the source node is down.
    servers = await start_cluster(manager, nodes=3)
    async with new_test_keyspace(manager, KEYSPACE_OPTS) as ks:
        src, dst, replica, dst_host_id = await prepare_tablet_with_similar_sstables(manager, servers, ks)

        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        pause = "stream_sstables_pause_before_adding_sstable"
        await manager.api.enable_injection(dst.ip_addr, pause, one_shot=True)
        move = asyncio.create_task(manager.api.move_tablet(dst.ip_addr, ks, 'test', replica[0], replica[1], dst_host_id, 0, 0))
        await log.wait_for(f'{pause}: waiting for message', from_mark=mark)

        # Fails the attempt while the sstable is being added.
        await manager.server_stop(src.server_id, convict=True)
        await manager.api.message_injection(dst.ip_addr, pause)

        failed = 'Streaming for tablet migration of .* failed'
        await log.wait_for(failed, from_mark=mark)

        def log_time(line: str) -> datetime:
            return datetime.strptime(line.split()[1] + ' ' + line.split()[2], '%Y-%m-%d %H:%M:%S,%f')
        added = log_time((await log.grep('Loaded sstable .* successfully', from_mark=mark))[0][0])
        ended = log_time((await log.grep(failed, from_mark=mark))[0][0])
        assert ended >= added, f"the attempt ended at {ended}, before its sstable was added at {added}"

        await manager.server_start(src.server_id)
        await move

        # The attempt waited for the sstable, rather than have the table refuse it.
        errors = await log.grep('ERROR .*Failed to load SSTable', from_mark=mark)
        assert not errors, f"unexpected errors: {[line for line, _ in errors]}"
        # Whatever the failed attempt added was handed over to compaction by the retry.
        # Major compaction wouldn't tell, as it starts with off-strategy compaction.
        await assert_all_loaded_sstables_were_integrated(log, mark)
        await manager.api.keyspace_compaction(dst.ip_addr, ks, 'test')
        assert await get_sstable_count(manager, dst, ks) == 1
        await assert_all_rows(manager, ks)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_streamed_sstables_are_deleted_when_migration_is_rolled_back(manager: ScyllaClusterManager):
    """
    When streaming a tablet fails and the migration is rolled back, the sstables which were
    streamed to the pending replica, and are still held back from compaction there, are
    deleted by the cleanup of the pending replica.
    """
    servers = await start_cluster(manager)
    async with new_test_keyspace(manager, KEYSPACE_OPTS) as ks:
        src, dst, replica, dst_host_id = await prepare_tablet_with_similar_sstables(manager, servers, ks)

        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        await manager.api.enable_injection(dst.ip_addr, STREAMING_DONE_INJECTION, one_shot=True, parameters={'keyspace': ks, 'table': 'test'})
        await manager.api.enable_injection(dst.ip_addr, "stream_tablet_fail_after_streaming", one_shot=True)
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, 'test', replica[0], replica[1], dst_host_id, 0, 0))

        await log.wait_for(f'{STREAMING_DONE_INJECTION}: waiting for message', from_mark=mark)
        await assert_streamed_sstables_are_untouched(manager, dst, ks, log, mark, SSTABLE_COUNT)

        # Make the coordinator, whichever node it is, roll the migration back when streaming fails.
        for s in servers:
            await manager.api.enable_injection(s.ip_addr, "stream_tablet_move_to_cleanup", one_shot=False)
        await manager.api.message_injection(dst.ip_addr, STREAMING_DONE_INJECTION)
        # move_tablet() returns when the transition ends, also when it ends in a rollback.
        await move
        for s in servers:
            await manager.api.disable_injection(s.ip_addr, "stream_tablet_move_to_cleanup")

        assert await get_tablet_replica(manager, servers[0], ks, 'test', 0) == replica
        await wait_for_sstable_count(manager, dst, ks, 0)
        assert await get_sstable_count(manager, src, ks) == SSTABLE_COUNT
        await assert_all_rows(manager, ks)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_split_waits_for_streaming_to_complete(manager: ScyllaClusterManager):
    """
    When a split of the table is requested while one of its tablets is being streamed in, the
    pending replica can't split the sstables it holds back from compaction. It must neither
    hand them over to compaction early, nor spin on trying to split the tablet, nor wait for
    it and hold back the split of other tables. Once streaming completes the split goes through.
    """
    servers = await start_cluster(manager)
    async with new_test_keyspace(manager, KEYSPACE_OPTS) as ks:
        src, dst, replica, dst_host_id = await prepare_tablet_with_similar_sstables(manager, servers, ks)

        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        await manager.api.enable_injection(dst.ip_addr, STREAMING_DONE_INJECTION, one_shot=True, parameters={'keyspace': ks, 'table': 'test'})
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, 'test', replica[0], replica[1], dst_host_id, 0, 0))
        await log.wait_for(f'{STREAMING_DONE_INJECTION}: waiting for message', from_mark=mark)

        await manager.get_cql().run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 2}}")
        await manager.enable_tablet_balancing()
        # The split monitor leaves the table until streaming completes, rather than retrying.
        await log.wait_for('Not splitting tablet 0 of .* yet', from_mark=mark)
        await log.wait_for('Splitting of table .* waits for tablets which are being streamed', from_mark=mark)
        await asyncio.sleep(2)
        attempts = await log.grep('Not splitting tablet 0 of .* yet', from_mark=mark)
        # It comes back to the table whenever token metadata changes, which here is only a few times.
        assert len(attempts) < 20, f"the split monitor spins on a tablet which is being streamed: {len(attempts)} attempts"
        await assert_streamed_sstables_are_untouched(manager, dst, ks, log, mark, SSTABLE_COUNT)

        await manager.api.message_injection(dst.ip_addr, STREAMING_DONE_INJECTION)
        await move

        async def split_done():
            return True if await get_tablet_count(manager, servers[0], ks, 'test') == 2 else None
        await wait_for(split_done, time.time() + 120, label="tablet_split")
        await assert_all_rows(manager, ks)


# The smallest fragment size there is, and no compression so that the sizes are predictable.
ICS_TABLE_OPTS = "WITH compaction = {'class': 'IncrementalCompactionStrategy', 'sstable_size_in_mb': 1} AND compression = {}"


async def write_large_and_small_runs(manager: ScyllaClusterManager, src: ServerInfo, ks: str) -> list[int]:
    """
    Writes a large sstable run of several fragments and a small single-sstable run, about the
    size of one fragment, to the table `test`, which was created with ICS_TABLE_OPTS. That's a
    stable layout, which ICS has no job for. Returns the sizes of the sstables, sorted.
    """
    cql = manager.get_cql()
    value = 'x' * 4096

    async def write(keys: range):
        for i in range(keys.start, keys.stop, 250):
            await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, '{value}')")
                                   for k in range(i, min(i + 250, keys.stop))])
        await manager.api.keyspace_flush(src.ip_addr, ks, 'test')

    # About 6MB, which major compaction turns into a run of 1MB fragments.
    await write(range(0, 1500))
    await manager.api.keyspace_compaction(src.ip_addr, ks, 'test')
    fragments = await get_sstable_count(manager, src, ks)
    assert fragments >= 4, f"expected a run of several fragments, got {fragments} sstables"
    # About 1MB, the size of a fragment.
    await write(range(1500, 1750))
    sizes = await get_data_sizes(manager, src, ks)
    assert len(sizes) == fragments + 1
    assert await get_pending_compactions(manager, src, ks) == 0
    return sizes


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_split_is_acked_while_tablet_is_streamed_in_split_mode(manager: ScyllaClusterManager):
    """
    A tablet which starts streaming into a replica after the split of its table started doesn't
    hold back the split: its sstables are split as they are added. So the replica reports
    that it is ready for the split while the tablet is still being streamed, though not while
    an sstable which isn't split yet is being added. The sstables are held back from
    compaction all the same.
    """
    servers = await start_cluster(manager)
    opts = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}"
    async with new_test_keyspace(manager, opts) as ks:
        cql = manager.get_cql()
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c text)")
        host_ids = [await manager.get_host_id(s.server_id) for s in servers]
        dst, src = servers
        dst_host_id, src_host_id = host_ids

        # One tablet on each node, so that the destination has a tablet of its own to split.
        tablets = await get_all_tablet_replicas(manager, servers[0], ks, 'test')
        assert len(tablets) == 2
        for tablet, host_id in zip(tablets, [dst_host_id, src_host_id]):
            replica = tablet.replicas[0]
            if replica[0] != host_id:
                await manager.api.move_tablet(servers[0].ip_addr, ks, 'test', replica[0], replica[1], host_id, 0, tablet.last_token)
        streamed = tablets[1]

        rows = 1000
        value = 'x' * 1024
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, '{value}')") for k in range(rows)])
        for s in servers:
            await manager.api.keyspace_flush(s.ip_addr, ks, 'test')

        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        # Keeps the destination from splitting its own tablet, and so from being ready, for now.
        # And the source from splitting the other one, so that it is streamed unsplit.
        split_wait = "split_storage_groups_wait"
        for s in servers:
            await manager.api.enable_injection(s.ip_addr, split_wait, one_shot=True)
        for s in servers:
            await manager.api.enable_injection(s.ip_addr, "tablet_split_finalization_postpone", one_shot=False)
        await cql.run_async(f"ALTER TABLE {ks}.test WITH tablets = {{'min_tablet_count': 4}}")
        await manager.enable_tablet_balancing()
        # Balancing stays enabled: disabling it revokes the split decision.
        await log.wait_for(f'{split_wait}: waiting for message', from_mark=mark)

        pause_add = "stream_sstables_pause_before_adding_sstable"
        await manager.api.enable_injection(dst.ip_addr, pause_add, one_shot=True)
        await manager.api.enable_injection(dst.ip_addr, STREAMING_DONE_INJECTION, one_shot=True, parameters={'keyspace': ks, 'table': 'test'})
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, 'test', src_host_id, 0, dst_host_id, 0, streamed.last_token))
        await log.wait_for(f'{pause_add}: waiting for message', from_mark=mark)

        # The split monitor finds the streamed tablet with an unsplit sstable on its way in,
        # which keeps the replica from being ready.
        await manager.api.message_injection(dst.ip_addr, split_wait)
        await log.wait_for(f'{split_wait}: message received', from_mark=mark)
        assert await log.grep('Setting split ready sequence number', from_mark=mark) == []

        await manager.api.message_injection(dst.ip_addr, pause_add)
        await log.wait_for(f'{STREAMING_DONE_INJECTION}: waiting for message', from_mark=mark)
        # Still streaming, and no change of token metadata is due before it completes.
        await log.wait_for('Setting split ready sequence number', from_mark=mark, timeout=60)
        assert await log.grep('Not splitting tablet', from_mark=mark) == []
        # The streamed sstable was split in two as it was added, and compaction didn't get them.
        assert await log.grep(rf'\[Compact {ks}\.test ', from_mark=mark) == []
        assert await log.grep('Integrated .* sstables of the maintenance set', from_mark=mark) == []

        await manager.api.message_injection(dst.ip_addr, STREAMING_DONE_INJECTION)
        await move
        integrated = await log.grep('Integrated ([0-9]+) sstables of the maintenance set', from_mark=mark)
        assert sum(int(m.group(1)) for _, m in integrated) == 2
        await manager.api.message_injection(src.ip_addr, split_wait)
        for s in servers:
            await manager.api.disable_injection(s.ip_addr, "tablet_split_finalization_postpone")

        async def split_done():
            return True if await get_tablet_count(manager, servers[0], ks, 'test') == 4 else None
        await wait_for(split_done, time.time() + 120, label="tablet_split")
        await assert_all_rows(manager, ks, rows)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_fragments_of_sstable_runs_are_not_compacted_while_streamed(manager: ScyllaClusterManager):
    """
    The tablet holds a large sstable run of several fragments and a small single-sstable run,
    about the size of one fragment. That's a stable layout, which ICS has no job for. But while
    the tablet is streamed, the pending replica holds, at times, the small run and only a
    fragment or two of the large one, which look like runs of similar size that ICS would
    compact together. It must not, and it must end up with the layout of the source replica.
    Reproduces SCYLLADB-6143.
    """
    servers = await start_cluster(manager)
    async with new_test_keyspace(manager, KEYSPACE_OPTS) as ks:
        src, dst, replica, dst_host_id = await create_table(manager, servers, ks, ICS_TABLE_OPTS)
        sizes = await write_large_and_small_runs(manager, src, ks)

        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        await manager.api.enable_injection(dst.ip_addr, STREAMING_DONE_INJECTION, one_shot=True, parameters={'keyspace': ks, 'table': 'test'})
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, 'test', replica[0], replica[1], dst_host_id, 0, 0))
        await log.wait_for(f'{STREAMING_DONE_INJECTION}: waiting for message', from_mark=mark)

        await assert_streamed_sstables_are_untouched(manager, dst, ks, log, mark, len(sizes))
        assert await get_data_sizes(manager, dst, ks) == sizes

        await manager.api.message_injection(dst.ip_addr, STREAMING_DONE_INJECTION)
        await move

        # The runs were handed over to compaction whole, so ICS has no job for them, as on the source.
        # Logged before the migration completes, so a short timeout is enough.
        await log.wait_for(f'Integrated {len(sizes)} sstables of the maintenance set', from_mark=mark, timeout=60)
        assert await get_pending_compactions(manager, dst, ks) == 0
        assert await get_data_sizes(manager, dst, ks) == sizes
        assert await log.grep(rf'\[Compact {ks}\.test ', from_mark=mark) == []
        await assert_all_rows(manager, ks, 1750)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_table_dropped_while_streamed_sstables_are_held_back(manager: ScyllaClusterManager):
    """
    The table is dropped once all of the tablet's sstables were streamed, while the pending
    replica still holds them back from compaction. Streaming then finds no table to hand them
    over to. That must fail the migration cleanly and leave the topology coordinator able to
    migrate other tablets.
    """
    servers = await start_cluster(manager)
    async with new_test_keyspace(manager, KEYSPACE_OPTS) as ks:
        src, dst, replica, dst_host_id = await prepare_tablet_with_similar_sstables(manager, servers, ks)
        cql = manager.get_cql()
        await cql.run_async(f"CREATE TABLE {ks}.other (pk int PRIMARY KEY, c int)")
        await cql.run_async(f"INSERT INTO {ks}.other (pk, c) VALUES (1, 1)")

        log = await manager.server_open_log(dst.server_id)
        mark = await log.mark()
        await manager.api.enable_injection(dst.ip_addr, STREAMING_DONE_INJECTION, one_shot=True, parameters={'keyspace': ks, 'table': 'test'})
        move = asyncio.create_task(manager.api.move_tablet(servers[0].ip_addr, ks, 'test', replica[0], replica[1], dst_host_id, 0, 0))
        await log.wait_for(f'{STREAMING_DONE_INJECTION}: waiting for message', from_mark=mark)
        await assert_streamed_sstables_are_untouched(manager, dst, ks, log, mark, SSTABLE_COUNT)

        await cql.run_async(f"DROP TABLE {ks}.test")
        await manager.api.message_injection(dst.ip_addr, STREAMING_DONE_INJECTION)
        with pytest.raises(HTTPError):
            await move

        other_replica = await get_tablet_replica(manager, servers[0], ks, 'other', 0)
        host_ids = [await manager.get_host_id(s.server_id) for s in servers]
        other_dst = next(h for h in host_ids if h != other_replica[0])
        await manager.api.move_tablet(servers[0].ip_addr, ks, 'other', other_replica[0], other_replica[1], other_dst, 0, 0)
        assert (await get_tablet_replica(manager, servers[0], ks, 'other', 0))[0] == other_dst
        rows = await cql.run_async(f"SELECT c FROM {ks}.other WHERE pk = 1")
        assert rows[0].c == 1


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_fragments_of_sstable_runs_are_not_compacted_by_intranode_migration(manager: ScyllaClusterManager):
    """
    Intra-node migration clones the sstables of the tablet into the pending shard and adds
    them there one at a time. Like with streaming, compaction must not see them until all of
    them were added, or it compacts the small run with the first fragments of the large one.
    """
    servers = await start_cluster(manager, nodes=1, smp=2)
    async with new_test_keyspace(manager, KEYSPACE_OPTS) as ks:
        server = servers[0]
        await manager.get_cql().run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c text) {ICS_TABLE_OPTS}")
        sizes = await write_large_and_small_runs(manager, server, ks)
        host_id, src_shard = await get_tablet_replica(manager, server, ks, 'test', 0)

        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        # Gives compaction time to run between one sstable and the next.
        await manager.api.enable_injection(server.ip_addr, "clone_locally_tablet_storage_delay_adding_sstable", one_shot=False)
        await manager.api.move_tablet(server.ip_addr, ks, 'test', host_id, src_shard, host_id, 1 - src_shard, 0)
        assert await get_tablet_replica(manager, server, ks, 'test', 0) == (host_id, 1 - src_shard)

        # The runs were handed over to compaction whole, so ICS has no job for them, as on the source shard.
        await log.wait_for(f'Integrated {len(sizes)} sstables of the maintenance set', from_mark=mark)
        assert await get_pending_compactions(manager, server, ks) == 0
        assert await get_data_sizes(manager, server, ks) == sizes
        assert await log.grep(rf'\[Compact {ks}\.test ', from_mark=mark) == []
        await assert_all_rows(manager, ks, 1750)
