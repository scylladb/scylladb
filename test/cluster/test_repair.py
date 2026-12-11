#
# Copyright (C) 2024-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import logging
import pytest
import time
import asyncio
import json
import random
import uuid

from cassandra.cluster import ConsistencyLevel
from cassandra.policies import FallthroughRetryPolicy
from cassandra.protocol import InvalidRequest, ServerError
from cassandra.query import SimpleStatement

from test.pylib.internal_types import ServerInfo
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.rest_client import HTTPError
from test.pylib.tablets import get_tablet_replica
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts
from test.cluster.util import new_test_keyspace, reconnect_driver, FeatureConfig, set_cluster_config


logger = logging.getLogger(__name__)


async def get_injection_params(manager, node_ip, injection):
    res = await manager.api.get_injection(node_ip, injection)
    logger.debug(f"get_injection_params({injection}): {res}")
    assert len(res) == 1
    shard_res = res[0]
    assert shard_res["enabled"]
    if "parameters" in shard_res:
        return {item["key"]: item["value"] for item in shard_res["parameters"]}
    else:
        return {}


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_enable_compacting_data_for_streaming_and_repair_live_update(manager):
    """
    Check that enable_compacting_data_for_streaming_and_repair is live_update.
    This config item has a non-trivial path of propagation and live-update was
    silently broken in the past.
    """
    cmdline = ["--enable-compacting-data-for-streaming-and-repair", "0", "--smp", "1", "--logger-log-level", "api=trace"]
    node1, node2 = await manager.servers_add(2, cmdline=cmdline, auto_rack_dc="dc1")

    cql = manager.get_cql()

    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    cql.execute("CREATE TABLE ks.tbl (pk int PRIMARY KEY)")

    config_item = "enable_compacting_data_for_streaming_and_repair"

    host1, host2 = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 30)

    for host in (host1, host2):
        res = list(cql.execute(f"SELECT value FROM system.config WHERE name = '{config_item}'", host=host))
        assert res[0].value == "false"

    await manager.api.enable_injection(node1.ip_addr, "maybe_compact_for_streaming", False, {})

    # Before the first repair, there should be no parameters present
    assert (await get_injection_params(manager, node1.ip_addr, "maybe_compact_for_streaming")) == {}

    # After the initial repair, we should see the config item value matching the value set via the command-line.
    await manager.api.repair(node1.ip_addr, "ks", "tbl")
    assert (await get_injection_params(manager, node1.ip_addr, "maybe_compact_for_streaming"))["compaction_enabled"] == "false"

    for host in (host1, host2):
        cql.execute(f"UPDATE system.config SET value = '1' WHERE name = '{config_item}'", host=host)

    # After the update to the config above, the next repair should pick up the updated value.
    await manager.api.repair(node1.ip_addr, "ks", "tbl")
    assert (await get_injection_params(manager, node1.ip_addr, "maybe_compact_for_streaming"))["compaction_enabled"] == "true"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tombstone_gc_for_streaming_and_repair(manager):
    """
    Check that:
    * enable_tombstone_gc_for_streaming_and_repair=1 works as expected
    * enable_tombstone_gc_for_streaming_and_repair=0 works as expected
    * enable_tombstone_gc_for_streaming_and_repair is live-update
    """
    cmdline = [
            "--enable-compacting-data-for-streaming-and-repair", "1",
            "--enable-tombstone-gc-for-streaming-and-repair", "1",
            "--enable-cache", "0",
            "--hinted-handoff-enabled", "0",
            "--smp", "1",
            "--logger-log-level", "api=trace:database=trace"]
    node1, node2 = await manager.servers_add(2, cmdline=cmdline, auto_rack_dc="dc1")

    cql = manager.get_cql()

    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    cql.execute("CREATE TABLE ks.tbl (pk int, ck int, PRIMARY KEY (pk, ck)) WITH compaction = {'class': 'NullCompactionStrategy'}")

    await manager.server_stop_gracefully(node2.server_id)

    stmt = SimpleStatement("DELETE FROM ks.tbl WHERE pk = 0 AND ck = 0", consistency_level=ConsistencyLevel.ONE)
    cql.execute(stmt)

    await manager.server_start(node2.server_id, wait_others=1)

    # Flush memtables and remove commitlog, so we can freely GC tombstones.
    await manager.server_restart(node1.server_id, wait_others=1)

    host1, host2 = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 30)

    config_item = "enable_tombstone_gc_for_streaming_and_repair"

    def check_nodes_have_data(node1_has_data, node2_has_data):
        for (host, host_has_data) in ((host1, node1_has_data), (host2, node2_has_data)):
            res = list(cql.execute("SELECT * FROM MUTATION_FRAGMENTS(ks.tbl) WHERE pk = 0", host=host))
            print(res)
            if host_has_data:
                assert len(res) == 3
            else:
                assert len(res) < 3

    # Disable incremental repair so that the second repair can still work on the repaired data set
    for node in [node1, node2]:
        await manager.api.enable_injection(node.ip_addr, "repair_tablet_no_update_sstables_repair_at", False, {})

    # Initial start-condition check
    check_nodes_have_data(True, False)

    await manager.api.enable_injection(node1.ip_addr, "maybe_compact_for_streaming", False, {})

    # Make the tombstone purgeable
    cql.execute("ALTER TABLE ks.tbl WITH tombstone_gc = {'mode': 'immediate'}")

    # With enable_tombstone_gc_for_streaming_and_repair=1, repair
    # should not find any differences and thus not replicate the GCable
    # tombstone.
    await manager.api.repair(node1.ip_addr, "ks", "tbl")
    assert (await get_injection_params(manager, node1.ip_addr, "maybe_compact_for_streaming")) == {
            "compaction_enabled": "true", "compaction_can_gc": "true"}
    check_nodes_have_data(True, False)

    for host in (host1, host2):
        cql.execute(f"UPDATE system.config SET value = '0' WHERE name = '{config_item}'", host=host)

    # With enable_tombstone_gc_for_streaming_and_repair=0, repair
    # should find the differences and replicate the GCable tombstone.
    await manager.api.repair(node1.ip_addr, "ks", "tbl")
    assert (await get_injection_params(manager, node1.ip_addr, "maybe_compact_for_streaming")) == {
            "compaction_enabled": "true", "compaction_can_gc": "false"}
    check_nodes_have_data(True, True)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_succeeds_with_unitialized_bm(manager):
    # The failed tablet repair is retried only on the next load-stats refresh.
    cfg = {'tablet_load_stats_refresh_interval_in_seconds': 1}
    servers = await manager.servers_add(2, config=cfg, auto_rack_dc="dc1")
    cql = manager.get_cql()

    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    cql.execute("CREATE TABLE ks.tbl (pk int, ck int, PRIMARY KEY (pk, ck)) WITH tombstone_gc = {'mode': 'repair'}")

    await manager.api.enable_injection(servers[1].ip_addr, "repair_flush_hints_batchlog_handler_bm_uninitialized", True, {})

    await manager.api.repair(servers[0].ip_addr, "ks", "tbl")

async def do_batchlog_flush_in_repair(manager, cache_time_in_ms):
    """
    Check that repair batchlog flush handler caches the flush request
    """
    nr_repairs_per_node = 3
    nr_repairs = 2 * nr_repairs_per_node
    total_repair_duration = 0

    cfg = { 'tablets_mode_for_new_keyspaces': 'disabled' }
    cmdline = ["--repair-hints-batchlog-flush-cache-time-in-ms", str(cache_time_in_ms), "--smp", "1", "--logger-log-level", "api=trace", "--logger-log-level", "repair=debug"]
    node1, node2 = await manager.servers_add(2, config=cfg, cmdline=cmdline, auto_rack_dc="dc1")
    log1 = await manager.server_open_log(node1.server_id)

    cql = manager.get_cql()
    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    cql.execute("CREATE TABLE ks.tbl (pk int PRIMARY KEY) WITH tombstone_gc = {'mode': 'repair'}")

    for node in (node1, node2):
        await manager.api.enable_injection(node.ip_addr, "repair_flush_hints_batchlog_handler", one_shot=False)

    async def do_repair(node):
        await manager.api.repair(node.ip_addr, "ks", "tbl")

    async def repair(label):
        start = time.time()
        await asyncio.gather(*(do_repair(node) for x in range(nr_repairs_per_node) for node in [node1, node2]))
        duration = time.time() - start
        logger.debug(f"After {label} repair cache_time_in_ms={cache_time_in_ms} repair_duration={duration}")
        return duration

    duration = await repair("First")
    total_repair_duration += duration

    await asyncio.sleep(1 + (cache_time_in_ms / 1000))

    mark = await log1.mark()
    count_before = await manager.api.get_injection_enter_count(node1.ip_addr, "repair_flush_hints_batchlog_handler")
    duration = await repair("Second")
    total_repair_duration += duration
    count_after = await manager.api.get_injection_enter_count(node1.ip_addr, "repair_flush_hints_batchlog_handler")

    # Each repair sends flush requests to all nodes, so node1 receives nr_repairs
    # requests per round. With cache, only the first triggers an actual replay.
    replays = count_after - count_before
    if cache_time_in_ms > 0:
        assert replays == 1
    else:
        reused = len(await log1.grep("with a flush that started after it arrived", from_mark=mark))
        assert replays + reused == nr_repairs

    logger.debug(f"Repair nr_repairs={nr_repairs} cache_time_in_ms={cache_time_in_ms} total_repair_duration={total_repair_duration}")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_batchlog_flush_in_repair_with_cache(manager):
    await do_batchlog_flush_in_repair(manager, 5000);

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_batchlog_flush_in_repair_without_cache(manager):
    await do_batchlog_flush_in_repair(manager, 0);

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_flush_gives_up_on_silent_replica(manager):
    """A flush request that the replica never answers does not hold its
    caller forever. The request is held on the replica where none of its
    deadlines can end it, so only the caller's own bound can end the wait."""
    injection = "repair_flush_hints_batchlog_handler_hold"
    margin_injection = "repair_flush_hints_batchlog_rpc_margin_in_ms"
    # A one second flush timeout and no flush cache, so every repair flushes
    # and a stuck flush fails fast.
    config = {'tablets_mode_for_new_keyspaces': 'disabled',
              'repair_hints_batchlog_flush_cache_time_in_ms': 0}
    cmdline = ["--logger-log-level", "cluster_config_manager=debug"]
    node1, node2 = await manager.servers_add(2, config=config, cmdline=cmdline, auto_rack_dc="dc1")
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 60)
    await set_cluster_config(manager, cql, [node1, node2], hosts, "repair_hints_batchlog_flush_timeout_in_seconds", "1")
    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    cql.execute("CREATE TABLE ks.tbl (pk int PRIMARY KEY) WITH tombstone_gc = {'mode': 'repair'}")

    node2_host_id = await manager.api.get_host_id(node2.ip_addr)
    log1 = await manager.server_open_log(node1.server_id)
    log2 = await manager.server_open_log(node2.server_id)
    mark1 = await log1.mark()
    mark2 = await log2.mark()
    await manager.api.enable_injection(node2.ip_addr, injection, one_shot=True)
    # The caller normally gives the replica a 30 second head start; the test
    # does not need to sit through it.
    await manager.api.enable_injection(node1.ip_addr, margin_injection, one_shot=False, parameters={"value": "500"})
    repair = asyncio.create_task(manager.api.repair(node1.ip_addr, "ks", "tbl"))
    await log2.wait_for(f"{injection}: waiting for message", from_mark=mark2)

    await asyncio.wait_for(repair, timeout=20)
    await log1.wait_for(rf"Sending repair_flush_hints_batchlog to node={node2_host_id}, failed: .*timed.?out", from_mark=mark1)
    await manager.api.message_injection(node2.ip_addr, injection)
    await manager.api.disable_injection(node1.ip_addr, margin_injection)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_flush_queued_request(manager):
    """A flush request queued behind an earlier one reuses the earlier flush
    when it started after the request arrived, and gives up on the replica
    once its timeout passes while it is still queued."""
    injection = "repair_flush_hints_batchlog_handler_hold"
    flush_injection = "repair_flush_hints_batchlog_handler"
    config = {'tablets_mode_for_new_keyspaces': 'disabled',
              'repair_hints_batchlog_flush_cache_time_in_ms': 0}
    cmdline = ["--logger-log-level", "repair=debug", "--logger-log-level", "cluster_config_manager=debug"]
    node1, node2 = await manager.servers_add(2, config=config, cmdline=cmdline, auto_rack_dc="dc1")
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 60)
    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    cql.execute("CREATE TABLE ks.tbl (pk int PRIMARY KEY) WITH tombstone_gc = {'mode': 'repair'}")
    log2 = await manager.server_open_log(node2.server_id)
    await manager.api.enable_injection(node2.ip_addr, flush_injection, one_shot=False)

    async def queue_two_repairs():
        mark = await log2.mark()
        await manager.api.enable_injection(node2.ip_addr, injection, one_shot=True)
        first = asyncio.create_task(manager.api.repair(node1.ip_addr, "ks", "tbl"))
        await log2.wait_for(f"{injection}: waiting for message", from_mark=mark)
        second = asyncio.create_task(manager.api.repair(node1.ip_addr, "ks", "tbl"))
        arrived, _ = await log2.wait_for("Started to process repair_flush_hints_batchlog_request", from_mark=mark)
        await log2.wait_for("Started to process repair_flush_hints_batchlog_request", from_mark=arrived)
        return mark, first, second

    # gc_clock counts whole seconds.
    mark, first, second = await queue_two_repairs()
    count_before = await manager.api.get_injection_enter_count(node2.ip_addr, flush_injection)
    await asyncio.sleep(1.5)
    await manager.api.message_injection(node2.ip_addr, injection)
    await asyncio.gather(first, second)
    count_after = await manager.api.get_injection_enter_count(node2.ip_addr, flush_injection)
    assert count_after - count_before == 1
    await log2.wait_for("with a flush that started after it arrived", from_mark=mark)

    await set_cluster_config(manager, cql, [node1, node2], hosts, "repair_hints_batchlog_flush_timeout_in_seconds", "1")
    mark, first, second = await queue_two_repairs()
    await log2.wait_for("still queued behind earlier flush requests", from_mark=mark)
    await asyncio.wait_for(second, timeout=20)
    await manager.api.message_injection(node2.ip_addr, injection)
    await first

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_batchlog_flush_bounded_when_replay_is_stuck(manager):
    """
    Check that the batchlog flush a repair asks for gives up at the request's
    batchlog_timeout when the replay cannot make progress, instead of waiting
    for it. A replay that outlives the repair holds the node's single-slot
    flush semaphore, which fails every later repair on that node.

    Leaves a batch in the batchlog, pauses the write handlers so replaying it
    cannot complete, and repairs. The repair coordinator carries on after a
    failed flush, so the repair has to finish shortly after the flush
    timeout, which the cluster config option shortens to 2s.

    Regression test for SCYLLADB-3928.
    """
    cfg = {'tablets_mode_for_new_keyspaces': 'disabled'}
    # Disable the batchlog flush cache: otherwise the periodic replay loop's
    # own near-boot run can satisfy the default 60s cache window, so issue_flush
    # ends up false and the replay is never reached.
    cmdline = ["--repair-hints-batchlog-flush-cache-time-in-ms", "0", "--logger-log-level", "cluster_config_manager=debug"]
    node1, node2 = await manager.servers_add(2, config=cfg, cmdline=cmdline, auto_rack_dc="dc1")
    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, [node1, node2], time.time() + 60)
    host1 = next(h for h in hosts if h.address == str(node1.rpc_address))

    # A timeout that cannot bound a wait is rejected at the statement.
    with pytest.raises(InvalidRequest, match="expected an integer between 1 and"):
        await cql.run_async("ALTER CLUSTER WITH repair_hints_batchlog_flush_timeout_in_seconds = 0")
    await set_cluster_config(manager, cql, [node1, node2], hosts, "repair_hints_batchlog_flush_timeout_in_seconds", "2")

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}") as ks:
        # A batch is replayed once older than the smaller of twice write_request_timeout_in_ms
        # (30s scaled by build mode under the test harness) and the table's propagation
        # delay, so let the flush replay it right away.
        await cql.run_async(f"CREATE TABLE {ks}.tbl (pk int, ck int, PRIMARY KEY (pk, ck)) "
                            f"WITH tombstone_gc = {{'mode': 'repair', 'propagation_delay_in_seconds': '0'}}")

        # Leave a batch in the batchlog for the flush to pick up: fail its
        # removal once it has been written, and keep the periodic replay loop
        # from draining it in the meantime.
        await manager.api.enable_injection(node1.ip_addr, "storage_proxy_fail_remove_from_batchlog", one_shot=False)
        for node in (node1, node2):
            await manager.api.enable_injection(node.ip_addr, "skip_batch_replay", one_shot=False)
        # FallthroughRetryPolicy: the driver would otherwise retry the failed
        # batch on the pinned host until its request timeout.
        batch = SimpleStatement(f"BEGIN BATCH "
                                f"INSERT INTO {ks}.tbl (pk, ck) VALUES (0, 0); "
                                f"INSERT INTO {ks}.tbl (pk, ck) VALUES (1, 1); "
                                f"APPLY BATCH", retry_policy=FallthroughRetryPolicy())
        with pytest.raises(ServerError):
            await cql.run_async(batch, host=host1)
        await manager.api.disable_injection(node1.ip_addr, "storage_proxy_fail_remove_from_batchlog")

        # The batch lands on the batchlog endpoints picked by the coordinator,
        # which need not include the coordinator itself.
        counts = [(await cql.run_async("SELECT COUNT(*) FROM system.batchlog_v2", host=h))[0].count for h in hosts]
        logger.info(f"Batchlog rows per node: {counts}")
        assert sum(counts) > 0

        # Pause the write handlers, so whichever node holds the batch cannot
        # finish replaying it: the replay writes to both replicas.
        for node in (node1, node2):
            await manager.api.enable_injection(node.ip_addr, "storage_proxy_write_response_pause", one_shot=False)
            await manager.api.disable_injection(node.ip_addr, "skip_batch_replay")

        log1 = await manager.server_open_log(node1.server_id)
        # Two repairs while the replay stays stuck: the first checks that the
        # flush gives up at the timeout, the second that the node's flush
        # semaphore was released and a later repair is not stuck behind it.
        for attempt in (1, 2):
            mark1 = await log1.mark()
            start = time.time()
            await asyncio.wait_for(manager.api.repair(node1.ip_addr, ks, "tbl"), timeout=60)
            duration = time.time() - start
            logger.info(f"Repair {attempt} with a stuck batchlog replay completed in {duration}s")
            assert duration < 30
            # The flush gave up rather than waiting for the replay, and the
            # repair went ahead without it.
            await log1.wait_for("Sending repair_flush_hints_batchlog failed, continue to run repair",
                                from_mark=mark1, timeout=10)
        # Disabling releases the handlers parked in wait_for_message().
        for node in (node1, node2):
            await manager.api.disable_injection(node.ip_addr, "storage_proxy_write_response_pause")

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_keyspace_drop_during_data_sync_repair(manager):
    cfg = {
        'tablets_mode_for_new_keyspaces': 'disabled',
        'error_injections_at_startup': ['get_keyspace_erms_throw_no_such_keyspace']
    }
    await manager.server_add(config=cfg)

    cql = manager.get_cql()

    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    cql.execute("CREATE TABLE ks.tbl (pk int, ck int, PRIMARY KEY (pk, ck)) WITH tombstone_gc = {'mode': 'repair'}")

    await manager.server_add(config=cfg)

async def test_vnode_keyspace_describe_ring(manager: ScyllaClusterManager):
    cfg = {
        'tablets_mode_for_new_keyspaces': 'disabled',
    }
    servers = await manager.servers_add(2, config=cfg)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        keys = dict()
        cql = manager.get_cql()
        await cql.run_async(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY)")
        for i in range(100):
            key = random.randint(-1000000000, 1000000000)
            await cql.run_async(f"INSERT into {ks}.tbl (pk) VALUES({key})")
            token = (await cql.run_async(f"SELECT token(pk) from {ks}.tbl WHERE pk = {key}"))[0].system_token_pk
            keys[key] = token

        res = await manager.api.describe_ring(servers[0].ip_addr, ks)
        end_tokens = dict()
        for item in res:
            end_tokens[int(item['start_token'])] = int(item['end_token'])
            logger.debug(f"{item=}")
        logger.debug("Verifying that the describe_ring result covering the full token ring")
        sorted_tokens = sorted(end_tokens.keys())
        logger.debug(f"{sorted_tokens=}")
        for i in range(1, len(sorted_tokens)):
            assert end_tokens[sorted_tokens[i-1]] == sorted_tokens[i]
        assert end_tokens[sorted_tokens[-1]] == sorted_tokens[0]

        def get_ring_endpoints(token):
            for item in res:
                if int(item['start_token']) < int(item['end_token']):
                    if int(item['start_token']) < token <= int(item['end_token']):
                        return item['endpoints']
                elif token > int(item['start_token']) or token <= int(item['end_token']):
                    return item['endpoints']
            pytest.fail(f"Token {token} not found in describe_ring result")

        cql = manager.get_cql()
        for key, token in keys.items():
            natural_endpoints = await manager.api.natural_endpoints(servers[0].ip_addr, ks, "tbl", key)
            ring_endpoints = get_ring_endpoints(token)
            assert natural_endpoints == ring_endpoints, f"natural_endpoint mismatch describe_ring for {key=} {token=} {natural_endpoints=} {ring_endpoints=}"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_timtestamp_difference(manager):
    cmdline = [ "--smp", "1", "--logger-log-level", "api=trace", "--hinted-handoff-enabled", "0" ]
    node1, node2 = await manager.servers_add(2, cmdline=cmdline, auto_rack_dc="dc1")

    cql = manager.get_cql()

    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    cql.execute("CREATE TABLE ks.tbl (pk int, ck UUID, v text, PRIMARY KEY (pk, ck))")

    nodes = [node1, node2]
    host1, host2 = await wait_for_cql_and_get_hosts(cql, nodes, time.time() + 30)

    pk = 1
    ck = uuid.uuid1()
    v = 'ze-value'
    original_timestamp = 1000
    update1_timestamp = 2000
    update2_timestamp = 3000

    cql.execute(f"INSERT INTO ks.tbl (pk, ck, v) VALUES ({pk}, {ck}, '{v}') USING TIMESTAMP {original_timestamp}")

    async def write(node, timestamp):
        other_nodes = [n for n in nodes if n != node]

        for other_node in other_nodes:
            await manager.api.enable_injection(other_node.ip_addr, "database_apply", False, parameters={"ks_name": "ks", "cf_name": "tbl", "what": "throw"})

        query = f"UPDATE ks.tbl USING TIMESTAMP {timestamp} SET v = '{v}' WHERE pk = {pk} AND ck = {ck}"
        manager.get_cql().execute(SimpleStatement(query, consistency_level=ConsistencyLevel.ONE))

        for other_node in other_nodes:
            await manager.api.disable_injection(other_node.ip_addr, "database_apply")

        await manager.api.flush_keyspace(node.ip_addr, "ks")

    await write(node1, update1_timestamp)
    await write(node2, update2_timestamp)

    async def check(expected_timestamps):
        for host, expected_timestamp in expected_timestamps.items():
            rows = list(await cql.run_async(f"SELECT * FROM MUTATION_FRAGMENTS(ks.tbl) WHERE pk = {pk} AND ck = {ck} AND mutation_source > 'sstable:' ALLOW FILTERING", host=host))
            assert len(rows) == 1
            assert json.loads(rows[0].metadata)['columns']['v']['timestamp'] == expected_timestamp

    logger.info("Checking timestamps before repair")
    await check({host1: update1_timestamp, host2: update2_timestamp})

    await manager.api.repair(node1.ip_addr, "ks", "tbl")

    await asyncio.gather(*[manager.api.keyspace_compaction(node.ip_addr, "ks") for node in nodes])

    logger.info("Checking timestamps after repair")
    await check({host1: update2_timestamp, host2: update2_timestamp})

async def test_small_table_optimization_repair(manager):
    servers = await manager.servers_add(2, auto_rack_dc="dc1")

    cql = manager.get_cql()

    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND TABLETS = {'enabled': false}")
    cql.execute("CREATE TABLE ks.tbl (pk int, ck int, PRIMARY KEY (pk, ck)) WITH tombstone_gc = {'mode': 'repair'}")

    await manager.api.repair(servers[0].ip_addr, "ks", "tbl", small_table_optimization=True)

    rows = await cql.run_async(f"SELECT * from system.repair_history")
    assert len(rows) == 1


@pytest.mark.parametrize("repair_master", ["stale_node", "replica", "lagging_replica"])
async def test_small_table_optimization_repair_ignores_stale_data(manager: ScyllaClusterManager, repair_master: str):
    """Repair with small_table_optimization must not sync the data of a node which doesn't own it.

    With small_table_optimization, all normal token owners take part in the repair of the whole
    ring. A node which has data for tokens it no longer owns (it wasn't cleaned up after a
    topology change) doesn't receive the tombstones of this data. If the repair synced its data
    to the replicas, deleted data would be resurrected once the replicas purged the tombstone.

    Ignoring the data of such a node must not prevent the repair from syncing the same data
    between the replicas, so the test also has a row which the stale node and only some of the
    replicas have.

    1. Start 3 nodes on 3 racks, create a vnodes keyspace with RF=3 and write rows.
       Write more rows while node3 is down, so node3 misses them.
    2. Add a 4th node to the rack of node1. node1 loses some tokens to it, but keeps their data.
    3. Delete a row which node1 no longer owns and purge the tombstone on the replicas.
    4. Repair with small_table_optimization, started on node1, on a replica or on node3. The row
       must stay deleted, and node3 must get a row it missed, which node1 has but no longer owns.
       With node3 as the master, the master can receive this row from node1 first, in which case
       it has to ignore it and get it from a replica.
    """
    cmdline = ["--hinted-handoff-enabled", "0"]
    servers = await manager.servers_add(3, cmdline=cmdline, property_file=[
        {"dc": "dc1", "rack": "rack1"},
        {"dc": "dc1", "rack": "rack2"},
        {"dc": "dc1", "rack": "rack3"},
    ])
    stale_node, _, lagging_replica = servers

    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
                                          " AND tablets = {'enabled': false}") as ks:
        table = f"{ks}.tbl"
        await cql.run_async(f"CREATE TABLE {table} (pk int, ck int, v int, PRIMARY KEY (pk, ck))"
                            " WITH tombstone_gc = {'mode': 'immediate'}"
                            " AND compaction = {'class': 'NullCompactionStrategy'}")

        async def insert(keys, cl):
            await asyncio.gather(*[cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, ck, v) VALUES ({pk}, 0, {pk})",
                                                                consistency_level=cl)) for pk in keys])

        keys = range(64)
        await insert(keys, ConsistencyLevel.ALL)

        missed_keys = range(64, 128)
        await manager.server_stop_gracefully(lagging_replica.server_id)
        await insert(missed_keys, ConsistencyLevel.QUORUM)
        await manager.server_start(lagging_replica.server_id)
        await manager.servers_see_each_other(servers)

        for server in servers:
            await manager.api.keyspace_flush(server.ip_addr, ks, "tbl")

        new_node = await manager.server_add(cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
        replicas = [servers[1], lagging_replica, new_node]
        lagging_host = (await wait_for_cql_and_get_hosts(cql, [lagging_replica], time.time() + 60))[0]

        async def find_key_lost_by_stale_node(candidates) -> int:
            for key in candidates:
                endpoints = await manager.api.natural_endpoints(servers[1].ip_addr, ks, "tbl", str(key))
                if stale_node.ip_addr not in endpoints:
                    return key
            pytest.fail("Failed to find a partition which the stale node lost to the new node")

        # Whether the node has the partition in its sstables. Unlike a read with CQL, this works on a
        # node which is not a replica of the partition.
        async def has_partition(server: ServerInfo, key: int) -> bool:
            return bool(await manager.api.client.get_json(f"/column_family/sstables/by_key/{ks}:tbl",
                                                          host=server.ip_addr, params={"key": str(key)}))

        pk = await find_key_lost_by_stale_node(keys)
        missed_pk = await find_key_lost_by_stale_node(missed_keys)
        assert await has_partition(stale_node, pk)
        assert await has_partition(stale_node, missed_pk)
        assert not await has_partition(lagging_replica, missed_pk)

        await cql.run_async(SimpleStatement(f"DELETE FROM {table} WHERE pk = {pk} AND ck = 0", consistency_level=ConsistencyLevel.ALL))
        for server in replicas:
            await manager.api.keyspace_flush(server.ip_addr, ks, "tbl")
        # The tombstone is purgeable once its deletion time, which has second resolution, is in the past.
        await asyncio.sleep(2)
        for server in replicas:
            await manager.api.keyspace_compaction(server.ip_addr, ks, "tbl")
            assert not await has_partition(server, pk), f"the tombstone was not purged on {server.ip_addr}"
        assert await has_partition(stale_node, pk)

        master = {"stale_node": stale_node, "replica": replicas[0], "lagging_replica": lagging_replica}[repair_master]
        await manager.api.repair(master.ip_addr, ks, "tbl", small_table_optimization=True)

        rows = list(await cql.run_async(SimpleStatement(f"SELECT * FROM {table} WHERE pk = {pk}", consistency_level=ConsistencyLevel.ALL)))
        assert rows == [], f"deleted row was resurrected: {rows}"
        assert _row_states(cql, lagging_host, table, missed_pk)[0], "the repair didn't sync a row between the replicas"


@pytest.mark.parametrize("operation", ["rebuild", "bootstrap"])
async def test_small_table_optimization_node_ops_ignore_stale_data(manager: ScyllaClusterManager, operation: str):
    """Node operations with small_table_optimization must not sync the data of a node which doesn't own it.

    With small_table_optimization, a repair based node operation syncs the whole ring of a small
    table as a single range, with the neighbors of all ranges of the operation participating. A node
    which has data for tokens it no longer owns (it wasn't cleaned up after a topology change)
    doesn't receive the tombstones of this data. If the operation synced its data to the other
    nodes, deleted data would be resurrected once the replicas purged the tombstone.

    1. Start node1 (and node2 for rebuild), create a vnodes keyspace and write rows.
    2. Add node3. node1 loses some tokens to it, but keeps their data.
    3. Delete a row which node1 no longer owns and purge the tombstone on the replicas.
    4. Rebuild node2 (RF=2), or bootstrap a 3rd node (RF=1). node1 participates in both.
       The deleted row must not reach any other node.

    Ignoring the data of non-owners must not drop the data which the operation has to sync, so the
    test also checks that the operation synced a row from a source whose ownership is checked:
    * rebuild: node2 gets a row it missed from node3, the only participant which has it.
    * bootstrap: the new node gets a row from node1, the only participant which has it.
    """
    cmdline = ["--hinted-handoff-enabled", "0"]
    config = {
        # bootstrap is not repair based by default.
        "allowed_repair_based_node_ops": "replace,removenode,rebuild,bootstrap",
    }
    property_file = {"dc": "dc1", "rack": "rack1"}

    # The nodes get fixed tokens, so that which keys each node owns is the same in every run. With
    # random tokens, a new node sometimes takes none of the keys which the test needs. node1 gets
    # the token 0, and the 2nd node 2**62, so node1 loses (0, 2**62], which holds the deleted row,
    # to the 2nd node (RF=1) or to the 3rd node (RF=2, below).
    # * rebuild (RF=2): the 3rd node gets -2**62. node2 ends up a replica of (-2**62, 0] together
    #   with node1, and of (0, 2**62] together with the 3rd node, so both participate in its rebuild.
    # * bootstrap (RF=1): the 3rd node gets -2**62 and 2**62-1. It takes (2**62, -2**62] from
    #   node1, so node1 participates, and (0, 2**62-1] from node2, so it writes the deleted row
    #   if it syncs node1's stale copy.
    tokens = iter([[0], [2**62], [-2**62] if operation == "rebuild" else [-2**62, 2**62 - 1]])

    async def add_server() -> ServerInfo:
        node_tokens = next(tokens)
        return await manager.server_add(config=config | {"num_tokens": len(node_tokens),
                                                         "initial_token": ", ".join(str(t) for t in node_tokens)},
                                        cmdline=cmdline, property_file=property_file)

    rf = 2 if operation == "rebuild" else 1
    servers = [await add_server() for _ in range(rf)]
    stale_node = servers[0]

    cql = manager.get_cql()

    async with new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}}"
                                          " AND tablets = {'enabled': false}") as ks:
        table = f"{ks}.tbl"
        await cql.run_async(f"CREATE TABLE {table} (pk int, ck int, v int, PRIMARY KEY (pk, ck))"
                            " WITH tombstone_gc = {'mode': 'immediate'}"
                            " AND compaction = {'class': 'NullCompactionStrategy'}")

        async def insert(keys, cl):
            await asyncio.gather(*[cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, ck, v) VALUES ({pk}, 0, {pk})",
                                                                consistency_level=cl)) for pk in keys])

        async def endpoints(key: int) -> list[str]:
            return await manager.api.natural_endpoints(stale_node.ip_addr, ks, "tbl", str(key))

        # Whether the node has the partition in its sstables. Unlike a read with CQL, this works on a
        # node which is not a replica of the partition.
        async def has_partition(server: ServerInfo, key: int) -> bool:
            return bool(await manager.api.client.get_json(f"/column_family/sstables/by_key/{ks}:tbl",
                                                          host=server.ip_addr, params={"key": str(key)}))

        async def find_key(candidates, owner: ServerInfo | None = None, non_owner: ServerInfo | None = None) -> int:
            for key in candidates:
                eps = await endpoints(key)
                if (owner is None or owner.ip_addr in eps) and (non_owner is None or non_owner.ip_addr not in eps):
                    return key
            pytest.fail(f"Failed to find a partition owned by {owner} and not by {non_owner}")

        keys = range(64)
        await insert(keys, ConsistencyLevel.ALL)

        for server in servers:
            await manager.api.keyspace_flush(server.ip_addr, ks, "tbl")

        new_node = await add_server()

        if operation == "rebuild":
            # Rows which node2 misses, written after node3 joined, so that its bootstrap doesn't sync them.
            rebuilt_node = servers[1]
            missed_keys = range(64, 128)
            await manager.server_stop_gracefully(rebuilt_node.server_id)
            await insert(missed_keys, ConsistencyLevel.ONE)
            await manager.server_start(rebuilt_node.server_id)
            await manager.servers_see_each_other(await manager.running_servers())
            await manager.api.keyspace_flush(new_node.ip_addr, ks, "tbl")

        pk = await find_key(keys, non_owner=stale_node)
        assert await has_partition(stale_node, pk)
        replicas = [server for server in await manager.running_servers() if server.ip_addr in await endpoints(pk)]

        await cql.run_async(SimpleStatement(f"DELETE FROM {table} WHERE pk = {pk} AND ck = 0", consistency_level=ConsistencyLevel.ALL))
        for server in replicas:
            await manager.api.keyspace_flush(server.ip_addr, ks, "tbl")
        # The tombstone is purgeable once its deletion time, which has second resolution, is in the past.
        await asyncio.sleep(2)
        for server in replicas:
            await manager.api.keyspace_compaction(server.ip_addr, ks, "tbl")
            assert not await has_partition(server, pk), f"the tombstone was not purged on {server.ip_addr}"
        assert await has_partition(stale_node, pk)

        if operation == "rebuild":
            missed_pk = await find_key(missed_keys, non_owner=stale_node)
            assert await has_partition(new_node, missed_pk)
            assert not await has_partition(rebuilt_node, missed_pk)

            log = await manager.server_open_log(rebuilt_node.server_id)
            mark = await log.mark()
            await manager.rebuild_node(rebuilt_node.server_id)
            # rebuild_node() stops the node when the rebuild is done.
            await manager.server_start(rebuilt_node.server_id)

            assert await has_partition(rebuilt_node, missed_pk), "the rebuild didn't sync a row from a replica"
        else:
            stale_node_keys = [key for key in keys if stale_node.ip_addr in await endpoints(key)]

            joining_node = await add_server()
            log = await manager.server_open_log(joining_node.server_id)
            mark = None

            # A partition which the new node took from the stale node: only the stale node had it among
            # the participants of the bootstrap.
            taken_pk = await find_key(stale_node_keys, owner=joining_node)
            assert await has_partition(joining_node, taken_pk), "the bootstrap didn't sync a row from the stale node"

        await log.wait_for(f"sync data for keyspace={ks}, status=started, reason={operation}, "
                           f"small_table_optimization_tables=1, normal_tables=0", from_mark=mark)

        for server in await manager.running_servers():
            if server.server_id != stale_node.server_id:
                assert not await has_partition(server, pk), f"deleted row was resurrected on {server.ip_addr}"


@pytest.mark.parametrize("reason", ["rebuild", "bootstrap", "decommission"])
async def test_small_table_optimization_for_rbno_auto_detect_by_size(manager, reason):
    """Verify that the small table optimization is automatically enabled for a
    user table during repair based node operations based on the table's on-disk
    size, controlled by the small_table_optimization_for_rbno_max_table_size
    config option.

    Two user tables are created without listing any of them in the extra tables
    config option. One table is left empty (below the size threshold) and the
    other is populated and flushed so its on-disk size exceeds the threshold.
    During the node operation the small table must be optimized (single range)
    while the large one must fall back to the regular ranged repair. The decision
    is made by probing the table size on the replicas the operation syncs from,
    so it must hold for the join style operations where the data lives on the
    peers (bootstrap, rebuild) as well as for decommission where the data is
    local to the coordinating node.
    """
    ks = "auto_opt_ks"
    small_tbl = "small_tbl"
    big_tbl = "big_tbl"
    # A tiny threshold so that any flushed sstable exceeds it, while an empty
    # table stays below it.
    config = {
        "enable_small_table_optimization_for_rbno": True,
        "small_table_optimization_for_rbno_max_table_size": 1024,
        # bootstrap and decommission are not repair based by default, so enable
        # them explicitly (rebuild already is).
        "allowed_repair_based_node_ops": "replace,removenode,rebuild,bootstrap,decommission",
    }
    cmdline = ["--smp", "1", "--logger-log-level", "repair=info"]
    # decommission removes a node, so start with a spare so that the RF=2
    # keyspace still has enough replicas afterwards.
    initial_nodes = 3 if reason == "decommission" else 2
    servers = await manager.servers_add(initial_nodes, config=config, cmdline=cmdline, auto_rack_dc="dc1")

    cql = manager.get_cql()

    cql.execute(f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 2}} AND TABLETS = {{'enabled': false}}")
    cql.execute(f"CREATE TABLE {ks}.{small_tbl} (pk int PRIMARY KEY, v int)")
    cql.execute(f"CREATE TABLE {ks}.{big_tbl} (pk int PRIMARY KEY, v text)")
    # Populate only the big table and flush it so its on-disk size is well above
    # the configured threshold. The small table is left empty (0 bytes on disk)
    # and stays below the threshold.
    for i in range(100):
        cql.execute(f"INSERT INTO {ks}.{big_tbl} (pk, v) VALUES ({i}, '{'x' * 200}')")
    for s in servers:
        await manager.api.keyspace_flush(s.ip_addr, ks)

    # The sync-data repair is coordinated on the node that is joining or leaving,
    # so its log records the per-keyspace and per-table decisions. For bootstrap
    # the coordinator is the newly added node, which does not exist yet, so the
    # log is opened and scanned from the beginning after the node has joined.
    if reason == "bootstrap":
        coordinator = await manager.server_add(config=config, cmdline=cmdline,
                                               property_file={"dc": "dc1", "rack": "rack99"})
        log = await manager.server_open_log(coordinator.server_id)
        mark = None
    else:
        coordinator = servers[-1]
        log = await manager.server_open_log(coordinator.server_id)
        mark = await log.mark()
        if reason == "rebuild":
            await manager.rebuild_node(coordinator.server_id)
        else:
            await manager.decommission_node(coordinator.server_id)

    # The empty small table is auto-detected as small (optimized), the populated
    # big table exceeds the threshold and uses the regular ranged repair.
    await log.wait_for(
        f"small table optimization size check keyspace={ks}, table={small_tbl}, .*small_table_optimization=true",
        from_mark=mark)
    await log.wait_for(
        f"small table optimization size check keyspace={ks}, table={big_tbl}, .*small_table_optimization=false",
        from_mark=mark)
    await log.wait_for(
        f"sync data for keyspace={ks}, status=started, reason={reason}, "
        f"small_table_optimization_tables=1, normal_tables=1",
        from_mark=mark)


async def test_repair_rejects_equal_start_and_end_token(manager):
    """Verify that repair rejects a request where startToken == endToken.
    When start == end, the wrapping range (T, T] covers the full token ring,
    causing an unintended full repair instead of a no-op.
    Reproduces https://scylladb.atlassian.net/browse/CUSTOMER-358
    """
    servers = await manager.servers_add(2, auto_rack_dc="dc1")

    cql = manager.get_cql()

    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND TABLETS = {'enabled': false}")
    cql.execute("CREATE TABLE ks.tbl (pk int PRIMARY KEY)")

    token = "1558831538804957103"
    params = {
        "columnFamilies": "tbl",
        "startToken": token,
        "endToken": token,
    }
    with pytest.raises(HTTPError, match="Start and end tokens must be different"):
        await manager.api.client.post_json(f"/storage_service/repair_async/ks",
                                           host=servers[0].ip_addr, params=params)


# ---------------------------------------------------------------------------
# SCYLLADB-3944: repair of a token range that spans several vnode ranges with
# different replica sets.
#
# get_neighbors() derives the participants of a repaired range from the range's
# *end token* only, so a caller (e.g. Scylla Manager) that asked for a merged
# range silently got the replica set of the last sub-range. The "all replicas
# participated" guard before recording system.repair_history compared only a
# participant *count* against RF, which the wrong-but-correctly-sized set
# passed, so the whole merged range was recorded as repaired even though a
# real replica of the first sub-range never took part. With tombstone_gc =
# {'mode': 'repair'} that unlocked tombstone GC on a range that was never
# actually repaired against all of its replicas -> data resurrection.
#
# Fixed by splitting user-requested ranges on the local replica-set boundaries
# in repair_service::do_repair_start() (repair/repair.cc), and by recording
# repair history only when the participant identities match the range's
# replicas in update_system_repair_table() (repair/row_level.cc).
# ---------------------------------------------------------------------------

# Four single-token nodes, interleaving the two DCs, so that two adjacent vnode
# ranges share their dc1 replicas but differ in their dc2 replica -- the same
# shape as the customer cluster (FRA RF=3 identical, GRA RF=1 differing).
_RING = [
    # (dc, rack, token)
    ("dc1", "rack1", -4611686018427387904),
    ("dc2", "rack1", -2305843009213693952),
    ("dc1", "rack2", 0),
    ("dc2", "rack1", 2305843009213693952),
]


async def _add_ring(manager: ScyllaClusterManager, cmdline: list[str]) -> list[ServerInfo]:
    """Bring up the fixed ring above and return the servers in ring-token order."""
    servers = []
    for dc, rack, token in _RING:
        servers.append(await manager.server_add(
            config={
                "tablets_mode_for_new_keyspaces": "disabled",
                "num_tokens": 1,
                "initial_token": str(token),
            },
            property_file={"dc": dc, "rack": rack},
            cmdline=cmdline))
    return servers


def _find_split_replica_set(ring) -> tuple[int, int, int, set[str], set[str]]:
    """Find two adjacent, non-wrapping ranges (a, b] and (b, c] whose replica sets differ.

    Returns (a, b, c, replicas_of_ab, replicas_of_bc).
    """
    entries = [(int(e["start_token"]), int(e["end_token"]), frozenset(e["endpoints"])) for e in ring]
    entries = [e for e in entries if e[0] < e[1]]  # drop the wrapping range
    entries.sort()
    for (a, b, eps_ab), (b2, c, eps_bc) in zip(entries, entries[1:]):
        if b == b2 and eps_ab != eps_bc:
            return a, b, c, set(eps_ab), set(eps_bc)
    pytest.fail(f"No two adjacent ranges with differing replica sets in {entries}")


async def _repair_range(manager: ScyllaClusterManager, node_ip: str, ks: str, table: str, start: int, end: int):
    await manager.api.repair(node_ip, ks, table, ranges=f"{start}:{end}")


def _row_states(cql, host, table: str, pk: int) -> tuple[bool, bool]:
    """Return (has_live_row, has_tombstone) for pk's clustering rows in the local
    data of the given host, read via MUTATION_FRAGMENTS."""
    has_live_row = False
    has_tombstone = False
    for row in cql.execute(f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = {pk}", host=host):
        if row.partition_region != 2:  # only clustering rows
            continue
        metadata = json.loads(row.metadata)
        tombstone = metadata.get("tombstone")
        marker = metadata.get("marker")
        if tombstone is None or (marker is not None and tombstone["timestamp"] < marker["timestamp"]):
            has_live_row = True
        if tombstone is not None:
            has_tombstone = True
    return has_live_row, has_tombstone


async def _repair_history(cql, host, ks: str) -> list[tuple[int, int]]:
    rows = list(cql.execute("SELECT keyspace_name, range_start, range_end FROM system.repair_history", host=host))
    return sorted((r.range_start, r.range_end) for r in rows if r.keyspace_name == ks)


async def test_repair_history_not_recorded_for_range_spanning_replica_sets(manager: ScyllaClusterManager):
    """Repairing a range that spans two different replica sets must not claim the
    whole range as repaired.

    The ring is built so that two adjacent vnode ranges (a, b] and (b, c] have the
    same dc1 replicas but a different dc2 replica. We ask for the merged range
    (a, c]. Before the fix, its end token c selected the replica set of (b, c], so
    the dc2 replica of (a, b] was left out of the repair -- yet system.repair_history
    ended up claiming (a, c] was repaired on the nodes that did participate.

    Asserted: the merged range is split on the vnode boundary and each sub-range is
    repaired against its own replica set, so (a, b] is recorded on exactly the
    replicas of (a, b] and (b, c] on exactly the replicas of (b, c] (the history is
    broadcast to exactly the set of participants). Conversely, no node may record a
    range covering (a, c], because no single replica set repaired all of it.
    """
    cmdline = ["--smp", "1", "--hinted-handoff-enabled", "0"]
    servers = await _add_ring(manager, cmdline)
    by_ip = {s.ip_addr: s for s in servers}

    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    host_by_ip = {h.address: h for h in hosts}
    assert set(by_ip) <= set(host_by_ip), f"driver hosts {sorted(host_by_ip)} != servers {sorted(by_ip)}"

    async with new_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1} "
            "AND tablets = {'enabled': false}") as ks:
        cql.execute(f"CREATE TABLE {ks}.tbl (pk int, ck int, PRIMARY KEY (pk, ck)) "
                    "WITH tombstone_gc = {'mode': 'repair', 'propagation_delay_in_seconds': '0'}")

        ring = await manager.api.describe_ring(servers[0].ip_addr, ks)
        a, b, c, eps_ab, eps_bc = _find_split_replica_set(ring)
        logger.info(f"({a}, {b}] -> {sorted(eps_ab)}")
        logger.info(f"({b}, {c}] -> {sorted(eps_bc)}")

        # The replica that owns the first sub-range but not the second one.
        excluded = eps_ab - eps_bc
        assert len(excluded) == 1, f"expected exactly one differing replica, got {excluded}"
        excluded_ip = excluded.pop()

        # Repair must be driven by a node that replicates the whole merged range.
        coordinator_ip = next(iter(eps_ab & eps_bc))
        logger.info(f"Repairing merged range ({a}, {c}] from {coordinator_ip}; "
                    f"{excluded_ip} is a replica of ({a}, {b}] only")

        await _repair_range(manager, coordinator_ip, ks, "tbl", a, c)

        history = {ip: await _repair_history(cql, host_by_ip[ip], ks) for ip in by_ip}
        for ip, rows in history.items():
            logger.info(f"repair_history on {ip}: {rows}")

        # Nobody may claim to have repaired a range whose replicas did not all take part.
        over_extended = [(ip, s, e) for ip, rows in history.items() for (s, e) in rows
                         if s <= a and e >= c]
        assert not over_extended, (
            f"repair_history claims the merged range ({a}, {c}] was repaired on "
            f"{[ip for ip, _, _ in over_extended]}, but replica {excluded_ip} of "
            f"sub-range ({a}, {b}] did not participate (its history: {history[excluded_ip]})")

        # The repair must not be a no-op either: the merged range is split on the
        # vnode boundary and each sub-range is recorded on exactly its replicas.
        for rng, replicas in [((a, b), eps_ab), ((b, c), eps_bc)]:
            recorded_on = {ip for ip, rows in history.items() if rng in rows}
            assert recorded_on == replicas, (
                f"expected sub-range ({rng[0]}, {rng[1]}] to be recorded in "
                f"repair_history on exactly its replicas {sorted(replicas)}, "
                f"but it was recorded on {sorted(recorded_on)}")


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_data_resurrection_from_repair_range_spanning_replica_sets(manager: ScyllaClusterManager):
    """End-to-end reproducer for the customer's data resurrection.

    1. Insert a row whose token falls into the first of two adjacent vnode ranges
       with differing replica sets.
    2. Delete it while the dc2 replica of that sub-range rejects writes (database_apply
       injection) and hints are off, so that replica keeps the live row and no tombstone.
    3. Repair the *merged* range. Before the fix, that replica did not own the
       merged range's end token, so it was not a participant and kept its live
       row -- but repair_history was recorded for the whole merged range anyway.
    4. tombstone_gc = repair then considered the tombstone collectable on the
       nodes that did participate; a major compaction purged it.
    5. The stale live row on the excluded replica was the only surviving version:
       the deleted row came back.

    With the fix, the merged range is split on the vnode boundary, the excluded
    replica participates in the repair of its own sub-range (receiving the
    tombstone), and the deleted row stays deleted.
    """
    # repair_hints_batchlog_flush_cache_time_in_ms defaults to 60s; with the cache on,
    # repair records the batchlog manager's last_replay time instead of "now", which can
    # be tens of seconds stale -- older than our tombstone, so nothing would ever be
    # collectable. Disabling the cache makes the recorded repair time the actual repair time.
    cmdline = ["--smp", "1", "--hinted-handoff-enabled", "0", "--enable-cache", "0",
               "--repair-hints-batchlog-flush-cache-time-in-ms", "0"]
    servers = await _add_ring(manager, cmdline)
    by_ip = {s.ip_addr: s for s in servers}

    cql = manager.get_cql()
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    host_by_ip = {h.address: h for h in hosts}

    async with new_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1} "
            "AND tablets = {'enabled': false}") as ks:
        table = f"{ks}.tbl"
        cql.execute(f"CREATE TABLE {table} (pk int, ck int, PRIMARY KEY (pk, ck)) "
                    "WITH tombstone_gc = {'mode': 'repair', 'propagation_delay_in_seconds': '0'}")

        ring = await manager.api.describe_ring(servers[0].ip_addr, ks)
        a, b, c, eps_ab, eps_bc = _find_split_replica_set(ring)
        excluded_ip = (eps_ab - eps_bc).pop()
        coordinator_ip = next(iter(eps_ab & eps_bc))
        participants = [by_ip[ip] for ip in eps_bc]

        # Pick a key that lands in (a, b] -- the sub-range whose replica set is dropped.
        # Probe by writing throw-away keys, reading their tokens, then wiping the table.
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {table} (pk, ck) VALUES ({k}, 0)")
                               for k in range(200)])
        pk = next((r[0] for r in cql.execute(f"SELECT pk, token(pk) FROM {table}")
                   if a < r[1] <= b), None)
        assert pk is not None, f"no key among the probes has a token in ({a}, {b}]"
        cql.execute(f"TRUNCATE {table}")
        logger.info(f"Using pk={pk}, excluded replica {excluded_ip}, coordinator {coordinator_ip}")

        cql.execute(SimpleStatement(f"INSERT INTO {table} (pk, ck) VALUES ({pk}, 0)",
                                    consistency_level=ConsistencyLevel.ALL))

        # Make the excluded replica reject the delete, so it keeps the live row and never
        # sees a tombstone. The other two replicas satisfy CL=TWO, so the delete succeeds.
        excluded_log = await manager.server_open_log(by_ip[excluded_ip].server_id)
        mark = await excluded_log.mark()
        await manager.api.enable_injection(excluded_ip, "database_apply", one_shot=False,
                                           parameters={"ks_name": ks, "cf_name": "tbl", "what": "throw"})
        cql.execute(SimpleStatement(f"DELETE FROM {table} WHERE pk = {pk} AND ck = 0",
                                    consistency_level=ConsistencyLevel.TWO))
        # The delete returns once the two dc1 replicas ack it, which can be before its
        # mutation reaches the excluded replica; disabling the injection at that point
        # would let the late mutation apply the tombstone after all. Wait for the
        # rejection instead. The excluded replica logs it as a replica, or as a
        # coordinator when the driver routed the delete through it; both messages
        # carry the injected error text.
        await excluded_log.wait_for(f"injected error for {ks}.tbl", from_mark=mark)
        await manager.api.disable_injection(excluded_ip, "database_apply")

        # Verify the injection produced the hazardous state: the excluded replica
        # kept the live row and never saw the tombstone, while the other replicas
        # of (a, b] did get it.
        live, dead = _row_states(cql, host_by_ip[excluded_ip], table, pk)
        assert live and not dead, (
            f"expected {excluded_ip} to hold the live row and no tombstone, "
            f"got has_live_row={live} has_tombstone={dead}")
        for ip in eps_ab - {excluded_ip}:
            live, dead = _row_states(cql, host_by_ip[ip], table, pk)
            assert dead, f"expected the tombstone on replica {ip} of ({a}, {b}]"

        # gc_before is derived from the repair time, at gc_clock's second
        # granularity; wait out the granularity so the tombstone is strictly
        # older than the repair. This is a fixed clock gap, not a condition that
        # can be polled for, and USING TIMESTAMP would not help: tombstone GC
        # compares the tombstone's deletion time, not its write timestamp.
        await asyncio.sleep(2)

        logger.info(f"Repairing merged range ({a}, {c}] from {coordinator_ip}")
        await _repair_range(manager, coordinator_ip, ks, "tbl", a, c)

        # The repair must not be a no-op: each sub-range of the split must be
        # recorded on exactly its replicas, including the excluded one for (a, b].
        history = {ip: await _repair_history(cql, host_by_ip[ip], ks) for ip in by_ip}
        for rng, replicas in [((a, b), eps_ab), ((b, c), eps_bc)]:
            recorded_on = {ip for ip, rows in history.items() if rng in rows}
            assert recorded_on == replicas, (
                f"expected sub-range ({rng[0]}, {rng[1]}] to be recorded in "
                f"repair_history on exactly its replicas {sorted(replicas)}, "
                f"but it was recorded on {sorted(recorded_on)}")

        # Purge the tombstone on the nodes that consider the range repaired.
        # consider_only_existing_data makes the major compaction skip the commitlog check
        # (which would otherwise clamp gc_before to the age of the still-active segment);
        # gc_before itself still comes from the repair history, which is what is under test.
        for server in participants:
            await manager.api.keyspace_flush(server.ip_addr, ks, "tbl")
            await manager.api.keyspace_compaction(server.ip_addr, ks, "tbl",
                                                  consider_only_existing_data=True)

        # Diagnostics only -- deliberately not asserted. The repair was split into
        # per-replica-set sub-ranges (asserted above), so the excluded replica got
        # the tombstone; whether a given node has purged it by now is a compaction
        # timing detail. Either way the row must stay deleted, asserted below.
        for ip, host in host_by_ip.items():
            frags = list(cql.execute(
                f"SELECT * FROM MUTATION_FRAGMENTS({table}) WHERE pk = {pk}", host=host))
            logger.info(f"mutation fragments on {ip}: {frags}")

        rows = list(cql.execute(SimpleStatement(f"SELECT * FROM {table} WHERE pk = {pk}",
                                                consistency_level=ConsistencyLevel.ALL)))
        assert rows == [], f"deleted row was resurrected: {rows}"


async def test_repair_history_not_recorded_with_ignore_nodes(manager: ScyllaClusterManager):
    """A repair with ignore_nodes must not record repair history.

    An ignored node's hints and batchlog are not flushed before the repair, and
    it may hold writes for the repaired ranges as a coordinator, even if it is
    not a replica of them. Recording the repair time would let tombstone GC
    purge tombstones which may still shadow those writes, resurrecting them
    when they are replayed.

    Nodes A and B in dc1 replicate every range, node C in dc2 replicates none,
    so the ignored node does not stop the history update by being a replica
    that did not participate. With C up, a repair records history (the
    control). With C down and ignored, it must not. With C down and not
    ignored, it must not either (the existing behaviour, as a baseline).

    Regression test for SCYLLADB-5322.
    """
    cfg = {"tablets_mode_for_new_keyspaces": "disabled"}
    cmdline = ["--smp", "1", "--repair-hints-batchlog-flush-cache-time-in-ms", "0"]
    node_a = await manager.server_add(config=cfg, cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack1"})
    node_b = await manager.server_add(config=cfg, cmdline=cmdline, property_file={"dc": "dc1", "rack": "rack2"})
    node_c = await manager.server_add(config=cfg, cmdline=cmdline, property_file={"dc": "dc2", "rack": "rack1"})

    cql = manager.get_cql()
    host_a, host_b = await wait_for_cql_and_get_hosts(cql, [node_a, node_b], time.time() + 60)

    async def history(ks: str, table: str) -> dict[str, int]:
        """The number of repair_history rows of the table on nodes A and B"""
        counts = await asyncio.gather(*(
            cql.run_async("SELECT COUNT(*) FROM system.repair_history "
                          f"WHERE keyspace_name = '{ks}' AND table_name = '{table}' ALLOW FILTERING", host=host)
            for host in (host_a, host_b)))
        return {node.ip_addr: rows[0].count for node, rows in zip((node_a, node_b), counts)}

    async with new_test_keyspace(manager,
            "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2} AND tablets = {'enabled': false}") as ks:
        for table in ("control", "ignored", "down"):
            cql.execute(f"CREATE TABLE {ks}.{table} (pk int, ck int, PRIMARY KEY (pk, ck)) "
                        "WITH tombstone_gc = {'mode': 'repair', 'propagation_delay_in_seconds': '0'}")

        await manager.api.repair(node_a.ip_addr, ks, "control")
        control = await history(ks, "control")
        logger.info(f"repair_history of the control table: {control}")
        assert all(control.values()), f"a repair with all nodes up did not record repair history: {control}"

        await manager.server_stop_gracefully(node_c.server_id)
        await manager.server_not_sees_other_server(node_a.ip_addr, node_c.ip_addr)

        await manager.api.repair(node_a.ip_addr, ks, "ignored", ignore_nodes=node_c.ip_addr)
        ignored = await history(ks, "ignored")
        assert not any(ignored.values()), f"a repair with ignore_nodes recorded repair history: {ignored}"

        await manager.api.repair(node_a.ip_addr, ks, "down")
        down = await history(ks, "down")
        assert not any(down.values()), f"a repair with a down node recorded repair history: {down}"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_topology_barrier_aborts_vnode_repair_pinning_stale_versions(manager: ManagerClient):
    """Verify that a topology barrier is not blocked behind a long-running
    user-requested vnode repair.

    Such a repair holds its effective_replication_map, and thus pins a stale
    token metadata version, for its entire duration. The topology barrier
    (raft_topology_cmd::barrier_and_drain) waits for stale versions to be
    released, so before the fix a topology operation like decommission would
    stall until the repair finished, potentially for hours.

    The test pauses a repair mid-ranges with an error injection so it keeps
    holding the effective_replication_map, then decommissions another node.
    The barrier must abort the repair instead of waiting for it: the repair
    ends up FAILED and the decommission completes.
    Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-93
    """
    injection = "repair_shard_repair_task_impl_do_repair_ranges"
    servers = await manager.servers_add(3, auto_rack_dc="dc1")

    cql = manager.get_cql()

    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND TABLETS = {'enabled': false}")
    cql.execute("CREATE TABLE ks.tbl (pk int PRIMARY KEY)")
    for i in range(100):
        cql.execute(f"INSERT INTO ks.tbl (pk) VALUES ({i})")

    log = await manager.server_open_log(servers[0].server_id)
    mark = await log.mark()

    # Pause the repair once more than half of its ranges are done, while it
    # still holds the effective_replication_map.
    await manager.api.enable_injection(servers[0].ip_addr, injection, one_shot=True)
    sequence_number = await manager.api.client.post_json("/storage_service/repair_async/ks",
                                                         host=servers[0].ip_addr,
                                                         params={"columnFamilies": "tbl"})
    await log.wait_for(f"{injection}: waiting for message", from_mark=mark)

    # The decommission's topology barrier must find the pinned stale version
    # and abort the repair rather than wait for it.
    decommission = asyncio.create_task(manager.decommission_node(servers[2].server_id))
    await log.wait_for("Aborting repair job because it pins stale token metadata version", from_mark=mark)

    # Let the paused repair resume; it observes the abort at the next range
    # boundary and releases the effective_replication_map, unblocking the
    # barrier.
    await manager.api.message_injection(servers[0].ip_addr, injection)
    await manager.api.disable_injection(servers[0].ip_addr, injection)

    await decommission

    status = await manager.api.client.get_json("/storage_service/repair_status",
                                               host=servers[0].ip_addr,
                                               params={"id": str(sequence_number)})
    assert status == "FAILED"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_tablet_migration_barrier_does_not_abort_vnode_repair(manager: ManagerClient):
    """Verify that a tablet migration barrier does not abort a running
    user-requested vnode repair.

    Tablet load balancing runs the same barrier_and_drain as node operations,
    and every migration stage bumps the topology version, so a running vnode
    repair always pins a stale version from the barrier's point of view. Only
    node operations may evict the repair; a balancing-only barrier must wait
    for it instead. Otherwise continuous balancing, e.g. during a
    vnodes-to-tablets migration, would keep killing vnode repairs until the
    operator disables balancing via the API.

    The test pauses a vnode repair mid-ranges so it keeps holding its
    effective_replication_map, starts a tablet migration, waits until the
    migration's barrier is waiting for the pinned stale version, then resumes
    the repair. The repair must complete successfully, without being aborted,
    and the migration must finish after it.
    """
    injection = "repair_shard_repair_task_impl_do_repair_ranges"
    servers = await manager.servers_add(2, auto_rack_dc="dc1")
    await manager.disable_tablet_balancing()

    cql = manager.get_cql()

    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND TABLETS = {'enabled': false}")
    cql.execute("CREATE TABLE ks.tbl (pk int PRIMARY KEY)")
    for i in range(100):
        cql.execute(f"INSERT INTO ks.tbl (pk) VALUES ({i})")

    cql.execute("CREATE KEYSPACE tablet_ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND TABLETS = {'initial': 1}")
    cql.execute("CREATE TABLE tablet_ks.tbl (pk int PRIMARY KEY)")
    cql.execute("INSERT INTO tablet_ks.tbl (pk) VALUES (0)")

    tablet_token = 0  # Doesn't matter since there is one tablet
    replica = await get_tablet_replica(manager, servers[0], "tablet_ks", "tbl", tablet_token)
    host_ids = [await manager.get_host_id(s.server_id) for s in servers]
    dst_host = host_ids[1] if replica[0] == host_ids[0] else host_ids[0]

    log = await manager.server_open_log(servers[0].server_id)
    mark = await log.mark()

    # Pause the repair once more than half of its ranges are done, while it
    # still holds the effective_replication_map.
    await manager.api.enable_injection(servers[0].ip_addr, injection, one_shot=True)
    sequence_number = await manager.api.client.post_json("/storage_service/repair_async/ks",
                                                         host=servers[0].ip_addr,
                                                         params={"columnFamilies": "tbl"})
    await log.wait_for(f"{injection}: waiting for message", from_mark=mark)

    # Start a tablet migration. Its barrier waits behind the token metadata
    # version pinned by the paused repair, but must not abort the repair.
    migration = asyncio.create_task(
        manager.api.move_tablet(servers[0].ip_addr, "tablet_ks", "tbl",
                                replica[0], replica[1], dst_host, 0, tablet_token))
    await log.wait_for("waiting for stale token metadata versions to be released", from_mark=mark)

    # Resume the repair; it releases the effective_replication_map when it
    # completes, which unblocks the migration's barrier.
    await manager.api.message_injection(servers[0].ip_addr, injection)
    await manager.api.disable_injection(servers[0].ip_addr, injection)

    await migration

    status = await manager.api.client.get_json("/storage_service/repair_status",
                                               host=servers[0].ip_addr,
                                               params={"id": str(sequence_number)})
    assert status == "SUCCESSFUL"


async def test_repair_rejects_invalid_ranges_parallelism(manager):
    """Verify that repair rejects invalid ranges_parallelism values.

    ranges_parallelism was parsed with strtol without checking that anything
    was parsed, so a non-numeric value silently became 0, and any value below
    1 initialized the per-task semaphore with no units, hanging the repair
    forever.
    """
    servers = await manager.servers_add(2, auto_rack_dc="dc1")

    cql = manager.get_cql()

    cql.execute("CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND TABLETS = {'enabled': false}")
    cql.execute("CREATE TABLE ks.tbl (pk int PRIMARY KEY)")

    for value, error in [("0", "invalid ranges_parallelism"),
                         ("-1", "invalid ranges_parallelism"),
                         ("-2", "invalid ranges_parallelism"),
                         ("abc", "cannot parse integer"),
                         ("1x", "cannot parse integer")]:
        params = {"columnFamilies": "tbl", "ranges_parallelism": value}
        with pytest.raises(HTTPError, match=error):
            await manager.api.client.post_json("/storage_service/repair_async/ks",
                                               host=servers[0].ip_addr, params=params)

    # A positive value, and omitting the option altogether, must keep working.
    # repair_status without a timeout blocks until the repair reaches a
    # terminal state, so the status read below is not racy.
    for params in [{"columnFamilies": "tbl", "ranges_parallelism": "1"},
                   {"columnFamilies": "tbl"}]:
        sequence_number = await manager.api.client.post_json("/storage_service/repair_async/ks",
                                                             host=servers[0].ip_addr, params=params)
        status = await manager.api.client.get_json("/storage_service/repair_status",
                                                   host=servers[0].ip_addr,
                                                   params={"id": str(sequence_number)})
        assert status == "SUCCESSFUL"


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize('stopped', ['master', 'follower'])
async def test_shutdown_during_repair_write(manager: ScyllaClusterManager, storage_config: FeatureConfig, stopped: str):
    """
    A repair node seals the sstable it is writing when its repair_meta is
    stopped. Stopping either node while the master is held after the row
    exchange must seal it before system_keyspace shutdown unplugs the
    sstables registry: drain aborts and waits for the master's repair fiber,
    and repair_service::shutdown() stops the follower's repair_meta. On object
    storage sealing after that aborts the node.

    Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-4888 (master)
    and https://scylladb.atlassian.net/browse/SCYLLADB-4366 (follower)
    """
    # The failed repair is retried after min_reschedule_time (5s), and nothing wakes the
    # coordinator after that until the next load stats refresh.
    cfg = storage_config.get_cluster_cfg({'hinted_handoff_enabled': False,
                                          'tablet_load_stats_refresh_interval_in_seconds': 1})
    servers = await manager.servers_add(2, config=cfg, cmdline=['--logger-log-level', 'repair=debug'], property_file=[
        {'dc': 'dc1', 'rack': 'r1'},
        {'dc': 'dc1', 'rack': 'r2'}
    ])
    await manager.disable_tablet_balancing()
    cql, _ = await manager.get_ready_cql(servers)
    keyspace_opts = storage_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 1}")
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int)")

        # Give each node a row the other lacks, so that both the master and
        # the follower receive rows, whichever node gets which role.
        for pk, (up, down) in enumerate([(servers[0], servers[1]), (servers[1], servers[0])]):
            await manager.server_stop_gracefully(down.server_id)
            cql = await reconnect_driver(manager)
            [host] = await wait_for_cql_and_get_hosts(cql, [up], time.time() + 60)
            await cql.run_async(SimpleStatement(f"INSERT INTO {ks}.test (pk, v) VALUES ({pk}, {pk})",
                                                consistency_level=ConsistencyLevel.ONE), host=host)
            await manager.server_start(down.server_id)
        cql = await reconnect_driver(manager)
        await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

        logs = [await manager.server_open_log(s.server_id) for s in servers]
        marks = [await log.mark() for log in logs]
        for s in servers:
            await manager.api.enable_injection(s.ip_addr, 'repair_finish_wait', one_shot=False)
        response = await manager.api.tablet_repair(servers[0].ip_addr, ks, 'test', 'all', await_completion=False)

        waits = [asyncio.create_task(log.wait_for(r'Started Row Level Repair \(Follower\)', from_mark=mark, timeout=60))
                 for log, mark in zip(logs, marks)]
        done, pending = await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        follower_idx = waits.index(done.pop())
        follower, master, master_log = servers[follower_idx], servers[1 - follower_idx], logs[1 - follower_idx]
        await manager.api.wait_for_injection_enter(master.ip_addr, 'repair_finish_wait')

        if stopped == 'master':
            # Release the held repair once drain waits for it, or, if drain does
            # not wait, once drain is over and the registry is unplugged.
            stop_mark = await master_log.mark()
            stop_task = asyncio.create_task(manager.server_stop_gracefully(master.server_id))
            await master_log.wait_for('Aborting running repairs and waiting for them to finish|Shutting down local storage was successful',
                                      from_mark=stop_mark)
            await manager.api.message_injection(master.ip_addr, 'repair_finish_wait')
            await stop_task
            await manager.api.disable_injection(follower.ip_addr, 'repair_finish_wait')
            await manager.server_start(master.server_id)
        else:
            await manager.server_stop_gracefully(follower.server_id)
            await manager.api.message_injection(master.ip_addr, 'repair_finish_wait')
            await manager.api.disable_injection(master.ip_addr, 'repair_finish_wait')
            await manager.server_start(follower.server_id)

        status = await manager.api.wait_task(servers[0].ip_addr, response['tablet_task_id'])
        assert status is not None and status['state'] == 'done', f"repair did not finish successfully: {status}"

        cql = await reconnect_driver(manager)
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        for host in hosts:
            rows = await cql.run_async(SimpleStatement(f"SELECT pk, v FROM {ks}.test",
                                                       consistency_level=ConsistencyLevel.ONE), host=host)
            assert sorted((r.pk, r.v) for r in rows) == [(0, 0), (1, 1)]


SKETCH_METRICS = ("rx_sketch_cells_nr", "sketch_decoded_nr", "sketch_fallback_nr", "sketch_extended_nr",
                  "sketch_reference_hit_nr", "sketch_in_sync_nr", "sketch_declined_nr", "rx_hashes_nr", "rx_row_nr")


async def sketch_metrics(manager, servers):
    """Repair sketch metrics per server id."""
    out = {}
    for s in servers:
        m = await manager.metrics.query(s.ip_addr)
        out[s.server_id] = {k: m.get(f"scylla_repair_{k}") or 0 for k in SKETCH_METRICS}
    return out


async def repair_metrics_delta(manager, servers, repair):
    """Runs repair() and returns (master, delta): the master is the server that
    received the sketches, or the row hash lists, and delta its metrics delta.
    Followers also count received hashes (the ones the master pulls by), so the
    master is the one with the most sketch activity, then the most hashes."""
    before = await sketch_metrics(manager, servers)
    await repair()
    after = await sketch_metrics(manager, servers)
    delta = {sid: {k: after[sid][k] - before[sid][k] for k in SKETCH_METRICS} for sid in after}
    master = max(delta, key=lambda sid: (delta[sid]["rx_sketch_cells_nr"] + delta[sid]["sketch_in_sync_nr"] + delta[sid]["sketch_declined_nr"], delta[sid]["rx_hashes_nr"]))
    return master, delta[master]


async def rows_received(manager, servers):
    return sum(v["rx_row_nr"] for v in (await sketch_metrics(manager, servers)).values())


async def sketch_servers(manager, config=None, cmdline=()):
    """3 nodes, one shard each, no hints."""
    cmdline = ["--smp", "1", "--hinted-handoff-enabled", "0", *cmdline]
    servers = await manager.servers_add(3, cmdline=cmdline, config=config or {}, auto_rack_dc="dc1")
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    return servers, cql


def sketch_keyspace(manager, tablets):
    tablets_opt = "{'initial': 1}" if tablets else "{'enabled': false}"
    return new_test_keyspace(manager, f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}} AND tablets = {tablets_opt}")


async def fill_table(cql, ks, rows):
    cql.execute(f"CREATE TABLE {ks}.tbl (pk int PRIMARY KEY, v int)")
    insert = cql.prepare(f"INSERT INTO {ks}.tbl (pk, v) VALUES (?, ?)")
    insert.consistency_level = ConsistencyLevel.ALL
    for start in range(0, rows, 2000):
        await asyncio.gather(*[cql.run_async(insert, (pk, pk)) for pk in range(start, min(rows, start + 2000))])


async def write_skipping(manager, cql, ks, skipped, pks, cl, value):
    """Writes (pk, value(pk)) for pk in pks while the replicas in `skipped` fail to apply.
    The injection stays enabled until every skipped replica counted a failed write
    for each pk, since the write can still be in flight there when the CL is met."""
    async def writes_failed(s):
        metrics = await manager.metrics.query(s.ip_addr)
        return int(metrics.get("scylla_database_total_writes_failed") or 0)

    before = {s.server_id: await writes_failed(s) for s in skipped}
    for s in skipped:
        await manager.api.enable_injection(s.ip_addr, "database_apply", False, parameters={"ks_name": ks, "cf_name": "tbl", "what": "throw"})
    stmt = cql.prepare(f"INSERT INTO {ks}.tbl (pk, v) VALUES (?, ?)")
    stmt.consistency_level = cl
    await asyncio.gather(*[cql.run_async(stmt, (pk, value(pk))) for pk in pks])
    for s in skipped:
        async def dropped_all(s=s):
            return True if await writes_failed(s) - before[s.server_id] >= len(pks) else None
        await wait_for(dropped_all, time.time() + 60, label=f"server {s.server_id} dropped {len(pks)} writes")
        await manager.api.disable_injection(s.ip_addr, "database_apply")


async def flush_all(manager, servers, ks):
    for s in servers:
        await manager.api.keyspace_flush(s.ip_addr, ks)


def repair_call(manager, servers, ks, tablets):
    if tablets:
        return lambda: manager.api.tablet_repair(servers[0].ip_addr, ks, "tbl", "all", incremental_mode="disabled")
    return lambda: manager.api.repair(servers[0].ip_addr, ks, "tbl")


@pytest.mark.parametrize("tablets", [True, False])
@pytest.mark.parametrize("decode_fails", [False, True])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_row_hash_sketch(manager: ScyllaClusterManager, tablets: bool, decode_fails: bool):
    """One replica diverges both ways (rows it has newer versions of, and rows only
    it has). Its sketch decodes and it streams no row hash list; the other replica
    matches the master and sends nothing. With decoding made to fail by error
    injection the master falls back to the list. A second repair moves no rows.
    The vnode case uses one token per node, so three ranges of 2000 rows."""
    servers, cql = await sketch_servers(manager, None if tablets else {"num_tokens": 1})
    rows = 2000 if tablets else 6000
    async with sketch_keyspace(manager, tablets) as ks:
        await fill_table(cql, ks, rows)
        await write_skipping(manager, cql, ks, servers[2:], range(0, 20), ConsistencyLevel.QUORUM, lambda pk: -pk)
        await write_skipping(manager, cql, ks, servers[:2], range(20, 40), ConsistencyLevel.ONE, lambda pk: -pk)
        await flush_all(manager, servers, ks)
        if decode_fails:
            for s in servers:
                await manager.api.enable_injection(s.ip_addr, "repair_row_hash_sketch_decode_fail", one_shot=False)

        repair = repair_call(manager, servers, ks, tablets)
        master, m = await repair_metrics_delta(manager, servers, repair)
        if tablets:
            # 80 differing hashes fit the 256-cell sketch; the other follower is in sync.
            assert m["rx_sketch_cells_nr"] == 256 and m["sketch_in_sync_nr"] == 1, m
            if decode_fails:
                assert m["sketch_decoded_nr"] == 0 and m["sketch_fallback_nr"] == 1, m
                assert m["rx_hashes_nr"] >= rows, m
            else:
                assert m["sketch_decoded_nr"] == 1 and m["sketch_fallback_nr"] == 0, m
                assert m["rx_hashes_nr"] < rows, m
        else:
            # Three ranges of unequal size: a small one may decline the sketch.
            assert m["sketch_in_sync_nr"] >= 1, m
            if decode_fails:
                assert m["sketch_decoded_nr"] == 0 and m["sketch_fallback_nr"] >= 1, m
            else:
                assert m["sketch_decoded_nr"] >= 1 and m["sketch_fallback_nr"] == 0, m
                assert m["rx_hashes_nr"] < rows, m

        rx_rows = await rows_received(manager, servers)
        await repair()
        assert await rows_received(manager, servers) == rx_rows


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_row_hash_sketch_extended(manager: ScyllaClusterManager):
    """A difference larger than the first sketch decodes once the sketch is extended
    to a size from the first one's estimate, and the follower streams no row hash list."""
    servers, cql = await sketch_servers(manager)
    rows = 20000
    async with sketch_keyspace(manager, True) as ks:
        await fill_table(cql, ks, rows)
        # 500 rows overwritten on the last replica only: 1000 differing hashes.
        await write_skipping(manager, cql, ks, servers[:2], range(500), ConsistencyLevel.ONE, lambda pk: -pk)
        await flush_all(manager, servers, ks)

        master, m = await repair_metrics_delta(manager, servers, repair_call(manager, servers, ks, True))
        # The row hashes depend on the repair's random seed. The first sketch estimates
        # the 1000 hashes within about 30%, and 1.7 x the estimate takes it to 5 to 11
        # times its 256 cells. An estimate at the low end gives an extension that does
        # not decode either and is extended once more.
        assert m["sketch_extended_nr"] in (1, 2) and m["sketch_decoded_nr"] == 1 and m["sketch_fallback_nr"] == 0, m
        assert 5 * 256 <= m["rx_sketch_cells_nr"] <= 11 * 256, m
        assert m["rx_hashes_nr"] < rows, m


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_row_hash_sketch_declined(manager: ScyllaClusterManager):
    """A follower whose row hash list is smaller than the requested sketch sends no
    sketch, and the master streams the list."""
    servers, cql = await sketch_servers(manager)
    async with sketch_keyspace(manager, True) as ks:
        await fill_table(cql, ks, 200)   # 200 x 8 bytes < 256 x 12
        await write_skipping(manager, cql, ks, servers[:2], range(10), ConsistencyLevel.ONE, lambda pk: -pk)
        await flush_all(manager, servers, ks)

        master, m = await repair_metrics_delta(manager, servers, repair_call(manager, servers, ks, True))
        assert m["sketch_declined_nr"] == 1 and m["rx_sketch_cells_nr"] == 0, m
        assert m["sketch_decoded_nr"] == 0 and m["sketch_fallback_nr"] == 0, m
        assert m["rx_hashes_nr"] >= 200, m


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_row_hash_sketch_reference(manager: ScyllaClusterManager):
    """Two replicas missing the same rows, twice. When the up-to-date replica is the
    master, the second follower's sketch is peeled against the first follower's: on
    the first, cold repair against its sketch, on the second against the rows it
    recovered, with a first sketch of the minimum size thanks to the history kept
    per table and host pair. When a stale replica is the master, the other stale
    one matches it and sends no sketch."""
    servers, cql = await sketch_servers(manager)
    rows = 20000
    async with sketch_keyspace(manager, True) as ks:
        await fill_table(cql, ks, rows)
        repair = repair_call(manager, servers, ks, True)

        # 500 rows only the first replica has: 500 differing hashes, over the 256-cell first sketch.
        await write_skipping(manager, cql, ks, servers[1:], range(rows, rows + 500), ConsistencyLevel.ONE, lambda pk: pk)
        await flush_all(manager, servers, ks)
        master, m = await repair_metrics_delta(manager, servers, repair)
        fresh_master = master == servers[0].server_id
        assert m["sketch_fallback_nr"] == 0 and m["rx_hashes_nr"] < rows, m
        assert m["sketch_extended_nr"] in (1, 2), m
        if fresh_master:
            assert m["sketch_decoded_nr"] == 2 and m["sketch_reference_hit_nr"] == 1, m
        else:
            assert m["sketch_decoded_nr"] == 1 and m["sketch_in_sync_nr"] == 1, m

        await write_skipping(manager, cql, ks, servers[1:], range(rows + 500, rows + 1000), ConsistencyLevel.ONE, lambda pk: pk)
        await flush_all(manager, servers, ks)
        master2, m = await repair_metrics_delta(manager, servers, repair)
        assert master2 == master
        assert m["sketch_fallback_nr"] == 0 and m["rx_hashes_nr"] < rows, m
        # A sketch sized from history decodes all but a few times in 100000; when it
        # does not, it is extended, which the size checks below leave out.
        extended = m["sketch_extended_nr"]
        assert extended <= 1, m
        if fresh_master:
            # The first follower's sketch is sized from history (1.5 x 500 cells, rounded up to 768) and decodes
            # against the master; the second follower's history against the first is zero,
            # so it sends the 256-cell minimum and decodes against the first follower's rows.
            assert m["sketch_decoded_nr"] == 2 and m["sketch_reference_hit_nr"] == 1, m
            assert extended or m["rx_sketch_cells_nr"] == 768 + 256, m
        else:
            assert m["sketch_decoded_nr"] == 1 and m["sketch_in_sync_nr"] == 1, m
            assert extended or m["rx_sketch_cells_nr"] == 768, m

        rx_rows = await rows_received(manager, servers)
        await repair()
        assert await rows_received(manager, servers) == rx_rows


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_row_hash_sketch_oversized_history(manager: ScyllaClusterManager):
    """One large difference leaves a history that asks for a sketch larger than the
    follower's row hash list. The follower then sends the smallest sketch instead of
    none, and a small difference decodes from it."""
    servers, cql = await sketch_servers(manager)
    async with sketch_keyspace(manager, True) as ks:
        await fill_table(cql, ks, 1000)
        repair = repair_call(manager, servers, ks, True)

        # 1000 rows the last replica lacks: as many differing hashes as it has rows,
        # so no sketch pays and the list is streamed.
        await write_skipping(manager, cql, ks, servers[2:], range(1000, 2000), ConsistencyLevel.QUORUM, lambda pk: pk)
        await flush_all(manager, servers, ks)
        await repair()

        # 20 more. The history asks for 1.5 x 1000 cells, 18 KB against a 16 KB list.
        await write_skipping(manager, cql, ks, servers[2:], range(2000, 2020), ConsistencyLevel.QUORUM, lambda pk: pk)
        await flush_all(manager, servers, ks)
        master, m = await repair_metrics_delta(manager, servers, repair)
        assert m["sketch_declined_nr"] == 0 and m["sketch_fallback_nr"] == 0, m
        # One 256-cell sketch from each follower that differs from the master.
        assert m["sketch_decoded_nr"] >= 1 and m["rx_sketch_cells_nr"] == 256 * m["sketch_decoded_nr"], m
        assert m["rx_hashes_nr"] < 2000, m


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_repair_row_hash_sketch_disabled(manager: ScyllaClusterManager):
    """With the enable_repair_row_hash_sketch cluster config option off the master
    asks for no sketch and streams the row hash list."""
    servers, cql = await sketch_servers(manager, cmdline=["--logger-log-level", "cluster_config_manager=debug"])
    hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
    await set_cluster_config(manager, cql, servers, hosts, "enable_repair_row_hash_sketch", "false")
    async with sketch_keyspace(manager, True) as ks:
        await fill_table(cql, ks, 2000)
        await write_skipping(manager, cql, ks, servers[:2], range(20), ConsistencyLevel.ONE, lambda pk: -pk)
        await flush_all(manager, servers, ks)

        master, m = await repair_metrics_delta(manager, servers, repair_call(manager, servers, ks, True))
        assert m["rx_sketch_cells_nr"] == 0 and m["sketch_decoded_nr"] == 0 and m["sketch_fallback_nr"] == 0, m
        assert m["rx_hashes_nr"] >= 2000, m
