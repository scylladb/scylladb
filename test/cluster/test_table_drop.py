import asyncio
import logging
import os
import shutil
from test.cluster.util import new_test_keyspace, FeatureConfig, feature_configs, FeatureConfigurations
from test.pylib.rest_client import inject_error
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import unique_name
import pytest

logger = logging.getLogger(__name__)

@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_during_streaming_receiver_side(manager: ScyllaClusterManager):
    servers = [await manager.server_add(config={
        'error_injections_at_startup': ['stream_mutation_fragments_table_dropped'],
        'enable_repair_based_node_ops': False,
        'enable_user_defined_functions': False,
        'tablets_mode_for_new_keyspaces': 'disabled'
    }) for _ in range(2)]


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
    FeatureConfigurations.STRONG_CONSISTENCY, FeatureConfigurations.LOGSTOR_EVENTUAL_CONSISTENCY))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_during_flush(manager: ScyllaClusterManager, feature_config: FeatureConfig):
    servers = [await manager.server_add(config=feature_config.get_cluster_cfg({})) for _ in range(2)]

    await manager.api.enable_injection(servers[0].ip_addr, "flush_tables_on_all_shards_table_drop", True)
    keyspace_opts = feature_config.get_keyspace_opts(
        "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}")

    cql = manager.get_cql()

    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(feature_config.get_table_opts(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);"))
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.test (pk, c) VALUES ({k}, {k%3});") for k in range(64)])
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")


@pytest.mark.parametrize("feature_config", feature_configs(FeatureConfigurations.EVENTUAL_CONSISTENCY,
    FeatureConfigurations.STRONG_CONSISTENCY))
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_drop_table_during_load_and_stream(manager: ScyllaClusterManager, feature_config: FeatureConfig):
    """Verify that dropping a table while load_and_stream is in progress
    does not crash.  The stream_in_progress() phaser guard acquired in
    sstables_loader::load_and_stream keeps the table object alive until
    streaming completes, so table::stop() blocks until the guard is
    released — preventing a use-after-free on the replica::table&
    reference held by the streamer.

    Uses the 'load_and_stream_before_streaming_batch' error injection
    to pause load_and_stream inside the streaming loop (after the
    streamer is created and holds a replica::table& reference), then
    issues DROP TABLE concurrently and verifies both operations complete
    gracefully.

    A single node is sufficient: load_and_stream streams SSTables to
    the natural replicas (the local node in this case) via RPC.
    """
    server = await manager.server_add(config=feature_config.get_cluster_cfg({}))

    cql = manager.get_cql()

    ks = unique_name("ks_")
    cf = "test"
    keyspace_opts = feature_config.get_keyspace_opts(
        f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}")
    table_opts = feature_config.get_table_opts(f"CREATE TABLE {ks}.{cf} (pk int PRIMARY KEY, c int)")

    await cql.run_async(keyspace_opts)
    try:
        await cql.run_async(table_opts)

        # Insert data and flush to create SSTables on disk
        await asyncio.gather(*[cql.run_async(f"INSERT INTO {ks}.{cf} (pk, c) VALUES ({k}, {k})") for k in range(64)])
        await manager.api.flush_keyspace(server.ip_addr, ks)

        # Take snapshot so we have SSTables to copy into upload dir
        snap_name = unique_name("snap_")
        await manager.api.take_snapshot(server.ip_addr, ks, snap_name)

        # Copy snapshot SSTables into the upload directory.
        # load_and_stream will read these and stream to replicas.
        workdir = await manager.server_get_workdir(server.server_id)
        cf_dir = os.listdir(f"{workdir}/data/{ks}")[0]
        cf_path = os.path.join(f"{workdir}/data/{ks}", cf_dir)
        upload_dir = os.path.join(cf_path, "upload")
        os.makedirs(upload_dir, exist_ok=True)

        snapshots_dir = os.path.join(cf_path, "snapshots", snap_name)
        exclude_list = ["manifest.json", "schema.cql"]
        for item in os.listdir(snapshots_dir):
            if item not in exclude_list:
                shutil.copy2(os.path.join(snapshots_dir, item), os.path.join(upload_dir, item))

        # Enable injection that pauses load_and_stream inside the streaming
        # loop, after the streamer is created with a replica::table& reference.
        # one_shot=True: the test only needs one pause to demonstrate the race;
        # after firing once per shard the injection disables itself, avoiding
        # blocking on subsequent batches.
        await manager.api.enable_injection(server.ip_addr, "load_and_stream_before_streaming_batch", one_shot=True)
        server_log = await manager.server_open_log(server.server_id)
        log_mark = await server_log.mark()

        # Start load_and_stream in the background — it will pause at the injection.
        refresh_task = asyncio.create_task(
            manager.api.load_new_sstables(server.ip_addr, ks, cf, load_and_stream=True))

        # Wait until at least one shard hits the injection point
        await manager.api.wait_for_injection_enter(server.ip_addr, "load_and_stream_before_streaming_batch")
        logger.info("load_and_stream paused at injection point")

        # Drop the table while streaming is paused.  With the stream_in_progress
        # guard the DROP will block until the guard is released.
        drop_task = asyncio.ensure_future(cql.run_async(f"DROP TABLE {ks}.{cf}"))

        # Give the DROP a moment to be submitted and reach the server.
        # A log-based wait would be more robust but there is no dedicated log
        # message for "DROP blocked on phaser"; the sleep is acceptable here.
        await asyncio.sleep(1)

        # Release the injection — streaming resumes.
        # With the fix, the phaser guard keeps the table object alive and
        # streaming completes (or fails gracefully).  Without the fix,
        # the table is already destroyed and the node crashes
        # (use-after-free).
        await manager.api.message_injection(server.ip_addr, "load_and_stream_before_streaming_batch")
        logger.info("Released injection, waiting for load_and_stream to complete")

        # Wait for both operations with a timeout — if the node crashed the
        # REST call / CQL query will never return.
        refresh_error = None
        try:
            await asyncio.wait_for(refresh_task, timeout=30)
            logger.info("load_and_stream completed")
        except asyncio.TimeoutError:
            refresh_error = "load_and_stream timed out — node likely crashed"
            logger.info(refresh_error)
        except Exception as e:
            refresh_error = str(e)
            logger.info(f"load_and_stream finished with error: {e}")

        drop_error = None
        try:
            await asyncio.wait_for(drop_task, timeout=30)
            logger.info("DROP TABLE completed")
        except asyncio.TimeoutError:
            drop_error = "DROP TABLE timed out"
            logger.info(drop_error)
        except Exception as e:
            drop_error = str(e)
            logger.info(f"DROP TABLE finished with error: {e}")

        # The critical assertion: the node must still be alive.
        # Without the stream_in_progress() guard, the table is destroyed
        # while streaming holds a dangling reference, causing a crash
        # (SEGV or ASAN heap-use-after-free).
        crash_matches = await server_log.grep(
            r"Segmentation fault|AddressSanitizer|heap-use-after-free|ABORTING",
            from_mark=log_mark)
        assert not crash_matches, \
            "Node crashed during load_and_stream — " \
            "stream_in_progress() guard is needed to keep the table alive"

        # DROP TABLE must complete.
        assert not drop_error, f"DROP TABLE failed unexpectedly: {drop_error}"

        # load_and_stream may fail with a "column family not found" error:
        # database::drop_table() removes the table from metadata (so
        # find_column_family() fails) before cleanup_drop_table_on_all_shards()
        # awaits the phaser.  When streaming resumes and opens an RPC channel,
        # the receiver-side handler calls find_column_family() which throws.
        # This is the expected graceful failure — the important thing is
        # no crash (checked above).
        if refresh_error:
            assert "Can't find a column family" in refresh_error, \
                f"load_and_stream failed with unexpected error: {refresh_error}"
    finally:
        # Clean up keyspace if it still exists
        try:
            await cql.run_async(f"DROP KEYSPACE IF EXISTS {ks}")
        except Exception:
            pass


@pytest.mark.parametrize("path", ["pending_tasks", "pending_tasks_by_table"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_create_and_drop_table_during_pending_compactions_request(manager: ScyllaClusterManager, path: str):
    """Verify that CREATE TABLE and DROP TABLE don't wait for a REST request that
    goes over all the tables, like the one `nodetool compactionstats` sends.

    The request estimates the pending compactions of each table, which takes long
    on a node with many sstables. It used to hold the lock of the tables metadata
    for all that time, and a schema change needs that lock.

    Reproduces SCYLLADB-4009.
    """
    server = await manager.server_add()
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        injection = "estimate_pending_compactions_between_views"
        async with asyncio.TaskGroup() as tg, inject_error(manager.api, server.ip_addr, injection):
            request = tg.create_task(
                manager.api.client.get_json(f"/compaction_manager/metrics/{path}", host=server.ip_addr))
            await manager.api.wait_for_injection_enter(server.ip_addr, injection)

            # Less than the 30 seconds after which the injection aborts the node.
            async with asyncio.timeout(25):
                await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY)")
                await cql.run_async(f"DROP TABLE {ks}.test")
            assert not request.done()


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_recreate_table_with_index_during_pending_compactions_request(manager: ScyllaClusterManager):
    """Verify that a REST request that goes over all the tables doesn't keep a dropped table alive.

    The metrics of an index live as long as its table, so creating the same table and
    index again registered them twice, and the node aborted in the schema commit.
    """
    server = await manager.server_add()
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as ks:
        async def create_table_and_index():
            await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int)")
            await cql.run_async(f"CREATE INDEX ON {ks}.test (v)")

        await create_table_and_index()
        injection = "for_each_table_without_lock_wait"
        async with asyncio.TaskGroup() as tg, inject_error(manager.api, server.ip_addr, injection):
            request = tg.create_task(
                manager.api.client.get_json("/compaction_manager/metrics/pending_tasks_by_table", host=server.ip_addr))
            await manager.api.wait_for_injection_enter(server.ip_addr, injection)

            # Less than the 30 seconds after which the injection aborts the node.
            async with asyncio.timeout(25):
                await cql.run_async(f"DROP TABLE {ks}.test")
                await create_table_and_index()
            assert not request.done()
