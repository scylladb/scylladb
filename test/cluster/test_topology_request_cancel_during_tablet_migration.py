#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import asyncio
import logging
import time

import pytest

from test.cluster.util import get_topology_coordinator, new_test_keyspace
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_tablet_replica
from test.pylib.util import wait_for

logger = logging.getLogger(__name__)


@pytest.mark.parametrize("variant", ["parked", "barrier_loop"])
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_topology_request_cancel_during_tablet_migration(manager: ScyllaClusterManager, variant: str):
    """
    Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-4773 and
    https://scylladb.atlassian.net/browse/SCYLLADB-3841.

    A join queued while the topology coordinator is in the tablet_migration
    state, with a dead node that is not ignored, must be rejected instead of
    waiting forever for the migration to end.

    parked: the migration is parked in `streaming` by `stream_tablet_wait`.
    barrier_loop: the migration loops on a tablet barrier that fails against the dead node.
    """
    cmdline = ['--smp=2', '--logger-log-level', 'raft_topology=debug']
    # Disabling stream_tablet_wait raises no topology event; the coordinator
    # resumes on the load stats refresh tick, which is 60s by default.
    base_config = {'tablet_load_stats_refresh_interval_in_seconds': 1}
    # The other nodes never stand for election, so that the coordinator keeps
    # the leadership while followers[1] is down.
    coord = await manager.server_add(cmdline=cmdline, config=base_config, property_file={'dc': 'dc1', 'rack': 'r1'})
    followers = await manager.servers_add(2, cmdline=cmdline,
                                          config=base_config | {'error_injections_at_startup': ['avoid_being_raft_leader']},
                                          property_file=[
                                              {'dc': 'dc1', 'rack': 'r2'},
                                              {'dc': 'dc1', 'rack': 'r3'},
                                          ])
    await manager.disable_tablet_balancing()

    coord_host_id = await manager.get_host_id(coord.server_id)
    assert await get_topology_coordinator(manager) == coord_host_id

    cql = await manager.get_cql_exclusive(coord)

    # followers[1] is not a replica of the tablet.
    keyspace_opts = f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['{followers[0].rack}']}} AND tablets = {{'initial': 1}}"
    async with new_test_keyspace(manager, keyspace_opts) as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v int)")

        tablet_token = 0
        replica_host, src_shard = await get_tablet_replica(manager, coord, ks, 'test', tablet_token)
        dst_shard = 1 - src_shard

        async def tablet_stages():
            rows = await cql.run_async(f"SELECT stage FROM system.tablets WHERE keyspace_name = '{ks}' ALLOW FILTERING")
            stages = {row.stage for row in rows}
            logger.info(f"Current stages: {stages}")
            return stages

        async def in_streaming():
            return 'streaming' in await tablet_stages() or None

        async def left_streaming():
            return 'streaming' not in await tablet_stages() or None

        await manager.api.enable_injection(coord.ip_addr, 'stream_tablet_wait', one_shot=False)
        migration_task = asyncio.create_task(
            manager.api.move_tablet(coord.ip_addr, ks, 'test', replica_host, src_shard, replica_host, dst_shard, tablet_token))
        await wait_for(in_streaming, time.time() + 60)

        await manager.server_stop_gracefully(followers[1].server_id, seen_by=[coord])

        coord_log = await manager.server_open_log(coord.server_id)
        mark = await coord_log.mark()

        if variant == 'barrier_loop':
            await manager.api.disable_injection(coord.ip_addr, 'stream_tablet_wait')
            await wait_for(left_streaming, time.time() + 60)
            await coord_log.wait_for('drain rpc failed', from_mark=mark)

        s = await manager.server_add(start=False, property_file={'dc': 'dc1', 'rack': 'r1'})
        # Before the fix the joining node waits for a response forever. The
        # limit outlasts server_start's own timeout, so that a hang is reported here.
        await asyncio.wait_for(
            manager.server_start(s.server_id,
                                 expected_error="request canceled because some required nodes are dead|received notification of being banned from the cluster from"),
            1200)

        assert await coord_log.grep('cancel all requests because non can proceed', from_mark=mark)
        assert not await coord_log.grep('retook the guard', from_mark=mark)

        if variant == 'parked':
            # The cancel leaves the migration alone.
            assert 'streaming' in await tablet_stages()

        await manager.server_start(followers[1].server_id, seen_by=[coord])
        if variant == 'parked':
            await manager.api.disable_injection(coord.ip_addr, 'stream_tablet_wait')
        await migration_task
        assert await get_topology_coordinator(manager) == coord_host_id
