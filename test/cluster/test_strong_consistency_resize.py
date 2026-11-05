#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import gather_safely, wait_for
from test.cluster.util import new_test_keyspace, trigger_stepdown
from test.pylib.internal_types import ServerInfo
from test.cluster.test_strong_consistency import DEFAULT_CMDLINE, collect_all_raft_state, wait_for_leader
from cassandra.cluster import ConsistencyLevel
from cassandra.query import SimpleStatement

import asyncio
import pytest
import logging
import time


logger = logging.getLogger(__name__)


# Co-location of the leaders of a strongly consistent tablet's child groups with the leader of its
# group, while a split of the tablet is recorded.
#
# Nothing records such a split on its own yet, so the tests have the topology coordinator do it
# through the sc_record_raft_split injection. The injection writes a split decision and the two
# child group ids, as the resize finalization will, and nothing carries the split any further.
# Every replica then starts the child groups next to the tablet's own group, and keeps them until
# the table is dropped.


async def get_tablet_raft_row(manager: ScyllaClusterManager, ks: str, table: str):
    """The raft group id and the recorded child group ids of the table's only tablet."""
    table_id = await manager.get_table_id(ks, table)
    rows = await manager.get_cql().run_async(
        "SELECT raft_group_id, transition_raft_group_ids"
        f" FROM system.tablets WHERE table_id = {table_id}")
    rows = [r for r in rows if r.raft_group_id is not None]
    assert len(rows) == 1
    return rows[0]


async def record_split(manager: ScyllaClusterManager, servers: list[ServerInfo], ks: str, table: str) -> list[str]:
    """Record a split of the table's only tablet and return the ids of its two child groups."""
    table_id = await manager.get_table_id(ks, table)
    # Enabled everywhere, since any node may be the topology coordinator.
    await gather_safely(*[manager.api.enable_injection(s.ip_addr, 'sc_record_raft_split', one_shot=False,
                                                       parameters={'value': str(table_id)})
                          for s in servers])
    # The coordinator looks at the injection when it has nothing else to do, which it finds out
    # on the next topology change. Disabling the balancing, which the tests want anyway, is one.
    await manager.api.disable_tablet_balancing(servers[0].ip_addr)

    async def children_recorded():
        row = await get_tablet_raft_row(manager, ks, table)
        return [str(gid) for gid in row.transition_raft_group_ids] if row.transition_raft_group_ids else None
    new_gids = await wait_for(children_recorded, time.time() + 60, label="the split to be recorded")
    await gather_safely(*[manager.api.disable_injection(s.ip_addr, 'sc_record_raft_split') for s in servers])
    assert len(new_gids) == 2
    logger.info(f"Recorded the split into {new_gids}")
    return new_gids


async def wait_for_children_led_by(manager: ScyllaClusterManager, servers: list[ServerInfo],
                                   new_gids: list[str], leader_host_id):
    """Wait until every server reports `leader_host_id` as the leader of both child groups."""
    await gather_safely(*[wait_for_leader(manager, s, gid, expected_host_id=leader_host_id)
                          for s in servers for gid in new_gids])


def server_by_host_id(servers: list[ServerInfo], host_ids, host_id) -> ServerInfo:
    return [s for s, hid in zip(servers, host_ids) if str(hid) == str(host_id)][0]


async def setup_table(manager: ScyllaClusterManager, cql, ks: str, servers: list[ServerInfo]):
    """Create a single-tablet table and wait until every server knows the leader of its group."""
    await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, c int);")
    parent_gid = str((await get_tablet_raft_row(manager, ks, 'test')).raft_group_id)
    parent_leader = await wait_for_leader(manager, servers[0], parent_gid)
    # A replica which does not know the parent's leader when it starts a child gives the child no
    # priority members, so make sure they all do.
    await gather_safely(*[wait_for_leader(manager, s, parent_gid, expected_host_id=parent_leader)
                          for s in servers])
    logger.info(f"Group {parent_gid} is led by {parent_leader}")
    return parent_gid, parent_leader


KEYSPACE = 'ks'
KEYSPACE_OPTS = ("WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
                 " AND tablets = {'initial': 1} AND consistency = 'global'")

# The rack of the last server. We don't prefer the rack of the first server, because that server
# leads group0 and the driver is slow to notice it going down, and a test which stops the node in
# the preferred rack would wait for both.
PREFERRED_RACK = 'rack3'
PREFERRED_RACK_KEYSPACE_OPTS = ("WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['rack1', 'rack2', 'rack3']}"
                                " AND tablets = {'initial': 1} AND consistency = 'global'"
                                f" AND preferred_rack = {{'dc1': '{PREFERRED_RACK}'}}")


# The leaders of the children stay on the node which leads their parent.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_children_stay_with_parent_leader(manager: ScyllaClusterManager):
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    cql, hosts = await manager.get_ready_cql(servers)
    await cql.run_async(f"CREATE KEYSPACE {KEYSPACE} {KEYSPACE_OPTS}")
    parent_gid, parent_leader = await setup_table(manager, cql, KEYSPACE, servers)
    new_gids = await record_split(manager, servers, KEYSPACE, 'test')
    await wait_for_children_led_by(manager, servers, new_gids, parent_leader)

    # The children elect the parent's leader on their own. Each replica sets the priority
    # members of a child before it starts the child, so the children elect their first leaders
    # there and no leadership has to be handed over.
    #
    # The parent belongs to a table which has just been created, so it has held a single
    # election. A child in the same term has held a single one too, which means that its first
    # election chose the parent's leader and that its leadership was never handed over.
    for host in hosts:
        state = await collect_all_raft_state(cql, host)
        _, parent_term, _ = state[parent_gid]
        for gid in new_gids:
            _, child_term, _ = state[gid]
            assert child_term == parent_term, \
                f"{gid} is in term {child_term} on {host}, its parent {parent_gid} in term {parent_term}"

    # The leadership of the parent moves to another node, so the leadership of both children has
    # to move there too.
    old_leader_server = server_by_host_id(servers, host_ids, parent_leader)
    new_leader = [hid for hid in host_ids if str(hid) != str(parent_leader)][0]
    logger.info(f"Moving the leadership of {parent_gid} from {parent_leader} to {new_leader}")
    await trigger_stepdown(manager, old_leader_server, parent_gid, target_host_id=new_leader)
    await wait_for_children_led_by(manager, servers, new_gids, new_leader)

    # The leadership of a child moves to another node on its own, so it has to be moved back.
    # The node which stepped down stops reporting itself as the child's leader, so the wait below
    # cannot pass before the child's leadership has returned to it.
    leader_server = server_by_host_id(servers, host_ids, new_leader)
    drifted_child = new_gids[0]
    elsewhere = [hid for hid in host_ids if str(hid) != str(new_leader)][0]
    logger.info(f"Moving the leadership of {drifted_child} from {new_leader} to {elsewhere}")
    await trigger_stepdown(manager, leader_server, drifted_child, target_host_id=elsewhere)
    await wait_for_children_led_by(manager, servers, new_gids, new_leader)

    # The colocator runs for as long as the node does, so it must not stand in the way of the
    # node's graceful shutdown, nor of the deletion of the groups it looks after.
    #
    # We shut down a follower with the resize in progress. Its colocator is waiting for a
    # leadership change, which only the shutdown ends. We don't pick the first server, because
    # the driver is slow to notice that one going down, and DROP TABLE below would then wait
    # for its schema version.
    follower = [s for s, hid in zip(servers[1:], host_ids[1:]) if str(hid) != str(new_leader)][0]
    follower_log = await manager.server_open_log(follower.server_id)
    mark = await follower_log.mark()
    logger.info(f"Shutting down {follower} with a resize in progress")
    await manager.server_stop_gracefully(follower.server_id, timeout=60)
    assert await follower_log.grep(r"leader_colocator\(\): stopping", from_mark=mark)
    live = [s for s in servers if s.server_id != follower.server_id]
    cql, _ = await manager.get_ready_cql(live)

    # Drop the table, which deletes the parent and its children on every live node.
    logs = [await manager.server_open_log(s.server_id) for s in live]
    marks = [await log.mark() for log in logs]
    await cql.run_async(f"DROP TABLE {KEYSPACE}.test", timeout=60)
    for log, mark in zip(logs, marks):
        assert not await log.grep(r"leader_colocator\(\): unexpected exception", from_mark=mark)


# With a preferred rack, the replica in that rack is the preferred leader of the parent, and the
# leader of the parent is the preferred leader of its children. While the node in the preferred
# rack is down, the children are therefore led by the node which leads the parent, and the
# leadership of all three groups returns to the preferred rack once the node is back.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_children_follow_parent_to_preferred_rack(manager: ScyllaClusterManager):
    servers = await manager.servers_add(3, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    preferred = [s for s in servers if s.rack == PREFERRED_RACK][0]
    live = [s for s in servers if s.server_id != preferred.server_id]
    preferred_host_id = host_ids[servers.index(preferred)]
    cql, _ = await manager.get_ready_cql(servers)
    await cql.run_async(f"CREATE KEYSPACE {KEYSPACE} {PREFERRED_RACK_KEYSPACE_OPTS}")
    parent_gid, parent_leader = await setup_table(manager, cql, KEYSPACE, servers)
    assert str(parent_leader) == str(preferred_host_id)

    logger.info(f"Stopping {preferred}, the node in the preferred rack")
    await manager.server_stop_gracefully(preferred.server_id)
    cql, _ = await manager.get_ready_cql(live)

    async def parent_led_elsewhere():
        leader = await manager.api.get_raft_leader(live[0].ip_addr, parent_gid)
        return leader if leader and str(leader) != str(preferred_host_id) else None
    new_leader = await wait_for(parent_led_elsewhere, time.time() + 60,
                                label=f"group {parent_gid} to be led outside the preferred rack")
    await gather_safely(*[wait_for_leader(manager, s, parent_gid, expected_host_id=new_leader) for s in live])

    # The parent is led outside the preferred rack, and the children are led by the same node.
    new_gids = await record_split(manager, live, KEYSPACE, 'test')
    await wait_for_children_led_by(manager, live, new_gids, new_leader)

    # Once the replica in the preferred rack is back, the leadership of the parent returns to it,
    # and the leadership of the children moves after it.
    await manager.server_start(preferred.server_id)
    await manager.servers_see_each_other(servers)
    await gather_safely(*[wait_for_leader(manager, s, gid, expected_host_id=preferred_host_id)
                          for s in servers for gid in [parent_gid] + new_gids])


# The tests below cover the hand-off of the requests of a strongly consistent tablet's group to its
# child groups while a split of the tablet is recorded, and the holding back of the appliers of the
# children until the parent's log is final.
#
# Besides recording the split, the tests append the parent's resize markers with the
# sc_inject_resize_markers injection, which they enable before the split is recorded. On the first
# message to the injection the leader of the parent appends start_resize, which starts the
# hand-off, and on the second end_resize, which releases the children. Nothing finalizes the split,
# so the requests stay handed off until the table is dropped.

HANDOFF_CMDLINE = DEFAULT_CMDLINE + ['--logger-log-level', 'raft_resize_tracker=debug']
AVOID_LEADERSHIP = 'avoid_being_raft_leader'


def keyspace_opts(rf: int) -> str:
    return (f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}}"
            " AND tablets = {'initial': 1} AND consistency = 'global'")


async def inject_marker(manager: ScyllaClusterManager, servers: list[ServerInfo], marker: str, parent_gid: str):
    """Have the parent's leader append the next marker, `marker`, and wait until every server has
    applied it."""
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]
    # Sent everywhere, since only the node leading the parent appends the marker.
    await gather_safely(*[manager.api.message_injection(s.ip_addr, 'sc_inject_resize_markers') for s in servers])
    for log, mark in zip(logs, marks):
        await log.wait_for(f"group {parent_gid}: {marker} applied", from_mark=mark, timeout=60)
    logger.info(f"{marker} applied in {parent_gid} everywhere")


async def stop_injecting_markers(manager: ScyllaClusterManager, servers: list[ServerInfo]):
    await gather_safely(*[manager.api.disable_injection(s.ip_addr, 'sc_inject_resize_markers') for s in servers])


async def assert_end_resize_not_applied(log, mark, parent_gid: str):
    """Fails if end_resize was applied, i.e. if a check meant for the hand-off window ran outside it."""
    assert not await log.grep(f"group {parent_gid}: end_resize applied", from_mark=mark), \
        f"group {parent_gid} applied end_resize before the check"


async def sc_insert(cql, table: str, keys, value=lambda k: k):
    await asyncio.gather(*[
        cql.run_async(SimpleStatement(f"INSERT INTO {table} (pk, c) VALUES ({k}, {value(k)});",
                                      consistency_level=ConsistencyLevel.QUORUM))
        for k in keys])


async def sc_check(cql, table: str, keys, value=lambda k: k):
    async def check_one(k):
        rows = await cql.run_async(SimpleStatement(f"SELECT c FROM {table} WHERE pk = {k};",
                                                   consistency_level=ConsistencyLevel.QUORUM))
        assert len(rows) == 1 and rows[0].c == value(k), f"key {k}: got {rows}, expected c={value(k)}"
    await asyncio.gather(*[check_one(k) for k in keys])


async def setup_handoff(manager: ScyllaClusterManager, servers: list[ServerInfo], cql, ks: str):
    """Create a single-tablet table holding keys 0..255, record a split of its tablet, and wait
    until the children are led by the parent's leader."""
    parent_gid, parent_leader = await setup_table(manager, cql, ks, servers)
    keys = list(range(256))
    await sc_insert(cql, f"{ks}.test", keys)
    # Enabled before the split is recorded, because a replica looks at the injection when it learns
    # of the split.
    await gather_safely(*[manager.api.enable_injection(s.ip_addr, 'sc_inject_resize_markers', one_shot=False)
                          for s in servers])
    new_gids = await record_split(manager, servers, ks, 'test')
    await wait_for_children_led_by(manager, servers, new_gids, parent_leader)
    return parent_gid, parent_leader, new_gids, keys


# The test issues a write and a linearizable read while the parent hands its requests off but has
# not appended end_resize yet. The write is committed by a child and answered from there. The read
# runs the child's read barrier, which waits for whatever the child committed while its applier is
# held back, so it may be answered only once the parent appends end_resize. Either way both are
# answered correctly once it does.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_read_write_in_handoff_window(manager: ScyllaClusterManager):
    # The read may wait for as long as the test holds the window.
    config = {'write_request_timeout_in_ms': 120000, 'read_request_timeout_in_ms': 120000}
    servers = [await manager.server_add(config=config, cmdline=HANDOFF_CMDLINE)]
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        parent_gid, _, _, keys = await setup_handoff(manager, servers, cql, ks)
        log = await manager.server_open_log(servers[0].server_id)
        mark = await log.mark()

        written_key, read_key = keys[0], keys[1]
        new_value = written_key + 100000
        write_task = read_task = None
        try:
            await inject_marker(manager, servers, 'start_resize', parent_gid)
            write_task = asyncio.ensure_future(cql.run_async(SimpleStatement(
                f"UPDATE {table} SET c = {new_value} WHERE pk = {written_key};",
                consistency_level=ConsistencyLevel.QUORUM)))
            read_task = asyncio.ensure_future(cql.run_async(SimpleStatement(
                f"SELECT c FROM {table} WHERE pk = {read_key};",
                consistency_level=ConsistencyLevel.QUORUM)))

            await log.wait_for("mutate\\(\\): handing off the write to table", from_mark=mark)
            await log.wait_for("query\\(\\): handing off the read of table", from_mark=mark)
            # A child commits the write without applying it.
            await asyncio.wait_for(asyncio.shield(write_task), timeout=60)
            await assert_end_resize_not_applied(log, mark, parent_gid)

            await inject_marker(manager, servers, 'end_resize', parent_gid)
        finally:
            await stop_injecting_markers(manager, servers)

        await write_task
        rows = await read_task
        assert len(rows) == 1 and rows[0].c == read_key, f"read in the window returned {rows}, expected c={read_key}"
        await sc_check(cql, table, [written_key], value=lambda k: new_value)
        await sc_check(cql, table, keys[1:])


# Requests issued while the children are led elsewhere than the parent are bounced back to the
# parent and retried until the leaders are together again. The node which leads the parent is kept
# from becoming a leader with the avoid_being_raft_leader injection, so that the leadership of the
# children cannot return to it until the test disables the injection. The test checks that the
# requests issued while the leaders are apart bounce, and that they are answered correctly once the
# leaders are together again.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_request_while_leaders_diverged(manager: ScyllaClusterManager):
    config = {'write_request_timeout_in_ms': 60000, 'read_request_timeout_in_ms': 60000}
    servers = await manager.servers_add(3, config=config, cmdline=HANDOFF_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(3)) as ks:
        table = f"{ks}.test"
        parent_gid, parent_leader, new_gids, keys = await setup_handoff(manager, servers, cql, ks)
        leader_server = server_by_host_id(servers, host_ids, parent_leader)
        leader_log = await manager.server_open_log(leader_server.server_id)
        mark = await leader_log.mark()

        written_key, read_key = keys[0], keys[1]
        new_value = written_key + 100000
        write_task = read_task = None
        await manager.api.enable_injection(leader_server.ip_addr, AVOID_LEADERSHIP, one_shot=False)
        try:
            await inject_marker(manager, servers, 'start_resize', parent_gid)

            logger.info(f"Moving the leadership of {new_gids} away from the parent's leader")
            for gid in new_gids:
                await trigger_stepdown(manager, leader_server, gid)

            write_task = asyncio.ensure_future(cql.run_async(SimpleStatement(
                f"UPDATE {table} SET c = {new_value} WHERE pk = {written_key};",
                consistency_level=ConsistencyLevel.QUORUM)))
            read_task = asyncio.ensure_future(cql.run_async(SimpleStatement(
                f"SELECT c FROM {table} WHERE pk = {read_key};",
                consistency_level=ConsistencyLevel.QUORUM)))

            await leader_log.wait_for("mutate\\(\\): handing off the write to table", from_mark=mark)
            await leader_log.wait_for("query\\(\\): handing off the read of table", from_mark=mark)
            await leader_log.wait_for("got not_a_leader .*handoff_group", from_mark=mark)
            await assert_end_resize_not_applied(leader_log, mark, parent_gid)

            await inject_marker(manager, servers, 'end_resize', parent_gid)
        finally:
            # The leadership of the children returns to the node which leads the parent.
            await manager.api.disable_injection(leader_server.ip_addr, AVOID_LEADERSHIP)
            await stop_injecting_markers(manager, servers)

        write_result, read_result = await asyncio.gather(write_task, read_task, return_exceptions=True)
        assert not isinstance(write_result, BaseException), f"write while the leaders were apart failed: {write_result}"
        assert not isinstance(read_result, BaseException), f"read while the leaders were apart failed: {read_result}"
        assert len(read_result) == 1 and read_result[0].c == read_key, \
            f"read while the leaders were apart returned {read_result}, expected c={read_key}"
        await sc_check(cql, table, [written_key], value=lambda k: new_value)
        await sc_check(cql, table, keys[1:])


# A linearizable read checks whether the parent hands its requests off after the parent's read
# barrier, because the barrier may be what applies start_resize. Hold a read before the barrier,
# start the hand-off under it, and check that the read moves to a child and is answered.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_read_handed_off_after_barrier(manager: ScyllaClusterManager):
    servers = [await manager.server_add(cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)
    hold_read = 'sc_coordinator_wait_before_query_read_barrier'
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        parent_gid, _, _, keys = await setup_handoff(manager, servers, cql, ks)
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        read_key = keys[1]
        read_task = None
        read_released = False
        await manager.api.enable_injection(server.ip_addr, hold_read, one_shot=True)
        try:
            read_task = asyncio.ensure_future(cql.run_async(SimpleStatement(
                f"SELECT c FROM {table} WHERE pk = {read_key};", consistency_level=ConsistencyLevel.QUORUM)))
            await manager.api.wait_for_injection_enter(server.ip_addr, hold_read)
            await inject_marker(manager, servers, 'start_resize', parent_gid)
            await manager.api.message_injection(server.ip_addr, hold_read)
            read_released = True
            await log.wait_for("handing off the read of table .* after the parent's read barrier", from_mark=mark)
            await inject_marker(manager, servers, 'end_resize', parent_gid)
        finally:
            if not read_released:
                await manager.api.message_injection(server.ip_addr, hold_read)
            await manager.api.disable_injection(server.ip_addr, hold_read)
            await stop_injecting_markers(manager, servers)

        rows = await read_task
        assert len(rows) == 1 and rows[0].c == read_key, \
            f"read held across the start of the hand-off returned {rows}, expected c={read_key}"


# A handed-off write has to sort after every write of the parent, also when the clock of the
# parent's leader is ahead of the clock of the child's leader. The test writes to the parent with
# the clock of its leader shifted an hour ahead, after the children seeded their clocks, so that
# only the parent knows those timestamps. It then overwrites the same keys once they are handed
# off, and checks that the overwrites win.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_handed_off_write_wins(manager: ScyllaClusterManager):
    servers = [await manager.server_add(cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        parent_gid, parent_leader, new_gids, keys = await setup_handoff(manager, servers, cql, ks)
        # The children seed their clocks when they elect a leader, which setup_handoff() waited for.
        for gid in new_gids:
            await wait_for_leader(manager, server, gid)

        # Spread over enough keys to land in both children.
        hot_keys = list(range(1000, 1016))
        await manager.api.enable_injection(server.ip_addr, 'sc_leader_timestamp_offset_us', one_shot=False,
                                           parameters={'value': str(3600 * 1000 * 1000)})
        try:
            await sc_insert(cql, table, hot_keys)
        finally:
            await manager.api.disable_injection(server.ip_addr, 'sc_leader_timestamp_offset_us')

        try:
            await inject_marker(manager, servers, 'start_resize', parent_gid)
            await sc_insert(cql, table, hot_keys, value=lambda k: k + 1)
            await inject_marker(manager, servers, 'end_resize', parent_gid)
        finally:
            await stop_injecting_markers(manager, servers)

        await sc_check(cql, table, hot_keys, value=lambda k: k + 1)
        await sc_check(cql, table, keys)
