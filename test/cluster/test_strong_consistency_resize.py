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
# The tests split the table's only tablet, and hold the split with the
# sc_process_raft_resize_before_start_resize injection once the topology coordinator has recorded
# the two child group ids. The injection holds the call of process_raft_resize on the leader of the
# tablet's group before the call appends start_resize. Every replica runs the child groups next to
# the tablet's own group while the split is held.


async def get_tablet_raft_rows(manager: ScyllaClusterManager, ks: str, table: str):
    """The raft group ids and the recorded child group ids of the table's tablets."""
    table_id = await manager.get_table_id(ks, table)
    rows = await manager.get_cql().run_async(
        "SELECT raft_group_id, transition_raft_group_ids"
        f" FROM system.tablets WHERE table_id = {table_id}")
    return [r for r in rows if r.raft_group_id is not None]


async def get_tablet_raft_row(manager: ScyllaClusterManager, ks: str, table: str):
    """The raft group id and the recorded child group ids of the table's only tablet."""
    rows = await get_tablet_raft_rows(manager, ks, table)
    assert len(rows) == 1
    return rows[0]


SPLIT_CONFIG = {'tablet_load_stats_refresh_interval_in_seconds': 1}
HOLD_BEFORE_START = 'sc_process_raft_resize_before_start_resize'
HOLD_BEFORE_END = 'sc_process_raft_resize_before_end_resize'


async def hold_split(manager: ScyllaClusterManager, servers: list[ServerInfo], cql, ks: str, table: str) -> list[str]:
    """Have the table's only tablet split, hold the split before start_resize, and return the ids of
    the two child groups once the topology coordinator has recorded them."""
    # Enabled everywhere, since any node may lead the tablet's group.
    await gather_safely(*[manager.api.enable_injection(s.ip_addr, HOLD_BEFORE_START, one_shot=False)
                          for s in servers])
    await cql.run_async(f"ALTER TABLE {ks}.{table} WITH tablets = {{'min_tablet_count': 2}}")

    async def children_recorded():
        row = await get_tablet_raft_row(manager, ks, table)
        return [str(gid) for gid in row.transition_raft_group_ids] if row.transition_raft_group_ids else None
    new_gids = await wait_for(children_recorded, time.time() + 120, label="the split to be recorded")
    assert len(new_gids) == 2
    logger.info(f"Recorded the split into {new_gids}")
    return new_gids


async def release_split(manager: ScyllaClusterManager, servers: list[ServerInfo], injection: str):
    """Release the split held with `injection`. A message lets every later call through too, so the
    calls which the topology coordinator retries after the message pass the injection."""
    await gather_safely(*[manager.api.message_injection(s.ip_addr, injection) for s in servers])
    await gather_safely(*[manager.api.disable_injection(s.ip_addr, injection) for s in servers])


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
    servers = await manager.servers_add(3, config=SPLIT_CONFIG, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    cql, hosts = await manager.get_ready_cql(servers)
    await cql.run_async(f"CREATE KEYSPACE {KEYSPACE} {KEYSPACE_OPTS}")
    parent_gid, parent_leader = await setup_table(manager, cql, KEYSPACE, servers)
    new_gids = await hold_split(manager, servers, cql, KEYSPACE, 'test')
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
    await release_split(manager, servers, HOLD_BEFORE_START)


# With a preferred rack, the replica in that rack is the preferred leader of the parent, and the
# leader of the parent is the preferred leader of its children. While the node in the preferred
# rack is down, the children are therefore led by the node which leads the parent, and the
# leadership of all three groups returns to the preferred rack once the node is back.
#
# The split is recorded while every node is up, because the topology coordinator finalizes it only
# once every replica has split the storage of the tablet.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_children_follow_parent_to_preferred_rack(manager: ScyllaClusterManager):
    servers = await manager.servers_add(3, config=SPLIT_CONFIG, cmdline=DEFAULT_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    preferred = [s for s in servers if s.rack == PREFERRED_RACK][0]
    live = [s for s in servers if s.server_id != preferred.server_id]
    preferred_host_id = host_ids[servers.index(preferred)]
    cql, _ = await manager.get_ready_cql(servers)
    await cql.run_async(f"CREATE KEYSPACE {KEYSPACE} {PREFERRED_RACK_KEYSPACE_OPTS}")
    parent_gid, parent_leader = await setup_table(manager, cql, KEYSPACE, servers)
    assert str(parent_leader) == str(preferred_host_id)
    new_gids = await hold_split(manager, servers, cql, KEYSPACE, 'test')
    await wait_for_children_led_by(manager, servers, new_gids, preferred_host_id)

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
    await wait_for_children_led_by(manager, live, new_gids, new_leader)

    # Once the replica in the preferred rack is back, the leadership of the parent returns to it,
    # and the leadership of the children moves after it.
    await manager.server_start(preferred.server_id)
    await manager.servers_see_each_other(servers)
    await gather_safely(*[wait_for_leader(manager, s, gid, expected_host_id=preferred_host_id)
                          for s in servers for gid in [parent_gid] + new_gids])
    await release_split(manager, servers, HOLD_BEFORE_START)


# The tests below cover the hand-off of the requests of a strongly consistent tablet's group to its
# child groups while a split of the tablet is recorded, and the holding back of the appliers of the
# children until the parent's log is final.
#
# Once the children are led by the parent's leader, the tests let the split go on to start_resize,
# which starts the hand-off, and hold it again before end_resize with the
# sc_process_raft_resize_before_end_resize injection. Releasing that injection lets the parent's
# leader append end_resize, which releases the children, and the topology coordinator finalizes the
# split.

HANDOFF_CMDLINE = DEFAULT_CMDLINE + ['--logger-log-level', 'raft_resize_tracker=debug']
AVOID_LEADERSHIP = 'avoid_being_raft_leader'


def keyspace_opts(rf: int) -> str:
    return (f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}}"
            " AND tablets = {'initial': 1} AND consistency = 'global'")


async def wait_for_marker_applied(logs, marks, marker: str, parent_gid: str):
    """Wait until the server of each of `logs` has applied `marker` in the group `parent_gid` after
    the matching mark of `marks`."""
    for log, mark in zip(logs, marks):
        await log.wait_for(f"group {parent_gid}: {marker} applied", from_mark=mark, timeout=60)
    logger.info(f"{marker} applied in {parent_gid} everywhere")


async def begin_handoff(manager: ScyllaClusterManager, servers: list[ServerInfo], parent_gid: str):
    """Let the split held before start_resize go on, hold it again before end_resize, and wait until
    every server has applied start_resize."""
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]
    await gather_safely(*[manager.api.enable_injection(s.ip_addr, HOLD_BEFORE_END, one_shot=False)
                          for s in servers])
    await release_split(manager, servers, HOLD_BEFORE_START)
    await wait_for_marker_applied(logs, marks, 'start_resize', parent_gid)


async def end_handoff(manager: ScyllaClusterManager, servers: list[ServerInfo], parent_gid: str):
    """Let the split held before end_resize go on, and wait until every server has applied end_resize."""
    logs = [await manager.server_open_log(s.server_id) for s in servers]
    marks = [await log.mark() for log in logs]
    await release_split(manager, servers, HOLD_BEFORE_END)
    await wait_for_marker_applied(logs, marks, 'end_resize', parent_gid)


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
    """Create a single-tablet table holding keys 0..255, hold a split of its tablet before
    start_resize, and wait until the children are led by the parent's leader."""
    parent_gid, parent_leader = await setup_table(manager, cql, ks, servers)
    keys = list(range(256))
    await sc_insert(cql, f"{ks}.test", keys)
    new_gids = await hold_split(manager, servers, cql, ks, 'test')
    # A request which finds start_resize applied looks the children up in the tablet map it holds.
    # No request runs while the split is recorded, and the tests issue requests only once every
    # server runs the children. A server starts them only once it holds a map which names them, so
    # every request holds such a map.
    await wait_for_children_led_by(manager, servers, new_gids, parent_leader)
    return parent_gid, parent_leader, new_gids, keys


# The test issues a write, and then a linearizable read of the written key, while the parent hands
# its requests off but has not appended end_resize yet. A child commits the write and holds it back
# without applying it. The read runs the child's read barrier, which waits for the held-back write,
# so the read is answered only once the parent appends end_resize, and it returns the written value.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_read_write_in_handoff_window(manager: ScyllaClusterManager):
    # The read may wait for as long as the test holds the window.
    config = SPLIT_CONFIG | {'write_request_timeout_in_ms': 120000, 'read_request_timeout_in_ms': 120000}
    servers = [await manager.server_add(config=config, cmdline=HANDOFF_CMDLINE)]
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        parent_gid, _, new_gids, keys = await setup_handoff(manager, servers, cql, ks)
        log = await manager.server_open_log(servers[0].server_id)
        mark = await log.mark()

        written_key = keys[0]
        new_value = written_key + 100000
        await begin_handoff(manager, servers, parent_gid)
        await cql.run_async(SimpleStatement(f"UPDATE {table} SET c = {new_value} WHERE pk = {written_key};",
                                            consistency_level=ConsistencyLevel.QUORUM))
        await log.wait_for("waiting for parent group to finish resizing before applying mutations for group "
                           f"({'|'.join(new_gids)})", from_mark=mark)
        read_task = asyncio.ensure_future(cql.run_async(SimpleStatement(
            f"SELECT c FROM {table} WHERE pk = {written_key};", consistency_level=ConsistencyLevel.QUORUM)))
        await log.wait_for("Handing off the read of table", from_mark=mark)
        await assert_end_resize_not_applied(log, mark, parent_gid)

        await end_handoff(manager, servers, parent_gid)

        rows = await read_task
        assert len(rows) == 1 and rows[0].c == new_value, f"read in the window returned {rows}, expected c={new_value}"
        await sc_check(cql, table, keys[1:])


# Requests issued while the children are led elsewhere than the parent are handed back to the
# parent. The test checks that they are, and that they are answered correctly once the leaders are
# together again. The node which leads the parent is kept from becoming a leader with the
# avoid_being_raft_leader injection, so that the leadership of the children cannot return to it
# until the test disables the injection.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_request_while_leaders_diverged(manager: ScyllaClusterManager):
    config = SPLIT_CONFIG | {'write_request_timeout_in_ms': 60000, 'read_request_timeout_in_ms': 60000}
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
            await begin_handoff(manager, servers, parent_gid)

            logger.info(f"Moving the leadership of {new_gids} away from the parent's leader")
            for gid in new_gids:
                await trigger_stepdown(manager, leader_server, gid)

            write_task = asyncio.ensure_future(cql.run_async(SimpleStatement(
                f"UPDATE {table} SET c = {new_value} WHERE pk = {written_key};",
                consistency_level=ConsistencyLevel.QUORUM)))
            read_task = asyncio.ensure_future(cql.run_async(SimpleStatement(
                f"SELECT c FROM {table} WHERE pk = {read_key};",
                consistency_level=ConsistencyLevel.QUORUM)))

            await leader_log.wait_for("Handing off the write of table", from_mark=mark)
            await leader_log.wait_for("Handing off the read of table", from_mark=mark)
            await leader_log.wait_for("turned the handed-off write away", from_mark=mark)
            await leader_log.wait_for("turned the handed-off read away", from_mark=mark)
            await assert_end_resize_not_applied(leader_log, mark, parent_gid)

            await end_handoff(manager, servers, parent_gid)
        finally:
            # The leadership of the children returns to the node which leads the parent.
            await manager.api.disable_injection(leader_server.ip_addr, AVOID_LEADERSHIP)

        write_result, read_result = await asyncio.gather(write_task, read_task, return_exceptions=True)
        assert not isinstance(write_result, BaseException), f"write while the leaders were apart failed: {write_result}"
        assert not isinstance(read_result, BaseException), f"read while the leaders were apart failed: {read_result}"
        assert len(read_result) == 1 and read_result[0].c == read_key, \
            f"read while the leaders were apart returned {read_result}, expected c={read_key}"
        await sc_check(cql, table, [written_key], value=lambda k: new_value)
        await sc_check(cql, table, keys[1:])


# A linearizable read checks whether the parent hands its requests off after the parent's read
# barrier, because the barrier may be what applies start_resize. Hold a read before the barrier,
# start the hand-off while the read is held, and check that the read moves to a child and is
# answered.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_read_handed_off_after_barrier(manager: ScyllaClusterManager):
    servers = [await manager.server_add(config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE)]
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
            await begin_handoff(manager, servers, parent_gid)
            await manager.api.message_injection(server.ip_addr, hold_read)
            read_released = True
            await log.wait_for("Handing off the read of table", from_mark=mark)
            await end_handoff(manager, servers, parent_gid)
        finally:
            if not read_released:
                await manager.api.message_injection(server.ip_addr, hold_read)
            await manager.api.disable_injection(server.ip_addr, hold_read)

        rows = await read_task
        assert len(rows) == 1 and rows[0].c == read_key, \
            f"read held across the start of the hand-off returned {rows}, expected c={read_key}"


# A handed-off write has to sort after every write of the parent, also when the clock of the
# parent's leader is ahead of the clock of the child's leader. The test waits until the leaders of
# the children seed their clocks, and then writes to the parent with the clock of its leader shifted
# an hour ahead, so that only the parent knows those timestamps. Once the hand-off starts, it
# overwrites the same keys one by one, checks that each overwrite goes to the child which covers its
# key, and checks that the overwrites win.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_split_handed_off_write_wins(manager: ScyllaClusterManager):
    servers = [await manager.server_add(config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        parent_gid, _, new_gids, keys = await setup_handoff(manager, servers, cql, ks)
        await log.wait_for(*[rf"group_id={gid}\): read_barrier\(\) completed" for gid in new_gids], from_mark=mark)

        # Spread over enough keys to land in both children.
        hot_keys = list(range(1000, 1016))
        await manager.api.enable_injection(server.ip_addr, 'sc_leader_timestamp_offset_us', one_shot=False,
                                           parameters={'value': str(3600 * 1000 * 1000)})
        try:
            await sc_insert(cql, table, hot_keys)
        finally:
            await manager.api.disable_injection(server.ip_addr, 'sc_leader_timestamp_offset_us')

        # The split token of a single tablet is the middle of the ring, -1, so the first child covers
        # the negative tokens.
        async def child_of(k):
            rows = await cql.run_async(SimpleStatement(f"SELECT token(pk) FROM {table} WHERE pk = {k};",
                                                       consistency_level=ConsistencyLevel.QUORUM))
            return new_gids[0] if rows[0][0] < 0 else new_gids[1]
        expected_child = {k: await child_of(k) for k in hot_keys}
        assert set(expected_child.values()) == set(new_gids), f"the hot keys go to {expected_child}"

        await begin_handoff(manager, servers, parent_gid)
        for k in hot_keys:
            write_mark = await log.mark()
            await sc_insert(cql, table, [k], value=lambda k: k + 1)
            assert await log.grep(rf"Handing off the write of table {table}, tablet .* to its child {expected_child[k]}\.",
                                  from_mark=write_mark), f"the overwrite of key {k} was not handed off to {expected_child[k]}"
        await end_handoff(manager, servers, parent_gid)

        await sc_check(cql, table, hot_keys, value=lambda k: k + 1)
        await sc_check(cql, table, keys)


async def split_table(manager: ScyllaClusterManager, cql, ks: str, table: str) -> list[str]:
    """Have the table split into two tablets, wait until the split is finalized, and return the
    raft group ids of the two tablets."""
    await cql.run_async(f"ALTER TABLE {ks}.{table} WITH tablets = {{'min_tablet_count': 2}}")

    async def split_finalized():
        rows = await get_tablet_raft_rows(manager, ks, table)
        return [str(r.raft_group_id) for r in rows] if len(rows) == 2 else None
    new_gids = await wait_for(split_finalized, time.time() + 120, label="the split to be finalized")
    logger.info(f"Split {ks}.{table} into {new_gids}")
    return new_gids


async def wait_for_parent_replaced(manager: ScyllaClusterManager, cql, hosts, parent_gid: str, new_gids: list[str]):
    """Wait until every host runs the groups `new_gids` and has deleted the group `parent_gid`."""
    async def replaced():
        states = [await collect_all_raft_state(cql, h) for h in hosts]
        return all(parent_gid not in st and all(g in st for g in new_gids) for st in states) or None
    await wait_for(replaced, time.time() + 60, label=f"group {parent_gid} to be replaced by {new_gids}")


# A strongly consistent table is split end to end. Every replica applies end_resize in the parent
# before the map is replaced, the tablets of the new map are led by groups other than the parent,
# and every replica deletes the parent once the map is replaced. The data written before the split
# is readable after it, and the table takes writes again.
async def test_sc_tablet_split(manager: ScyllaClusterManager):
    servers = await manager.servers_add(3, config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(3)) as ks:
        table = f"{ks}.test"
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, c int);")
        parent_gid = str((await get_tablet_raft_row(manager, ks, 'test')).raft_group_id)
        keys = list(range(256))
        await sc_insert(cql, table, keys)

        logs = [await manager.server_open_log(s.server_id) for s in servers]
        marks = [await log.mark() for log in logs]
        new_gids = await split_table(manager, cql, ks, 'test')
        assert parent_gid not in new_gids
        for log, mark in zip(logs, marks):
            assert await log.grep(f"group {parent_gid}: end_resize applied", from_mark=mark), \
                f"a replica did not apply end_resize in {parent_gid} before the split was finalized"
        await wait_for_parent_replaced(manager, cql, hosts, parent_gid, new_gids)

        await sc_check(cql, table, keys)
        await sc_insert(cql, table, keys, value=lambda k: k + 1)
        await sc_check(cql, table, keys, value=lambda k: k + 1)
