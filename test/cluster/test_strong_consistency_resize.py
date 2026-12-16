#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.util import gather_safely, wait_for
from test.cluster.util import new_test_keyspace, trigger_stepdown, get_topology_coordinator, reconnect_driver
from test.pylib.internal_types import ServerInfo
from test.cluster.test_strong_consistency import DEFAULT_CMDLINE, collect_all_raft_state, wait_for_leader
from cassandra.cluster import ConsistencyLevel
from cassandra.query import SimpleStatement

import asyncio
import pytest
import logging
import time
import uuid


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


async def wait_for_split_finalized(manager: ScyllaClusterManager, ks: str, table: str, timeout: float = 120) -> list[str]:
    """Wait until the table has two tablets, neither of which has children recorded, and return
    their raft group ids. Each query may go to another node, and a node which has not applied the map
    replacement yet returns the parent, so we check the rows of a single query."""
    async def split_finalized():
        rows = await get_tablet_raft_rows(manager, ks, table)
        if len(rows) != 2 or any(r.transition_raft_group_ids is not None for r in rows):
            return None
        return [str(r.raft_group_id) for r in rows]
    new_gids = await wait_for(split_finalized, time.time() + timeout, label="the split to be finalized")
    logger.info(f"Split {ks}.{table} into {new_gids}")
    return new_gids


async def wait_for_parent_replaced(manager: ScyllaClusterManager, cql, hosts, parent_gid: str, new_gids: list[str]):
    """Wait until every host runs the groups `new_gids` and has deleted the group `parent_gid`."""
    async def replaced():
        states = [await collect_all_raft_state(cql, h) for h in hosts]
        return all(parent_gid not in st and all(g in st for g in new_gids) for st in states) or None
    await wait_for(replaced, time.time() + 60, label=f"group {parent_gid} to be replaced by {new_gids}")


async def sc_write_and_check_both_sides(cql, table: str, keys: list[int]):
    """Write keys 256..511, which land on both sides of the split token, and read them back together
    with `keys`. A child which cannot serve its half of the token range, or which lost what the
    parent applied, fails the check."""
    more_keys = list(range(256, 512))
    await sc_insert(cql, table, more_keys)
    await sc_check(cql, table, keys + more_keys)


def host_of(hosts, server: ServerInfo):
    """The driver host of `server`."""
    return [h for h in hosts if h.address == str(server.rpc_address)][0]


# A strongly consistent table is split end to end. Every replica applies end_resize in the parent
# before the map is replaced, the tablets of the new map are led by groups other than the parent,
# and every replica deletes the parent once the map is replaced. The data written before the split
# is readable after it, and the table takes writes again.
#
# The tablets of the new map take the children which the finalization recorded.
#
# With RF=1 the whole split runs on one replica. With RF=3 the topology coordinator carries it out
# on three, and the leadership of each child has to move to the node which leads the parent.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("rf", [1, 3])
async def test_sc_tablet_split(manager: ScyllaClusterManager, rf: int):
    servers = await manager.servers_add(rf, config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE, auto_rack_dc='dc1')
    cql, hosts = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(rf)) as ks:
        table = f"{ks}.test"
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, c int);")
        parent_gid = str((await get_tablet_raft_row(manager, ks, 'test')).raft_group_id)
        keys = list(range(256))
        await sc_insert(cql, table, keys)

        logs = [await manager.server_open_log(s.server_id) for s in servers]
        marks = [await log.mark() for log in logs]
        # The children are in the tablet map only while the split runs, so we hold the split to
        # read them.
        recorded_gids = await hold_split(manager, servers, cql, ks, 'test')
        await release_split(manager, servers, HOLD_BEFORE_START)
        new_gids = await wait_for_split_finalized(manager, ks, 'test')
        assert new_gids == recorded_gids, f"the tablets did not take the recorded children: {new_gids} != {recorded_gids}"
        for log, mark in zip(logs, marks):
            assert await log.grep(f"group {parent_gid}: end_resize applied", from_mark=mark), \
                f"a replica did not apply end_resize in {parent_gid} before the split was finalized"
        await wait_for_parent_replaced(manager, cql, hosts, parent_gid, new_gids)

        await sc_check(cql, table, keys)
        await sc_write_and_check_both_sides(cql, table, keys)


# A replica which is down blocks the split, because a call of process_raft_resize in the wait mode
# has to succeed on every replica which is not excluded. The test kills a replica once start_resize is applied, checks
# that the split does not finish, excludes the replica, and checks that the split finishes then.
#
# Which node is killed, and which node is asked to exclude it, decide what the exclusion races with:
#
#  - a plain replica, excluded through a node which does not run the topology coordinator,
#  - a plain replica, excluded through the node which runs the topology coordinator, whose group0
#    guard is released while the calls run,
#  - the node which runs the topology coordinator, so that another node takes the finalization over.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("kill_coordinator,exclude_via_coordinator",
                         [(False, False), (False, True), (True, False)])
async def test_sc_tablet_split_excluded_replica_unblocks_split(manager: ScyllaClusterManager,
                                                               kill_coordinator: bool,
                                                               exclude_via_coordinator: bool):
    servers = await manager.servers_add(3, config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(3)) as ks:
        table = f"{ks}.test"
        parent_gid, parent_leader, _, keys = await setup_handoff(manager, servers, cql, ks)
        coordinator_host_id = await get_topology_coordinator(manager)
        if kill_coordinator:
            victim = server_by_host_id(servers, host_ids, coordinator_host_id)
        else:
            # We kill a replica which neither leads the parent nor runs the topology coordinator, so
            # that the kill holds up only the calls in the wait mode.
            victim = [s for s, hid in zip(servers, host_ids)
                      if str(hid) not in (str(parent_leader), str(coordinator_host_id))][0]
        victim_host_id = host_ids[servers.index(victim)]
        survivors = [s for s in servers if s.server_id != victim.server_id]
        logs = [await manager.server_open_log(s.server_id) for s in survivors]
        marks = [await log.mark() for log in logs]

        await begin_handoff(manager, servers, parent_gid)
        logger.info(f"Killing {victim} once start_resize is applied")
        await manager.server_stop(victim.server_id, convict=True)
        for s in survivors:
            await manager.server_not_sees_other_server(s.ip_addr, victim.ip_addr)
        await release_split(manager, survivors, HOLD_BEFORE_END)
        if not kill_coordinator:
            # The call which the parent's leader holds appends end_resize once released. A new
            # topology coordinator would send no call before the exclusion, because the barrier which
            # starts the finalization fails while the replica is down.
            await wait_for_marker_applied(logs, marks, 'end_resize', parent_gid)
        assert len(await get_tablet_raft_rows(manager, ks, 'test')) == 1, \
            "the split was finalized without the replica which is down"

        if exclude_via_coordinator:
            excluder = server_by_host_id(servers, host_ids, coordinator_host_id)
        else:
            # Killing the topology coordinator moves it, so we ask the node which runs it now.
            async def surviving_coordinator():
                try:
                    hid = await get_topology_coordinator(manager)
                except Exception as e:
                    logger.info(f"No topology coordinator to ask yet: {e}")
                    return None
                return hid if str(hid) != str(victim_host_id) else None
            live_coordinator = await wait_for(surviving_coordinator, time.time() + 120)
            excluder = [s for s, hid in zip(servers, host_ids)
                        if s.server_id != victim.server_id and str(hid) != str(live_coordinator)][0]
        logger.info(f"Excluding {victim} through {excluder}")
        await manager.api.exclude_node(excluder.ip_addr, [victim_host_id], timeout=120)

        await wait_for_split_finalized(manager, ks, 'test', timeout=300)
        if not kill_coordinator:
            # The topology coordinator reported the replica which held the split up.
            assert any([await log.grep(rf"process_raft_resize\(wait\) of .*, raft group {parent_gid}, failed on {victim_host_id}",
                                       from_mark=mark) for log, mark in zip(logs, marks)]), \
                "the topology coordinator did not report the replica which held the split up"

        # The two replicas which are left are a quorum, so nothing was lost.
        await sc_check(cql, table, keys)
        await sc_write_and_check_both_sides(cql, table, keys)


# The test holds the split in each of its phases and writes a batch of keys in each:
#
#  1. once the children are recorded, before start_resize, where the parent serves the writes,
#  2. between the markers, where the parent hands the writes off to the children, which commit them
#     without applying them,
#  3. once every replica has applied end_resize, before the map is replaced, where the parent still
#     hands the writes off and the children apply them,
#  4. after the split, where each child serves its own half of the token range.
#
# Every key is read back at the end, so a write which is acknowledged in any phase and lost fails
# the test. One replica is enough, because the phases are those of the finalization.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_tablet_split_writes_in_every_phase(manager: ScyllaClusterManager):
    servers = [await manager.server_add(config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)
    after_calls = 'tablet_resize_finalization_after_raft_splits'
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        parent_gid, _, _, keys = await setup_handoff(manager, servers, cql, ks)

        # Sixteen keys of each batch land on both sides of the split token.
        def batch(phase: int) -> list[int]:
            return list(range(phase * 1000, phase * 1000 + 16))
        written: list[int] = []

        await sc_insert(cql, table, batch(1))
        written += batch(1)
        assert not await log.grep("Handing off the write of table", from_mark=mark), \
            "a write was handed off before start_resize"

        await begin_handoff(manager, servers, parent_gid)
        await sc_insert(cql, table, batch(2))
        written += batch(2)
        assert await log.grep("Handing off the write of table", from_mark=mark), \
            "the writes between the markers were not handed off to the children"
        await assert_end_resize_not_applied(log, mark, parent_gid)

        await manager.api.enable_injection(server.ip_addr, after_calls, one_shot=True)
        try:
            await end_handoff(manager, servers, parent_gid)
            await manager.api.wait_for_injection_enter(server.ip_addr, after_calls)
            assert len(await get_tablet_raft_rows(manager, ks, 'test')) == 1, \
                "the map was replaced before the third phase"
            await sc_insert(cql, table, batch(3))
            written += batch(3)
        finally:
            await manager.api.message_injection(server.ip_addr, after_calls)
            await manager.api.disable_injection(server.ip_addr, after_calls)

        await wait_for_split_finalized(manager, ks, 'test')
        await sc_insert(cql, table, batch(4))
        written += batch(4)
        await sc_check(cql, table, keys + written)


# The children hold back the writes handed off to them until the parent applies end_resize, so the
# committed entries of each child pile up unapplied. The test writes 32 batches between the markers,
# one after another so that each batch is an entry of its own, and checks that every batch is
# acknowledged and survives the split.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_tablet_split_many_writes_in_handoff_window(manager: ScyllaClusterManager):
    servers = [await manager.server_add(config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        parent_gid, _, _, keys = await setup_handoff(manager, servers, cql, ks)
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        await begin_handoff(manager, servers, parent_gid)

        handed_off: list[int] = []
        for i in range(32):
            batch = list(range(1000 + i * 8, 1000 + (i + 1) * 8))
            await sc_insert(cql, table, batch)
            handed_off += batch
        assert await log.grep("Handing off the write of table", from_mark=mark), \
            "the writes between the markers were not handed off to the children"
        await assert_end_resize_not_applied(log, mark, parent_gid)

        await end_handoff(manager, servers, parent_gid)
        await wait_for_split_finalized(manager, ks, 'test')
        await sc_check(cql, table, keys + handed_off)


# A write which arrives after the split has to sort after every write which the parent applied. The
# clock of the parent's leader may be ahead of the clocks of the children, so the finalization raises
# the clock of each child to the timestamp of end_resize, which the parent's leader took after all
# the writes of the parent. The test writes to the parent with the clock of its leader shifted an
# hour ahead, once the leaders of the children have seeded their clocks and before the hand-off
# starts, so that only the parent knows those timestamps. Then it overwrites the keys after the
# split, and checks that the overwrites win.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_tablet_split_write_after_split_wins(manager: ScyllaClusterManager):
    servers = [await manager.server_add(config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        _, _, new_gids, keys = await setup_handoff(manager, servers, cql, ks)
        await log.wait_for(*[rf"group_id={gid}\): read_barrier\(\) completed" for gid in new_gids], from_mark=mark)

        hot_keys = list(range(1000, 1016))
        await manager.api.enable_injection(server.ip_addr, 'sc_leader_timestamp_offset_us', one_shot=False,
                                           parameters={'value': str(3600 * 1000 * 1000)})
        try:
            await sc_insert(cql, table, hot_keys)
        finally:
            await manager.api.disable_injection(server.ip_addr, 'sc_leader_timestamp_offset_us')

        await release_split(manager, servers, HOLD_BEFORE_START)
        await wait_for_split_finalized(manager, ks, 'test')
        await sc_insert(cql, table, hot_keys, value=lambda k: k + 1)
        await sc_check(cql, table, hot_keys, value=lambda k: k + 1)
        await sc_check(cql, table, keys)


# The leadership of the parent moves to another node between the markers. The call of
# process_raft_resize which the old leader runs cannot append end_resize any more, so the topology
# coordinator retries it on the new leader, which skips start_resize and appends end_resize.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_tablet_split_with_leader_change(manager: ScyllaClusterManager):
    servers = await manager.servers_add(3, config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(3)) as ks:
        table = f"{ks}.test"
        parent_gid, parent_leader, _, keys = await setup_handoff(manager, servers, cql, ks)
        leader_server = server_by_host_id(servers, host_ids, parent_leader)
        await begin_handoff(manager, servers, parent_gid)

        new_leader = [hid for hid in host_ids if str(hid) != str(parent_leader)][0]
        logger.info(f"Moving the leadership of {parent_gid} from {parent_leader} to {new_leader}")
        await trigger_stepdown(manager, leader_server, parent_gid, target_host_id=new_leader)
        await gather_safely(*[wait_for_leader(manager, s, parent_gid, expected_host_id=new_leader) for s in servers])
        new_leader_server = server_by_host_id(servers, host_ids, new_leader)
        new_leader_log = await manager.server_open_log(new_leader_server.server_id)
        mark = await new_leader_log.mark()

        await end_handoff(manager, servers, parent_gid)
        assert await new_leader_log.grep(f"append_resize_marker: appending end_resize to raft group {parent_gid}",
                                         from_mark=mark), "the new leader of the parent did not append end_resize"
        await wait_for_split_finalized(manager, ks, 'test')
        await sc_check(cql, table, keys)
        await sc_write_and_check_both_sides(cql, table, keys)


# The topology coordinator moves to another node between the markers. The new topology coordinator
# takes the finalization over from the topology state, and calls process_raft_resize again from the
# start.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_tablet_split_coordinator_failover(manager: ScyllaClusterManager):
    servers = await manager.servers_add(3, config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(3)) as ks:
        table = f"{ks}.test"
        parent_gid, _, _, keys = await setup_handoff(manager, servers, cql, ks)
        await begin_handoff(manager, servers, parent_gid)

        coordinator_host_id = await get_topology_coordinator(manager)
        logger.info(f"Moving the topology coordinator away from {coordinator_host_id}")
        await trigger_stepdown(manager, server_by_host_id(servers, host_ids, coordinator_host_id))

        async def coordinator_changed():
            new_coordinator = await get_topology_coordinator(manager)
            return new_coordinator if str(new_coordinator) != str(coordinator_host_id) else None
        await wait_for(coordinator_changed, time.time() + 120, label="the topology coordinator to move")

        await end_handoff(manager, servers, parent_gid)
        await wait_for_split_finalized(manager, ks, 'test')
        await sc_check(cql, table, keys)
        await sc_write_and_check_both_sides(cql, table, keys)


# A request which resolved the parent from the tablet map before the map was replaced reaches the
# parent after the replacement. The test holds a write between resolving the group and acquiring its
# server, across the replacement, and checks that the parent is deleted only once the write is done,
# and that the write succeeds.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_tablet_split_request_resolved_before_replacement(manager: ScyllaClusterManager):
    servers = [await manager.server_add(config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)
    hold_write = 'sc_coordinator_wait_before_acquire_server'
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        parent_gid, _, _, keys = await setup_handoff(manager, servers, cql, ks)
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()
        await begin_handoff(manager, servers, parent_gid)

        written_key = keys[0]
        new_value = written_key + 100000
        await manager.api.enable_injection(server.ip_addr, hold_write, one_shot=True)
        write_task = asyncio.ensure_future(cql.run_async(SimpleStatement(
            f"UPDATE {table} SET c = {new_value} WHERE pk = {written_key};",
            consistency_level=ConsistencyLevel.QUORUM)))
        try:
            await manager.api.wait_for_injection_enter(server.ip_addr, hold_write)
            await end_handoff(manager, servers, parent_gid)
            await wait_for_split_finalized(manager, ks, 'test')
            await log.wait_for(rf"retire_resized_group\(\): group id {parent_gid}: waiting", from_mark=mark)
            assert not await log.grep(f"raft server for group id {parent_gid} is destroyed", from_mark=mark), \
                "the parent was deleted while a request which resolved it was on its way"
        finally:
            await manager.api.message_injection(server.ip_addr, hold_write)

        await write_task
        await log.wait_for(f"raft server for group id {parent_gid} is destroyed", from_mark=mark)
        await sc_check(cql, table, [written_key], value=lambda k: new_value)
        await sc_check(cql, table, keys[1:])


# A replica restarts while the children of the parent hold back the writes handed off to them, i.e.
# between the markers. A graceful shutdown has to interrupt the children's wait for the parent, and the restarted
# replica has to replay the children's entries while its tablet map still names the parent. Once the
# replica is back, the split finishes, and nothing is lost.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("graceful", [True, False])
async def test_sc_tablet_split_restart_in_handoff_window(manager: ScyllaClusterManager, graceful: bool):
    servers = await manager.servers_add(3, config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(3)) as ks:
        table = f"{ks}.test"
        parent_gid, parent_leader, _, keys = await setup_handoff(manager, servers, cql, ks)
        coordinator_host_id = await get_topology_coordinator(manager)
        # We restart a replica which neither leads the parent nor runs the topology coordinator, so
        # that the restart moves neither.
        restarted = [s for s, hid in zip(servers, host_ids)
                     if str(hid) not in (str(parent_leader), str(coordinator_host_id))][0]
        others = [s for s in servers if s.server_id != restarted.server_id]
        restarted_log = await manager.server_open_log(restarted.server_id)
        mark = await restarted_log.mark()

        await begin_handoff(manager, servers, parent_gid)
        window_keys = list(range(1000, 1016))
        await sc_insert(cql, table, window_keys)
        await restarted_log.wait_for("waiting for parent group to finish resizing", from_mark=mark)

        logger.info(f"Restarting {restarted} between the markers")
        if graceful:
            await manager.server_stop_gracefully(restarted.server_id)
        else:
            await manager.server_stop(restarted.server_id, convict=False)
        await manager.server_start(restarted.server_id)
        await manager.servers_see_each_other(servers)
        await end_handoff(manager, others, parent_gid)
        cql = await reconnect_driver(manager)

        await wait_for_split_finalized(manager, ks, 'test', timeout=300)
        await sc_check(cql, table, keys + window_keys)
        await sc_write_and_check_both_sides(cql, table, keys + window_keys)


# With RF=1 a child is the sole voter of its group, and a sole voter commits its whole log as soon as
# it starts. After a restart between the markers, a child therefore has committed entries which it
# may not apply until the parent applies end_resize. The test holds the split before end_resize
# across the restarts of the only replica. The first restart checks that the node boots without
# waiting for the children, and the second one that it shuts down while the restarted children hold
# the entries back. Then the test either finishes the split and checks that nothing is lost, or drops
# the table and checks that the children are deleted.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("drop_table", [False, True])
async def test_sc_tablet_split_restart_only_replica_in_handoff_window(manager: ScyllaClusterManager, drop_table: bool):
    servers = [await manager.server_add(config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        parent_gid, _, new_gids, keys = await setup_handoff(manager, servers, cql, ks)
        log = await manager.server_open_log(server.server_id)
        await begin_handoff(manager, servers, parent_gid)
        window_keys = list(range(1000, 1016))
        await sc_insert(cql, table, window_keys)

        await manager.server_update_config(server.server_id, 'error_injections_at_startup', [HOLD_BEFORE_END])
        for _ in range(2):
            mark = await log.mark()
            await manager.server_stop_gracefully(server.server_id)
            await manager.server_start(server.server_id)
            for gid in new_gids:
                await log.wait_for("waiting for parent group to finish resizing before applying mutations for group "
                                   f"{gid}", from_mark=mark)
            assert not await log.grep("Not all Raft groups started", from_mark=mark), \
                "the boot waited for the children to apply their logs"
            await assert_end_resize_not_applied(log, mark, parent_gid)
        cql = await reconnect_driver(manager)

        if drop_table:
            mark = await log.mark()
            await cql.run_async(f"DROP TABLE {table}")
            for gid in new_gids:
                await log.wait_for(f"raft server for group id {gid} is destroyed", from_mark=mark)
            await assert_end_resize_not_applied(log, mark, parent_gid)
            await release_split(manager, servers, HOLD_BEFORE_END)
            await manager.api.quiesce_topology(server.ip_addr)
        else:
            await end_handoff(manager, servers, parent_gid)
            await wait_for_split_finalized(manager, ks, 'test')
            await sc_check(cql, table, keys + window_keys)
            await sc_write_and_check_both_sides(cql, table, keys + window_keys)


# The writes which the parent applies after every replica has split the storage of the tablet stay
# in memtables until something flushes them, and commitlog replay skips the batches of a group which
# the tablet map does not name. So the writes which the parent applied survive a crash after the map
# replacement only because each replica flushes the tablet before it. The test writes to the parent
# once the children are recorded, kills the replica after the replacement, and reads everything back
# after the replica restarts.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_tablet_split_restart_after_replacement(manager: ScyllaClusterManager):
    servers = [await manager.server_add(config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, hosts = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        parent_gid, _, new_gids, keys = await setup_handoff(manager, servers, cql, ks)
        parent_keys = list(range(1000, 1016))
        await sc_insert(cql, table, parent_keys)
        await begin_handoff(manager, servers, parent_gid)
        handed_off_keys = list(range(2000, 2016))
        await sc_insert(cql, table, handed_off_keys)
        await end_handoff(manager, servers, parent_gid)
        assert await wait_for_split_finalized(manager, ks, 'test') == new_gids
        await wait_for_parent_replaced(manager, cql, hosts, parent_gid, new_gids)
        child_keys = list(range(3000, 3016))
        await sc_insert(cql, table, child_keys)

        logger.info(f"Killing {server} after the map replacement")
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        await sc_check(cql, table, keys + parent_keys + handed_off_keys + child_keys)


# A request which resolved the parent from a tablet map which is replaced while it waits in the
# parent may wait forever, because the replicas which have applied the replacement delete the parent.
# The wait ends once the replica of the request applies the replacement too, and the request starts
# over from the new map, which names the children. A linearizable read on the leader of the parent
# waits like that in the read barrier of the parent, which needs a quorum of the replicas. The test
# holds the leader of the parent back from applying the replacement with the topology_state_load_wait
# injection, lets a read through it which resolved the parent before the replacement once the other
# replicas have deleted the parent, and checks that the read succeeds once the replica applies the
# replacement.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_tablet_split_parent_wait_restarts_on_new_map(manager: ScyllaClusterManager):
    # The read waits for as long as the test holds the replica back.
    config = SPLIT_CONFIG | {'read_request_timeout_in_ms': 60000}
    servers = await manager.servers_add(3, config=config, cmdline=HANDOFF_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    cql, hosts = await manager.get_ready_cql(servers)
    hold_load = 'topology_state_load_wait'
    hold_read = 'sc_coordinator_wait_before_query_read_barrier'
    async with new_test_keyspace(manager, keyspace_opts(3)) as ks:
        table = f"{ks}.test"
        parent_gid, parent_leader, new_gids, keys = await setup_handoff(manager, servers, cql, ks)
        coordinator_host_id = await get_topology_coordinator(manager)
        # The topology coordinator waits until its own node applies its group0 writes, so we move the
        # leadership of the parent away from the node which runs the topology coordinator.
        if str(parent_leader) == str(coordinator_host_id):
            target = [hid for hid in host_ids if str(hid) != str(coordinator_host_id)][0]
            logger.info(f"Moving the leadership of {parent_gid} from {parent_leader} to {target}")
            await trigger_stepdown(manager, server_by_host_id(servers, host_ids, parent_leader), parent_gid,
                                   target_host_id=target)
            await gather_safely(*[wait_for_leader(manager, s, parent_gid, expected_host_id=target) for s in servers])
            await wait_for_children_led_by(manager, servers, new_gids, target)
            parent_leader = target
        held = server_by_host_id(servers, host_ids, parent_leader)
        others = [s for s in servers if s.server_id != held.server_id]
        held_log = await manager.server_open_log(held.server_id)
        mark = await held_log.mark()
        await begin_handoff(manager, servers, parent_gid)

        read_key = keys[0]
        read_task = None
        await manager.api.enable_injection(held.ip_addr, hold_load, one_shot=True)
        try:
            await end_handoff(manager, servers, parent_gid)
            await manager.api.wait_for_injection_enter(held.ip_addr, hold_load)

            async def parent_deleted_elsewhere():
                states = [await collect_all_raft_state(cql, host_of(hosts, s)) for s in others]
                return all(parent_gid not in st for st in states) or None
            await wait_for(parent_deleted_elsewhere, time.time() + 60,
                           label=f"the other replicas to delete group {parent_gid}")

            # The read resolves the parent before the held replica applies the replacement, and waits
            # in the read barrier of the parent once released.
            await manager.api.enable_injection(held.ip_addr, hold_read, one_shot=True)
            read_task = asyncio.ensure_future(cql.run_async(SimpleStatement(
                f"SELECT c FROM {table} WHERE pk = {read_key};", consistency_level=ConsistencyLevel.QUORUM),
                host=host_of(hosts, held)))
            await manager.api.wait_for_injection_enter(held.ip_addr, hold_read)
            await manager.api.message_injection(held.ip_addr, hold_read)
        finally:
            await manager.api.message_injection(held.ip_addr, hold_load)

        rows = await read_task
        assert len(rows) == 1 and rows[0].c == read_key, f"the read returned {rows}, expected c={read_key}"
        assert await held_log.grep(f"the tablet map changed while the read waited in raft group {parent_gid}",
                                   from_mark=mark), "the read did not start over from the new map"
        await sc_check(cql, table, keys)


# Once the children are recorded, the split cannot be undone. Disabling the tablet balancing, or
# tablet splits and merges, keeps the split decision, the finalization carries the split out while
# the switch is off, and quiesce_topology returns once the split is finalized.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
@pytest.mark.parametrize("switch", ["balancing", "resize"])
async def test_sc_tablet_split_survives_disabling(manager: ScyllaClusterManager, switch: str):
    servers = [await manager.server_add(config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        _, _, new_gids, keys = await setup_handoff(manager, servers, cql, ks)
        log = await manager.server_open_log(server.server_id)
        mark = await log.mark()

        # Disabling the balancing returns only once the topology coordinator is idle, i.e. once the
        # split is finalized, so we release the split while that call runs.
        if switch == 'balancing':
            disable_task = asyncio.ensure_future(manager.api.disable_tablet_balancing(server.ip_addr))
        else:
            disable_task = asyncio.ensure_future(manager.api.disable_tablet_resize(server.ip_addr))
        try:
            await log.wait_for("Keeping the resize decision of type split for table", from_mark=mark)
            await release_split(manager, servers, HOLD_BEFORE_START)
            assert await wait_for_split_finalized(manager, ks, 'test') == new_gids
            await disable_task
            await manager.api.quiesce_topology(server.ip_addr)
        finally:
            if switch == 'balancing':
                await manager.api.enable_tablet_balancing(server.ip_addr)
            else:
                await manager.api.enable_tablet_resize(server.ip_addr)

        await sc_check(cql, table, keys)
        await sc_write_and_check_both_sides(cql, table, keys)


async def sc_check_empty(cql, table: str, keys):
    async def check_one(k):
        rows = await cql.run_async(SimpleStatement(f"SELECT c FROM {table} WHERE pk = {k};",
                                                   consistency_level=ConsistencyLevel.QUORUM))
        assert len(rows) == 0, f"key {k} survived the truncate: {rows}"
    await asyncio.gather(*[check_one(k) for k in keys])


# TRUNCATE of a table which has been split truncates both of its tablets. The state machine of a
# group truncates the tablet whose id the group started with, and a child starts with the id of the
# tablet which it has after the split. The test truncates the table after a split, checks that no
# key is left, restarts the replica, and checks that the replay brings no key back.
async def test_sc_tablet_split_then_truncate(manager: ScyllaClusterManager):
    servers = [await manager.server_add(config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE)]
    server = servers[0]
    cql, _ = await manager.get_ready_cql(servers)
    async with new_test_keyspace(manager, keyspace_opts(1)) as ks:
        table = f"{ks}.test"
        await cql.run_async(f"CREATE TABLE {table} (pk int PRIMARY KEY, c int);")
        keys = list(range(256))
        await sc_insert(cql, table, keys)
        await cql.run_async(f"ALTER TABLE {table} WITH tablets = {{'min_tablet_count': 2}}")
        await wait_for_split_finalized(manager, ks, 'test')
        # Written after the split, so that both children have entries of their own.
        more_keys = list(range(256, 512))
        await sc_insert(cql, table, more_keys)

        await cql.run_async(f"TRUNCATE TABLE {table}")
        await sc_check_empty(cql, table, keys + more_keys)

        logger.info(f"Killing {server} after the truncate")
        await manager.server_stop(server.server_id, convict=False)
        await manager.server_start(server.server_id)
        await reconnect_driver(manager)
        cql, _ = await manager.get_ready_cql(servers)
        await sc_check_empty(cql, table, keys + more_keys)
        new_keys = list(range(1000, 1016))
        await sc_insert(cql, table, new_keys)
        await sc_check(cql, table, new_keys)


# The leader of the parent waits for the leadership of each child to move to its node only for a
# bounded time before it appends start_resize, because the markers can be appended wherever the
# children are led. The test keeps the leadership of the children away from the leader of the parent
# with the avoid_being_raft_leader injection, shortens the bound with the
# sc_resize_colocation_bound_ms injection, and checks that the split finishes.
@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_sc_tablet_split_without_colocated_children(manager: ScyllaClusterManager):
    servers = await manager.servers_add(3, config=SPLIT_CONFIG, cmdline=HANDOFF_CMDLINE, auto_rack_dc='dc1')
    host_ids = await gather_safely(*[manager.get_host_id(s.server_id) for s in servers])
    cql, _ = await manager.get_ready_cql(servers)
    bound = 'sc_resize_colocation_bound_ms'
    async with new_test_keyspace(manager, keyspace_opts(3)) as ks:
        table = f"{ks}.test"
        parent_gid, parent_leader, new_gids, keys = await setup_handoff(manager, servers, cql, ks)
        leader_server = server_by_host_id(servers, host_ids, parent_leader)
        leader_log = await manager.server_open_log(leader_server.server_id)
        mark = await leader_log.mark()

        await manager.api.enable_injection(leader_server.ip_addr, AVOID_LEADERSHIP, one_shot=False)
        try:
            # The injection keeps the leadership of the children from returning to the node which
            # leads the parent once they step down.
            for gid in new_gids:
                await trigger_stepdown(manager, leader_server, gid)
            await manager.api.enable_injection(leader_server.ip_addr, bound, one_shot=False,
                                               parameters={'value': '1000'})
            await release_split(manager, servers, HOLD_BEFORE_START)
            await leader_log.wait_for("starting the resize anyway", from_mark=mark)
            await wait_for_split_finalized(manager, ks, 'test')
        finally:
            await manager.api.disable_injection(leader_server.ip_addr, AVOID_LEADERSHIP)
            await manager.api.disable_injection(leader_server.ip_addr, bound)

        await sc_check(cql, table, keys)
        await sc_write_and_check_both_sides(cql, table, keys)
